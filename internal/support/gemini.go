package support

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	defaultGeminiEndpoint = "https://generativelanguage.googleapis.com/v1beta/models"
	defaultGeminiTimeout  = 10 * time.Second
	maxToolTurns          = 4
)

type GeminiClient struct {
	apiKey     string
	model      string
	endpoint   string
	httpClient *http.Client
}

func NewGeminiClient(apiKey, model string) *GeminiClient {
	return &GeminiClient{
		apiKey:     strings.TrimSpace(apiKey),
		model:      strings.TrimSpace(model),
		endpoint:   defaultGeminiEndpoint,
		httpClient: &http.Client{Timeout: defaultGeminiTimeout},
	}
}

type geminiRequest struct {
	SystemInstruction *geminiContent    `json:"systemInstruction,omitempty"`
	Contents          []geminiContent   `json:"contents"`
	Tools             []geminiTool      `json:"tools,omitempty"`
	ToolConfig        *geminiToolConfig `json:"toolConfig,omitempty"`
}

type geminiToolConfig struct {
	FunctionCallingConfig geminiFunctionCallingConfig `json:"functionCallingConfig"`
}

type geminiFunctionCallingConfig struct {
	Mode string `json:"mode"`
}

type geminiContent struct {
	Role  string       `json:"role,omitempty"`
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text             string                  `json:"text,omitempty"`
	Thought          bool                    `json:"thought,omitempty"`
	ThoughtSignature string                  `json:"thoughtSignature,omitempty"`
	FunctionCall     *geminiFunctionCall     `json:"functionCall,omitempty"`
	FunctionResponse *geminiFunctionResponse `json:"functionResponse,omitempty"`
}

type geminiFunctionCall struct {
	Name string         `json:"name"`
	Args map[string]any `json:"args,omitempty"`
}

type geminiFunctionResponse struct {
	Name     string         `json:"name"`
	Response map[string]any `json:"response"`
}

type geminiTool struct {
	FunctionDeclarations []geminiFunctionDecl `json:"functionDeclarations"`
}

type geminiFunctionDecl struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters,omitempty"`
}

type geminiResponse struct {
	Candidates []struct {
		Content geminiContent `json:"content"`
	} `json:"candidates"`
}

func (client *GeminiClient) Ask(
	ctx context.Context,
	systemPrompt string,
	userQuestion string,
	tools []ToolDefinition,
	executor ToolExecutor,
) (string, error) {
	if client.apiKey == "" || client.model == "" {
		return "", errors.New("gemini client is not configured")
	}

	decls := make([]geminiFunctionDecl, 0, len(tools))
	for _, tool := range tools {
		decls = append(decls, geminiFunctionDecl{
			Name:        tool.Name,
			Description: tool.Description,
			Parameters: map[string]any{
				"type":       "object",
				"properties": map[string]any{},
			},
		})
	}

	contents := []geminiContent{
		{
			Role:  "user",
			Parts: []geminiPart{{Text: userQuestion}},
		},
	}

	for turn := 0; turn < maxToolTurns; turn++ {
		mode := "AUTO"
		if turn == 0 && len(decls) > 0 {
			mode = "ANY"
		}
		reqBody := geminiRequest{
			SystemInstruction: &geminiContent{
				Parts: []geminiPart{{Text: systemPrompt}},
			},
			Contents:   contents,
			Tools:      []geminiTool{{FunctionDeclarations: decls}},
			ToolConfig: &geminiToolConfig{FunctionCallingConfig: geminiFunctionCallingConfig{Mode: mode}},
		}
		resp, err := client.generate(ctx, reqBody)
		if err != nil {
			return "", err
		}
		if len(resp.Candidates) == 0 {
			return "", errors.New("empty gemini response")
		}

		candidateContent := resp.Candidates[0].Content
		if candidateContent.Role == "" {
			candidateContent.Role = "model"
		}
		contents = append(contents, candidateContent)

		var responseParts []geminiPart
		var textParts []string
		for _, part := range candidateContent.Parts {
			if part.FunctionCall != nil {
				result, execErr := executor(ctx, part.FunctionCall.Name)
				if execErr != nil {
					responseParts = append(responseParts, geminiPart{
						FunctionResponse: &geminiFunctionResponse{
							Name:     part.FunctionCall.Name,
							Response: map[string]any{"error": execErr.Error()},
						},
					})
					continue
				}
				rawJSON, _ := json.Marshal(result)
				var asMap map[string]any
				_ = json.Unmarshal(rawJSON, &asMap)
				responseParts = append(responseParts, geminiPart{
					FunctionResponse: &geminiFunctionResponse{
						Name:     part.FunctionCall.Name,
						Response: asMap,
					},
				})
			} else if !part.Thought && strings.TrimSpace(part.Text) != "" {
				textParts = append(textParts, strings.TrimSpace(part.Text))
			}
		}

		if len(responseParts) == 0 {
			if len(textParts) == 0 {
				return "", errors.New("gemini returned no text or tool call")
			}
			return strings.Join(textParts, " "), nil
		}

		contents = append(contents, geminiContent{
			Role:  "user",
			Parts: responseParts,
		})
	}

	return "", errors.New("gemini exceeded max tool turns")
}

func (client *GeminiClient) generate(ctx context.Context, payload geminiRequest) (geminiResponse, error) {
	body, err := json.Marshal(payload)
	if err != nil {
		return geminiResponse{}, err
	}
	url := fmt.Sprintf("%s/%s:generateContent", strings.TrimRight(client.endpoint, "/"), client.model)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return geminiResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-goog-api-key", client.apiKey)

	resp, err := client.httpClient.Do(req)
	if err != nil {
		return geminiResponse{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return geminiResponse{}, fmt.Errorf("gemini returned status %d", resp.StatusCode)
	}

	var decoded geminiResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&decoded); err != nil {
		return geminiResponse{}, err
	}
	return decoded, nil
}
