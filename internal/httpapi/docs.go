package httpapi

import (
	_ "embed"
	"net/http"
)

//go:embed openapi.yaml
var embeddedOpenAPISpec []byte

const docsHTML = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <title>Tomato Live API Docs</title>
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.18.2/swagger-ui.css">
  <style>body{margin:0;background:#fafafa}</style>
</head>
<body>
  <div id="swagger-ui"></div>
  <noscript><p>Download the OpenAPI specification at <a href="/openapi.yaml">/openapi.yaml</a>.</p></noscript>
  <script src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.18.2/swagger-ui-bundle.js"></script>
  <script>
    window.onload = function () {
      if (window.SwaggerUIBundle) {
        window.SwaggerUIBundle({ url: "/openapi.yaml", dom_id: "#swagger-ui" });
      }
    };
  </script>
</body>
</html>
`

func serveDocs(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=300")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(docsHTML))
}

func serveOpenAPISpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Cache-Control", "public, max-age=300")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(embeddedOpenAPISpec)
}
