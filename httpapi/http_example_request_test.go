package httpapi

import (
	"io"
	"net/http"
	"net/http/httptest"
)

// Migrated example tests exercise the public handler at its real versioned path.
func httpExampleRequest(method, path string, body io.Reader) *http.Request {
	return httptest.NewRequest(method, PathPrefix+"databases/test"+path, body)
}
