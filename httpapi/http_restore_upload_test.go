package httpapi

import (
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestHTTPRestoreUploadResume(t *testing.T) {
	h := mustHTTPHandler(t, newHTTPTestStore(t))
	httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
	httpRequireStatus(t, h, "POST", "databases/source/write", `{"table":"t","fields":{"v":1}}`, 204)
	data := httpRequireStatus(t, h, "GET", "databases/source/backup", "", 200).Body.String()
	start := httpRequireStatus(t, h, "POST", "databases/target/restore/uploads", `{"size_bytes":`+strconv.Itoa(len(data))+`}`, 201)
	path := strings.TrimPrefix(start.Header().Get("Location"), PathPrefix)
	patch := func(offset int, body string, want int) {
		r := httptest.NewRequest("PATCH", PathPrefix+path, strings.NewReader(body))
		r.Header.Set("Upload-Offset", strconv.Itoa(offset))
		r.Header.Set("Content-Type", "application/octet-stream")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatalf("PATCH at %d: %d %s", offset, w.Code, w.Body.String())
		}
	}
	n := len(data) / 2
	patch(0, data[:n], 204)
	patch(0, data[:n], 409)
	if w := httpRequireStatus(t, h, "HEAD", path, "", 204); w.Header().Get("Upload-Offset") != strconv.Itoa(n) {
		t.Fatal(w.Header())
	}
	httpRequireStatus(t, h, "POST", path+"/complete", "", 409)
	patch(n, data[n:], 204)
	httpRequireStatus(t, h, "POST", path+"/complete", "", 201)
	httpRequireStatus(t, h, "POST", path+"/complete", "", 201)
	httpRequireStatus(t, h, "GET", "databases/target/tables/t", "", 200)
	var pending []string
	for range maxRestoreUploads {
		w := httpRequireStatus(t, h, "POST", "databases/other/restore/uploads", `{"size_bytes":1}`, 201)
		pending = append(pending, strings.TrimPrefix(w.Header().Get("Location"), PathPrefix))
	}
	httpRequireStatus(t, h, "POST", "databases/other/restore/uploads", `{"size_bytes":1}`, 409)
	for _, upload := range pending {
		httpRequireStatus(t, h, "DELETE", upload, "", 204)
		httpRequireStatus(t, h, "HEAD", upload, "", 404)
	}
}
