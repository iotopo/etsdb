package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHTTPBackupResumesSameSnapshot(t *testing.T) {
	h := mustHTTPHandler(t, newHTTPTestStore(t))
	httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
	httpRequireStatus(t, h, "POST", "databases/source/write", `{"table":"t","fields":{"v":1}}`, 204)
	start := httpRequireStatus(t, h, "POST", "databases/source/backups", "", 202)
	statusPath := strings.TrimPrefix(start.Header().Get("Location"), PathPrefix)
	deadline := time.Now().Add(10 * time.Second)
	var status backupTaskStatus
	for {
		w := httpRequireStatus(t, h, "GET", statusPath, "", 200)
		if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil {
			t.Fatal(err)
		}
		if status.State == "succeeded" {
			break
		}
		if status.State != "running" || time.Now().After(deadline) {
			t.Fatal(w.Body.String())
		}
		time.Sleep(5 * time.Millisecond)
	}
	path := strings.TrimPrefix(status.Download, PathPrefix)
	if path != statusPath+"/file" || status.Kind != "full" || status.Chainable || status.ID == "" {
		t.Fatalf("unexpected status: %+v", status)
	}
	full := httpRequireStatus(t, h, "GET", path, "", 200)
	head := httpRequireStatus(t, h, "HEAD", path, "", 200)
	etag := head.Header().Get("ETag")
	if etag == "" || etag != full.Header().Get("ETag") || head.Header().Get("Accept-Ranges") != "bytes" || head.Body.Len() != 0 {
		t.Fatal(head.Header())
	}
	httpRequireStatus(t, h, "POST", "databases/source/write", `{"table":"t","fields":{"v":2}}`, 204)
	for _, tc := range []struct {
		validator string
		code      int
		body      []byte
	}{{etag, 206, full.Body.Bytes()[8:]}, {`"different"`, 200, full.Body.Bytes()}} {
		r := httptest.NewRequest(http.MethodGet, status.Download, nil)
		r.Header.Set("Range", "bytes=8-")
		r.Header.Set("If-Range", tc.validator)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != tc.code || !bytes.Equal(w.Body.Bytes(), tc.body) {
			t.Fatalf("unexpected response: %d %v", w.Code, w.Header())
		}
	}
	httpRequireStatus(t, h, "DELETE", "databases/source", "", 204)
	httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
	httpRequireStatus(t, h, "GET", path, "", 404)
}
