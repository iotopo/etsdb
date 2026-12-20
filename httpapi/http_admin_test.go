package httpapi

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHTTPManagementRoundTrip(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
	httpRequireStatus(t, h, "POST", "databases/source/write", `{"table":"t","fields":{"v":1}}`, 204)
	backup := httpRequireStatus(t, h, "GET", "databases/source/backup", "", 200)
	upload := func(handler http.Handler, name, body string) *httptest.ResponseRecorder {
		r := httptest.NewRequest("POST", PathPrefix+"databases/"+name+"/restore", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/octet-stream")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"restored", backup.Body.String(), 201}, {"restored", backup.Body.String(), 409}, {"corrupt", "bad", 400},
	} {
		if w := upload(h, tc.name, tc.body); w.Code != tc.status {
			t.Fatalf("%s: %d %s", tc.name, w.Code, w.Body.String())
		}
	}
	limited, err := NewHandler(s, Options{MaxRestoreBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	if w := upload(limited, "large", "ab"); w.Code != 413 {
		t.Fatal(w.Code)
	}
	httpRequireStatus(t, h, "GET", "databases/restored/tables/t", "", 200)
	httpRequireStatus(t, h, "GET", "stats", "", 200)
	httpRequireStatus(t, h, "GET", "databases/restored/stats", "", 200)
	httpRequireStatus(t, h, "PUT", "monitoring", `{"enabled":false,"interval":"5s","retention":"1h"}`, 204)
	httpRequireStatus(t, h, "GET", "monitoring", "", 200)
	httpRequireStatus(t, h, "POST", "databases/restored/truncate", `{}`, 400)
	httpRequireStatus(t, h, "POST", "databases/restored/truncate", `{"tables":["t"]}`, 204)
	httpRequireStatus(t, h, "GET", "databases/restored/tables/t", "", 404)
	httpRequireStatus(t, h, "GET", "databases/restored/tables/t/schema", "", 200)
	accepted := httpRequireStatus(t, h, "POST", "databases/restored/compact", "", 202)
	path := strings.TrimPrefix(accepted.Header().Get("Location"), PathPrefix)
	for {
		w := httpRequireStatus(t, h, "GET", path, "", 200)
		var result struct{ State string }
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if result.State == "succeeded" {
			break
		}
		if result.State != "running" {
			t.Fatal(w.Body.String())
		}
		select {
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-time.After(time.Millisecond):
		}
	}
}

func TestHTTPManagementResourcePermissions(t *testing.T) {
	s := newHTTPTestStore(t)
	admin := mustHTTPHandler(t, s)
	httpRequireStatus(t, admin, "POST", "databases", `{"name":"visible"}`, 201)
	httpRequireStatus(t, admin, "POST", "databases", `{"name":"hidden"}`, 201)
	httpRequireStatus(t, admin, "POST", "databases/visible/write", `{"table":"secret","fields":{"v":1}}`, 204)
	h, err := NewHandler(s, Options{Authorize: func(_ *http.Request, _ any, p Permission) bool {
		return p.Action == "database.list" || p.Database == "visible" && p.Table != "secret"
	}})
	if err != nil {
		t.Fatal(err)
	}
	w := httpRequireStatus(t, h, "GET", "databases", "", 200)
	if strings.Contains(w.Body.String(), "hidden") {
		t.Fatal(w.Body.String())
	}
	w = httpRequireStatus(t, h, "GET", "databases/visible/tables", "", 200)
	if strings.Contains(w.Body.String(), "secret") {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, h, "POST", "databases/visible/query", `{"table":"secret"}`, 403)
	httpRequireStatus(t, h, "POST", "databases/missing/query", `{"table":"secret"}`, 403)
	httpRequireStatus(t, h, "POST", "databases/missing/count", `{"table":"secret"}`, 403)
	httpRequireStatus(t, h, "POST", "databases/missing/delete", `{"table":"secret"}`, 403)
	httpRequireStatus(t, h, "POST", "databases/missing/write", `{"table":"secret","fields":{"v":1}}`, 403)
	httpRequireStatus(t, h, "POST", "databases/missing/write/batch", `{"points":[{"table":"secret","fields":{"v":1}}]}`, 403)
	httpRequireStatus(t, h, "POST", "databases/visible/count", `{"table":"secret"}`, 403)
	httpRequireStatus(t, h, "POST", "databases/visible/delete", `{"table":"secret"}`, 403)
	httpRequireStatus(t, h, "POST", "databases/visible/truncate", `{"tables":["secret"]}`, 403)
	httpRequireStatus(t, h, "POST", "databases/visible/write/batch", `{"points":[{"table":"public","fields":{"v":1}},{"table":"secret","fields":{"v":2}}]}`, 403)
	httpRequireStatus(t, admin, "GET", "databases/visible/tables/public", "", 404)
	w = httpRequireStatus(t, h, "GET", "permissions?database=visible&table=secret", "", 200)
	if w.Body.String() != "{\"actions\":[]}\n" {
		t.Fatal(w.Body.String())
	}
}
