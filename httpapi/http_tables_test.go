package httpapi

import (
	"encoding/json"
	"net/url"
	"strings"
	"testing"

	"github.com/iotopo/etsdb"
)

func TestHTTPListTablesPages(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	httpRequireStatus(t, h, "POST", "databases", `{"name":"d"}`, 201)
	for _, table := range []string{"p/a", "p/b", "other"} {
		body := `{"table":` + `"` + table + `","timestamp":"2026-12-11T00:00:00Z","fields":{"v":1}}`
		httpRequireStatus(t, h, "POST", "databases/d/write", body, 204)
	}
	w := httpRequireStatus(t, h, "GET", "databases/d/tables?prefix=p%2F&limit=1", "", 200)
	if !strings.Contains(w.Body.String(), `"tables":["p/a"]`) || !strings.Contains(w.Body.String(), `"next":`) {
		t.Fatal(w.Body.String())
	}
	var page etsdb.TableListPage
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
		t.Fatal(err)
	}
	w = httpRequireStatus(t, h, "GET", "databases/d/tables?prefix=p%2F&limit=1&cursor="+url.QueryEscape(page.Next), "", 200)
	if !strings.Contains(w.Body.String(), `"tables":["p/b"]`) || strings.Contains(w.Body.String(), `"next":`) {
		t.Fatal(w.Body.String())
	}
	for _, query := range []string{"limit=0", "order=random", "unknown=x", "limit=1&limit=2"} {
		httpRequireStatus(t, h, "GET", "databases/d/tables?"+query, "", 400)
	}
	if err := s.DropDatabase(t.Context(), "d"); err != nil {
		t.Fatal(err)
	}
}
