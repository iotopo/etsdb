package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func newHTTPTestStore(t *testing.T) etsdb.Store {
	t.Helper()
	cfg := etsdb.DefaultMonitoringConfig()
	cfg.Enabled = false
	s, err := etsdb.Create(t.TempDir(), etsdb.Options{Monitoring: &cfg})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return s
}

func mustHTTPHandler(t *testing.T, s etsdb.Store) http.Handler {
	t.Helper()
	h, err := NewHandler(s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func httpTestRequest(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	r := httptest.NewRequest(method, PathPrefix+path, strings.NewReader(body))
	r.Header.Set("Content-Type", "application/json")
	h.ServeHTTP(w, r)
	return w
}

func httpRequireStatus(t *testing.T, h http.Handler, method, path, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	w := httpTestRequest(h, method, path, body)
	if w.Code != status {
		t.Fatalf("%s %s: want %d got %d: %s", method, path, status, w.Code, w.Body.String())
	}
	return w
}

func TestHTTPRequiresETSDBStore(t *testing.T) {
	store := struct{ etsdb.Store }{}
	if h, err := NewHandler(store, Options{}); h != nil || !errors.Is(err, etsdb.ErrInvalidArgument) {
		t.Fatalf("unsupported store: %v, %v", h, err)
	}
}

func TestHTTPPrincipalAuthentication(t *testing.T) {
	s := newHTTPTestStore(t)
	h, err := NewHandler(s, Options{
		Principal: func(r *http.Request) (any, bool) {
			authorization := strings.Fields(r.Header.Get("Authorization"))
			if len(authorization) != 2 {
				return nil, false
			}
			switch strings.ToLower(authorization[0]) {
			case "bearer":
				return "client", authorization[1] == "bearer-secret"
			case "basic":
				username, password, ok := r.BasicAuth()
				return username, ok && username == "client" && password == "basic-secret"
			default:
				return nil, false
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	request := func(path string, setAuthorization func(*http.Request)) *httptest.ResponseRecorder {
		r := httptest.NewRequest(http.MethodGet, PathPrefix+path, nil)
		if setAuthorization != nil {
			setAuthorization(r)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}

	unauthorized := request("health", nil)
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("missing credentials: want %d got %d", http.StatusUnauthorized, unauthorized.Code)
	}
	var response struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(unauthorized.Body.Bytes(), &response); err != nil || response.Error.Code != "unauthorized" {
		t.Fatalf("unexpected authentication error response: %s, %v", unauthorized.Body.String(), err)
	}
	challenges := unauthorized.Header().Values("WWW-Authenticate")
	if len(challenges) != 2 || challenges[0] != "Bearer" || challenges[1] != `Basic realm="etsdb"` {
		t.Fatalf("unexpected authentication challenges: %v", challenges)
	}

	unknownRoute := request("missing", func(r *http.Request) {
		r.Header.Set("Authorization", "Bearer invalid")
	})
	if unknownRoute.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated unknown route: want %d got %d", http.StatusUnauthorized, unknownRoute.Code)
	}

	for name, setAuthorization := range map[string]func(*http.Request){
		"bearer": func(r *http.Request) {
			r.Header.Set("Authorization", "Bearer bearer-secret")
		},
		"basic": func(r *http.Request) {
			r.SetBasicAuth("client", "basic-secret")
		},
	} {
		response := request("health", setAuthorization)
		if response.Code != http.StatusOK {
			t.Errorf("%s credentials: want %d got %d: %s", name, http.StatusOK, response.Code, response.Body.String())
		}
	}
}

func TestHTTPPrincipalAuthorization(t *testing.T) {
	s := newHTTPTestStore(t)
	_, err := s.CreateDatabase(t.Context(), "private", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandler(s, Options{
		Principal: func(r *http.Request) (any, bool) {
			if r.Header.Get("Authorization") != "Bearer reader" {
				return nil, false
			}
			return "reader", true
		},
		Authorize: func(_ *http.Request, principal any, p Permission) bool {
			return principal == "reader" && p.Action == "database.read" && p.Database == "private"
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	unauthorized := httpTestRequest(h, http.MethodGet, "databases/private", "")
	if unauthorized.Code != http.StatusUnauthorized {
		t.Fatalf("want 401, got %d", unauthorized.Code)
	}
	r := httptest.NewRequest(http.MethodGet, PathPrefix+"databases/private", nil)
	r.Header.Set("Authorization", "Bearer reader")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusOK {
		t.Fatalf("authorized request: want 200, got %d: %s", w.Code, w.Body.String())
	}
	r = httptest.NewRequest(http.MethodGet, PathPrefix+"databases/other", nil)
	r.Header.Set("Authorization", "Bearer reader")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("denied request: want 403, got %d", w.Code)
	}
}

func TestHTTPMultiDatabaseLifecycleAndIsolation(t *testing.T) {
	s := newHTTPTestStore(t)
	mux := http.NewServeMux()
	mux.Handle(PathPrefix, mustHTTPHandler(t, s))
	for _, name := range []string{"one", "two"} {
		w := httpRequireStatus(t, mux, "POST", "databases", fmt.Sprintf(`{"name":%q,"precision":"ms","compression_window":"1h","retention":"0"}`, name), 201)
		if w.Header().Get("Location") != PathPrefix+"databases/"+name {
			t.Fatal(w.Header())
		}
		var info httpDatabaseResponse
		if err := json.Unmarshal(w.Body.Bytes(), &info); err != nil || info.Name != name || info.Retention != "0" || info.CompressionWindow != "1h0m0s" || info.Precision != etsdb.PrecisionMillisecond {
			t.Fatal(info, err)
		}
	}
	httpRequireStatus(t, mux, "POST", "databases", `{"name":"one"}`, 409)
	w := httpRequireStatus(t, mux, "GET", "databases", "", 200)
	if !strings.Contains(w.Body.String(), `"system":true`) || !strings.Contains(w.Body.String(), `"name":"two"`) {
		t.Fatal(w.Body.String())
	}

	for i, name := range []string{"one", "two"} {
		body := fmt.Sprintf(`{"table":"t","tags":{"device":"a"},"timestamp":"2026-12-11T08:00:00.123456Z","fields":{"n":%d,"large":9223372036854775807,"enabled":true,"text":"a","empty":null}}`, i)
		httpRequireStatus(t, mux, "POST", "databases/"+name+"/write", body, 204)
		w := httpRequireStatus(t, mux, "POST", "databases/"+name+"/query", `{"table":"t"}`, 200)
		if !strings.Contains(w.Body.String(), "9223372036854775807") || !strings.Contains(w.Body.String(), ".123Z") {
			t.Fatal(w.Body.String())
		}
		w = httpRequireStatus(t, mux, "GET", "databases/"+name+"/tables/t", "", 200)
		if !strings.Contains(w.Body.String(), fmt.Sprintf(`"n":%d`, i)) {
			t.Fatal(w.Body.String())
		}
	}
	w = httpRequireStatus(t, mux, "GET", "databases/one/tables/t/schema", "", 200)
	if !strings.Contains(w.Body.String(), `"name":"large","type":"int"`) {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, mux, "PATCH", "databases/one", `{"retention":"14d"}`, 204)
	w = httpRequireStatus(t, mux, "GET", "databases/one", "", 200)
	if !strings.Contains(w.Body.String(), `"retention":"336h0m0s"`) {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, mux, "PATCH", "databases/one", `{"retention":"0"}`, 204)

	httpRequireStatus(t, mux, "POST", "databases/missing/write", `{"table":"t","fields":{"n":1}}`, 404)
	httpRequireStatus(t, mux, "GET", "databases/missing", "", 404)
	old, err := s.Database(t.Context(), "one")
	if err != nil {
		t.Fatal(err)
	}
	httpRequireStatus(t, mux, "DELETE", "databases/one", "", 204)
	httpRequireStatus(t, mux, "DELETE", "databases/one", "", 204)
	httpRequireStatus(t, mux, "POST", "databases", `{"name":"one"}`, 201)
	httpRequireStatus(t, mux, "POST", "databases/one/write", `{"table":"t","fields":{"n":"new type"}}`, 204)
	if err := old.Write(t.Context(), "t", nil, time.Now(), nil); !errors.Is(err, etsdb.ErrDatabaseDropped) {
		t.Fatal(err)
	}
	w = httpRequireStatus(t, mux, "GET", "databases/one/tables/t", "", 200)
	if !strings.Contains(w.Body.String(), `"n":"new type"`) {
		t.Fatal(w.Body.String())
	}
	w = httpRequireStatus(t, mux, "GET", "databases/two/tables/t", "", 200)
	if !strings.Contains(w.Body.String(), `"n":1`) {
		t.Fatal(w.Body.String())
	}

	for _, tc := range []struct{ method, path, body string }{
		{"POST", "databases", `{"name":"_internal"}`},
		{"POST", "databases/_internal/write", `{"table":"t","fields":{}}`},
		{"POST", "databases/_internal/write/batch", `{"points":[]}`},
		{"POST", "databases/_internal/delete", `{"table":"t"}`},
		{"PATCH", "databases/_internal", `{"retention":"1d"}`},
		{"DELETE", "databases/_internal/tables/t", ""},
		{"DELETE", "databases/_internal", ""},
	} {
		httpRequireStatus(t, mux, tc.method, tc.path, tc.body, 403)
	}
	httpRequireStatus(t, mux, "POST", "databases/_internal/query", `{"table":"missing"}`, 200)
	httpRequireStatus(t, mux, "GET", "databases/_internal/tables/missing/schema", "", 200)
}

func TestHTTPAtomicBatchDeleteAndFieldMerge(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	httpRequireStatus(t, h, "POST", "databases", `{"name":"d"}`, 201)
	base := "databases/d/"
	httpRequireStatus(t, h, "POST", base+"write", `{"table":"t","timestamp":"2026-12-11T00:00:00Z","fields":{"n":1,"old":"yes"}}`, 204)
	httpRequireStatus(t, h, "POST", base+"write/batch", `{"points":[{"table":"uncommitted","fields":{"new":1}},{"table":"t","fields":{"n":"conflict"}}]}`, 409)
	w := httpRequireStatus(t, h, "GET", base+"tables/uncommitted/schema", "", 200)
	if w.Body.String() != "{\"fields\":[]}\n" {
		t.Fatal(w.Body.String())
	}
	w = httpRequireStatus(t, h, "POST", base+"count", `{"table":"t"}`, 200)
	if !strings.Contains(w.Body.String(), `"count":1`) {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, h, "POST", base+"write/batch", `{"points":[{"table":"t","timestamp":"2026-12-11T00:00:00Z","fields":{"n":2}},{"table":"t","timestamp":"2026-12-11T00:00:00Z","fields":{"n":3}},{"table":"clock1","fields":{"n":1}},{"table":"clock2","fields":{"n":1}}]}`, 204)
	w = httpRequireStatus(t, h, "GET", base+"tables/t", "", 200)
	if !strings.Contains(w.Body.String(), `"fields":{"n":3,"old":"yes"}`) {
		t.Fatal(w.Body.String())
	}
	db, _ := s.Database(t.Context(), "d")
	a, err := db.Get(t.Context(), "clock1")
	if err != nil {
		t.Fatal(err)
	}
	b, err := db.Get(t.Context(), "clock2")
	if err != nil || !a.Timestamp.Equal(b.Timestamp) {
		t.Fatal(a, b, err)
	}
	for _, device := range []string{"a", "b"} {
		for i := range 3 {
			body := fmt.Sprintf(`{"table":"history","tags":{"device":%q},"timestamp":"2026-12-11T00:00:0%dZ","fields":{"n":%d}}`, device, i, i)
			httpRequireStatus(t, h, "POST", base+"write", body, 204)
		}
	}
	httpRequireStatus(t, h, "POST", base+"delete", `{"table":"history","tags":{"device":"a"},"since":"2026-12-11T00:00:01Z","until":"2026-12-11T00:00:02Z"}`, 204)
	for device, want := range map[string]int{"a": 2, "b": 3} {
		w := httpRequireStatus(t, h, "POST", base+"count", fmt.Sprintf(`{"table":"history","tags":{"device":%q}}`, device), 200)
		if !strings.Contains(w.Body.String(), fmt.Sprintf(`"count":%d`, want)) {
			t.Fatal(w.Body.String())
		}
	}
	httpRequireStatus(t, h, "DELETE", base+"tables/history", "", 204)
	httpRequireStatus(t, h, "DELETE", base+"tables/history", "", 204)
	w = httpRequireStatus(t, h, "POST", base+"query", `{"table":"history"}`, 200)
	if !strings.Contains(w.Body.String(), `"series":[]`) {
		t.Fatal(w.Body.String())
	}
}

func TestHTTPValidationLimitsAndStatuses(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, opts := range []Options{{MaxRequestBytes: -1}, {MaxJSONResponseBytes: -1}, {StreamChunkRows: -1}} {
		if _, err := NewHandler(s, opts); !errors.Is(err, etsdb.ErrInvalidArgument) {
			t.Fatal(err)
		}
	}
	h, err := NewHandler(s, Options{MaxRequestBytes: 256, MaxJSONResponseBytes: 256, StreamChunkRows: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{"POST", "databases", `{"name":"bad","precision":"week"}`, 400},
		{"POST", "databases", `{"name":""}`, 400},
		{"POST", "databases", `{"name":"bad","compression_window":"-1s"}`, 400},
		{"PATCH", "databases/d", `{"precision":"ms"}`, 400},
		{"PATCH", "databases/d", `{"retention":null}`, 400},
		{"PATCH", "databases/d", `{"retention":""}`, 400},
		{"POST", "databases/d/write", `null`, 400},
		{"POST", "databases/d/write", `[]`, 400},
		{"POST", "databases/d/write", `{"table":"t","fields":{"n":1}} {}`, 400},
		{"POST", "databases/d/write", `{"table":"t","fields":{"n":1},"typo":true}`, 400},
		{"POST", "databases/d/write", `{"table":"t","timestamp":"invalid"}`, 400},
		{"POST", "databases/d/write", `{"table":"t","fields":{"time":1}}`, 400},
		{"POST", "databases/d/write", `{"table":"t","fields":{"n":{}}}`, 400},
		{"POST", "databases/d/write", `{"table":"t","fields":{"n":9223372036854775808}}`, 400},
		{"POST", "databases/d/write", `{"fields":{}}`, 400},
		{"POST", "databases/d/write/batch", `{"points":[{"table":"t","typo":1}]}`, 400},
		{"POST", "databases/d/delete", `{}`, 400},
		{"POST", "databases/d/query", `{"table":"t","since":"2026-12-12T00:00:00Z","until":"2026-12-11T00:00:00Z"}`, 400},
		{"POST", "databases/d/write", `{"table":"t","fields":{"n":1}}` + strings.Repeat(" ", 256), 413},
		{"GET", "databases/d/tables/missing", "", 404},
		{"POST", "databases/d/points", `{}`, 404},
	} {
		w := httpRequireStatus(t, h, tc.method, tc.path, tc.body, tc.status)
		var envelope struct {
			Error httpErrorDetail `json:"error"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &envelope); err != nil || envelope.Error.Code == "" {
			t.Fatal(w.Body.String(), err)
		}
	}
	w := httpRequireStatus(t, h, "PUT", "databases/d/write", "", 405)
	if w.Header().Get("Allow") != "POST" {
		t.Fatal(w.Header())
	}
	for i := range 8 {
		if err := db.Write(t.Context(), "many", nil, time.Now().Add(time.Duration(i)*time.Second), map[string]any{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	w = httpRequireStatus(t, h, "POST", "databases/d/query", `{"table":"many"}`, 422)
	if !strings.Contains(w.Body.String(), `"code":"result_too_large"`) {
		t.Fatal(w.Body.String())
	}
	request := httptest.NewRequest("POST", PathPrefix+"databases/d/query", strings.NewReader(`{"table":"many"}`))
	request.Header.Set("Accept", "application/x-ndjson")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, request)
	if w.Code != 200 || !strings.HasSuffix(w.Body.String(), "{\"type\":\"end\"}\n") {
		t.Fatal(w.Code, w.Body.String())
	}
	if err := db.SetRetention(t.Context(), time.Second); err != nil {
		t.Fatal(err)
	}
	httpRequireStatus(t, h, "POST", "databases/d/write", `{"table":"t","timestamp":"2020-01-01T00:00:00Z","fields":{"n":1}}`, 422)
	if err := db.SetRetention(t.Context(), 0); err != nil {
		t.Fatal(err)
	}
	tooMany := `{"points":[` + strings.TrimSuffix(strings.Repeat(`{"table":"t"},`, 2049), ",") + `]}`
	limited, err := NewHandler(s, Options{MaxRequestBytes: int64(len(tooMany) - 1)})
	if err != nil {
		t.Fatal(err)
	}
	httpRequireStatus(t, limited, "POST", "databases/d/write/batch", tooMany, 413)
	w = httptest.NewRecorder()
	httpWriteError(w, errors.New("unrecognized disk failure"))
	if w.Code != 500 || strings.Contains(w.Body.String(), "disk") {
		t.Fatal(w.Code, w.Body.String())
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	httpRequireStatus(t, h, "GET", "health", "", 503)
	httpRequireStatus(t, h, "POST", "databases/d/query", `{"table":"many"}`, 503)
}

func TestHTTPEncodedNamesAndPrecisions(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	for _, name := range []string{"a/b", ".", "..", "space #?% 中文"} {
		body, _ := json.Marshal(map[string]string{"name": name})
		w := httpRequireStatus(t, h, "POST", "databases", string(body), 201)
		location := w.Header().Get("Location")
		w = httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", location, nil))
		if w.Code != 200 {
			t.Fatalf("name=%q location=%s: %d %s", name, location, w.Code, w.Body.String())
		}
		base := strings.TrimPrefix(location, PathPrefix)
		httpRequireStatus(t, h, "POST", base+"/write", `{"table":"a/b","fields":{"n":1}}`, 204)
		httpRequireStatus(t, h, "GET", base+"/tables/"+url.PathEscape("a/b"), "", 200)
	}
	for _, precision := range []etsdb.TimestampPrecision{etsdb.PrecisionNanosecond, etsdb.PrecisionMicrosecond, etsdb.PrecisionMillisecond, etsdb.PrecisionSecond} {
		name := string(precision)
		httpRequireStatus(t, h, "POST", "databases", fmt.Sprintf(`{"name":%q,"precision":%q}`, name, precision), 201)
		httpRequireStatus(t, h, "POST", "databases/"+name+"/write", `{"table":"t","timestamp":"2026-12-11T00:00:00.123456789Z","fields":{"n":1}}`, 204)
		w := httpRequireStatus(t, h, "GET", "databases/"+name+"/tables/t", "", 200)
		var p httpPointResponse
		if err := json.Unmarshal(w.Body.Bytes(), &p); err != nil {
			t.Fatal(err)
		}
		unit, _ := precision.Duration()
		ts, _ := time.Parse(time.RFC3339Nano, "2026-12-11T00:00:00.123456789Z")
		if !p.Timestamp.Equal(ts.Truncate(unit)) {
			t.Fatal(precision, p.Timestamp)
		}
	}
}

func TestHTTPHistoryCursorScopeAndConcurrentRequests(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	for _, name := range []string{"a", "b"} {
		httpRequireStatus(t, h, "POST", "databases", fmt.Sprintf(`{"name":%q}`, name), 201)
		for i := range 4 {
			httpRequireStatus(t, h, "POST", "databases/"+name+"/write", fmt.Sprintf(`{"table":"t","tags":{"device":"a"},"timestamp":"2026-12-11T00:00:0%dZ","fields":{"n":%d}}`, i, i), 204)
		}
	}
	w := httpRequireStatus(t, h, "GET", "databases/a/tables/t/history?limit=1", "", 200)
	var page httpHistoryResponse
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || page.Next == "" {
		t.Fatal(page, err)
	}
	cursor := url.QueryEscape(page.Next)
	httpRequireStatus(t, h, "GET", "databases/a/tables/t/history?limit=2&cursor="+cursor, "", 200)
	for _, path := range []string{
		"databases/b/tables/t/history?cursor=" + cursor,
		"databases/a/tables/other/history?cursor=" + cursor,
		"databases/a/tables/t/history?reverse=true&cursor=" + cursor,
		"databases/a/tables/t/history?since=2026-12-11T00:00:01Z&cursor=" + cursor,
		"databases/a/tables/t/history?until=2026-12-11T00:00:03Z&cursor=" + cursor,
		"databases/a/tables/t/history?tags=" + url.QueryEscape(`{"device":"a"}`) + "&cursor=" + cursor,
		"databases/a/tables/t/history?reverse=typo",
		"databases/a/tables/t/history?limit=1&limit=2",
		"databases/a/tables/t/history?typo=true",
	} {
		httpRequireStatus(t, h, "GET", path, "", 400)
	}
	httpRequireStatus(t, h, "DELETE", "databases/a/tables/t", "", 204)
	httpRequireStatus(t, h, "POST", "databases/a/write", `{"table":"t","fields":{"n":1}}`, 204)
	httpRequireStatus(t, h, "GET", "databases/a/tables/t/history?cursor="+cursor, "", 400)
	httpRequireStatus(t, h, "DELETE", "databases/a", "", 204)
	httpRequireStatus(t, h, "POST", "databases", `{"name":"a"}`, 201)
	httpRequireStatus(t, h, "GET", "databases/a/tables/t/history?cursor="+cursor, "", 400)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := range 4 {
				w := httpTestRequest(h, "POST", "databases/a/write", fmt.Sprintf(`{"table":"t","tags":{"worker":%q},"fields":{"n":%d}}`, fmt.Sprint(i), n))
				if w.Code != 204 {
					t.Error(w.Code, w.Body.String())
					return
				}
				w = httpTestRequest(h, "POST", "databases/a/query", `{"table":"t"}`)
				if w.Code != 200 {
					t.Error(w.Code, w.Body.String())
					return
				}
			}
		}(i)
	}
	wg.Wait()
}

func TestCoreInvalidArgumentClassification(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, fn := range []func() error{
		func() error { _, err := s.CreateDatabase(t.Context(), "", etsdb.DatabaseOptions{}); return err },
		func() error {
			_, err := s.CreateDatabase(t.Context(), "bad", etsdb.DatabaseOptions{Precision: "bad"})
			return err
		},
		func() error { return db.Write(t.Context(), "t", nil, time.Now(), map[string]any{"n": []int{1}}) },
		func() error { return db.Write(t.Context(), "", nil, time.Now(), nil) },
		func() error { _, err := db.Query(t.Context(), &etsdb.Query{Table: "t", Limit: -1}); return err },
		func() error {
			_, err := db.Query(t.Context(), &etsdb.Query{Table: "t", Fields: []etsdb.QueryField{{Name: "n", Aggregate: "bad"}}, Interval: time.Second, Since: new(time.Now()), Until: new(time.Now().Add(time.Minute))})
			return err
		},
		func() error { return db.Delete(t.Context(), etsdb.DeleteOptions{}) },
		func() error { return db.SetRetention(t.Context(), -1) },
	} {
		if err := fn(); !errors.Is(err, etsdb.ErrInvalidArgument) {
			t.Fatal(err)
		}
	}
}
