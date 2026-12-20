package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/point"
)

func TestHTTPJSONAndNDJSONEquivalent(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	for _, device := range []string{"a", "b"} {
		for _, second := range []int{0, 1, 3, 4} {
			if err := db.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(time.Duration(second)*time.Second), map[string]any{"n": second, "large": json.Number("9223372036854775807"), "missing": nil}); err != nil {
				t.Fatal(err)
			}
		}
	}
	h, err := NewHandler(s, Options{StreamChunkRows: 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{
		`{"table":"t"}`,
		`{"table":"t","limit":5,"offset":2,"reverse":true}`,
		`{"table":"none"}`,
		`{"table":"t","since":"2026-12-11T00:00:00Z","until":"2026-12-11T00:00:05Z","interval":"1s","fields":[{"name":"n","aggregate":"avg"}],"fill":"linear"}`,
		`{"table":"t","since":"2026-12-11T00:00:00Z","until":"2026-12-11T00:00:05Z","fields":[{"name":"n","transform":{"function":"difference"}}]}`,
		`{"table":"t","since":"2026-12-11T00:00:00Z","until":"2026-12-11T00:00:05Z","interval":"1s","fields":[{"name":"n","aggregate":"mean","transform":{"function":"derivative","unit":"1s"}}]}`,
	} {
		jsonResponse := httpRequireStatus(t, h, "POST", "databases/d/query", body, 200)
		var want struct {
			Series []map[string]any `json:"series"`
		}
		decode := json.NewDecoder(bytes.NewReader(jsonResponse.Body.Bytes()))
		decode.UseNumber()
		if err := decode.Decode(&want); err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest("POST", PathPrefix+"databases/d/query", strings.NewReader(body))
		request.Header.Set("Accept", "application/x-ndjson")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, request)
		if w.Code != 200 || w.Header().Get("Content-Type") != "application/x-ndjson" || !w.Flushed {
			t.Fatal(w.Code, w.Header(), w.Body.String())
		}
		decoder := json.NewDecoder(bytes.NewReader(w.Body.Bytes()))
		decoder.UseNumber()
		got := make([]map[string]any, 0)
		end := false
		for {
			var frame map[string]any
			if err := decoder.Decode(&frame); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			if end {
				t.Fatal("data after end")
			}
			switch frame["type"] {
			case "series":
				delete(frame, "type")
				frame["values"] = []any{}
				got = append(got, frame)
			case "rows":
				values := frame["values"].([]any)
				if len(values) == 0 || len(values) > 2 || len(got) == 0 {
					t.Fatal(frame)
				}
				current := got[len(got)-1]
				current["values"] = append(current["values"].([]any), values...)
			case "end":
				end = true
			default:
				t.Fatal("unexpected frame", frame)
			}
		}
		if !end || !reflect.DeepEqual(got, want.Series) {
			t.Fatalf("body=%s\ngot=%#v\nwant=%#v\nstream=%s", body, got, want.Series, w.Body.String())
		}
	}
}

func TestHTTPTransformUnitsAndMedianLimit(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	for i, value := range []int{10, 14} {
		if err := db.Write(t.Context(), "t", nil, base.Add(time.Duration(i)*time.Second), map[string]any{"n": value}); err != nil {
			t.Fatal(err)
		}
	}
	h := mustHTTPHandler(t, s)
	body := `{"table":"t","since":"2026-12-15T00:00:00Z","until":"2026-12-15T00:00:02Z","fields":[{"name":"n","transform":{"function":"derivative","unit":"1s"}}]}`
	response := httpRequireStatus(t, h, "POST", "databases/d/query", body, 200)
	if !strings.Contains(response.Body.String(), `"n_derivative"`) || !strings.Contains(response.Body.String(), `4`) {
		t.Fatal(response.Body.String())
	}
	limited := `{"table":"t","since":"2026-12-15T00:00:00Z","until":"2026-12-15T00:00:02Z","interval":"2s","max_median_samples":1,"fields":[{"name":"n","aggregate":"median"}]}`
	response = httpRequireStatus(t, h, "POST", "databases/d/query", limited, 422)
	if !strings.Contains(response.Body.String(), `"code":"query_limit_exceeded"`) {
		t.Fatal(response.Body.String())
	}
}

func TestHTTPAcceptNegotiation(t *testing.T) {
	s := newHTTPTestStore(t)
	if _, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		accept  string
		status  int
		content string
	}{
		{"", 200, "application/json"},
		{"application/json", 200, "application/json"},
		{"application/x-ndjson", 200, "application/x-ndjson"},
		{"application/x-ndjson;q=0.2, application/json;q=0.9", 200, "application/json"},
		{"application/json;q=0, */*;q=1", 200, "application/x-ndjson"},
		{"application/json;q=0, application/x-ndjson;q=0", 406, "application/json"},
		{"text/csv", 406, "application/json"},
		{"application/json;q=NaN", 400, "application/json"},
	} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest("POST", PathPrefix+"databases/d/query", strings.NewReader(`{"table":"none"}`))
		if tc.accept != "" {
			r.Header.Set("Accept", tc.accept)
		}
		mustHTTPHandler(t, s).ServeHTTP(w, r)
		if w.Code != tc.status || w.Header().Get("Content-Type") != tc.content {
			t.Fatal(tc, w.Code, w.Header(), w.Body.String())
		}
	}
}

// A failing iterator distinguishes storage failures before headers from an
// interrupted stream after rows have already been published.
func TestHTTPStreamErrorBoundaries(t *testing.T) {
	for _, mode := range []string{"before", "first_row", "after", "json", "encode"} {
		t.Run(mode, func(t *testing.T) {
			closed := false
			rows := func(yield func([]point.Value, error) bool) {
				defer func() { closed = true }()
				if mode == "first_row" {
					yield(nil, etsdb.ErrClosed)
					return
				}
				value := point.NewInt(1)
				if mode == "encode" {
					value = point.NewFloat(math.Inf(1))
				}
				if !yield([]point.Value{point.NewTime(time.Now()), value}, nil) {
					return
				}
				yield(nil, etsdb.ErrClosed)
			}
			result := &etsdb.Result{Series: func(yield func(*etsdb.Series, error) bool) {
				if mode == "before" {
					yield(nil, errors.New("storage unavailable"))
					return
				}
				yield(&etsdb.Series{Table: "t", SeriesID: "s", Columns: []string{"time", "n"}, Rows: rows}, nil)
			}}
			h := &storeHTTPHandler{opts: Options{MaxJSONResponseBytes: 1 << 20, StreamChunkRows: 1}}
			w := httptest.NewRecorder()
			r := httptest.NewRequest("POST", "/query", nil)
			var err error
			if mode == "json" {
				err = h.writeQueryJSON(w, r, result)
			} else {
				err = h.writeNDJSON(w, r, result)
			}
			if err != nil {
				httpWriteError(w, err)
			}
			switch mode {
			case "before":
				if w.Code != 500 || strings.Contains(w.Body.String(), `"type"`) {
					t.Fatal(w.Code, w.Body.String())
				}
			case "after":
				if w.Code != 200 || !strings.Contains(w.Body.String(), `"type":"rows"`) || !strings.Contains(w.Body.String(), `"type":"error"`) || strings.Contains(w.Body.String(), `"type":"end"`) || !closed {
					t.Fatal(w.Code, w.Body.String(), closed)
				}
			case "first_row":
				if w.Code != 503 || strings.Contains(w.Body.String(), `"type"`) || !closed {
					t.Fatal(w.Code, w.Body.String(), closed)
				}
			case "json":
				if w.Code != 503 || strings.Contains(w.Body.String(), `"series"`) || !closed {
					t.Fatal(w.Code, w.Body.String(), closed)
				}
			case "encode":
				if w.Code != 200 || !strings.Contains(w.Body.String(), `"type":"error"`) || !strings.Contains(w.Body.String(), `"code":"internal_error"`) || strings.Contains(w.Body.String(), `"type":"end"`) || !closed {
					t.Fatal(w.Code, w.Body.String(), closed)
				}
			}
		})
	}
}

type httpInterruptWriter struct {
	*httptest.ResponseRecorder
	after  int
	writes int
	cancel context.CancelFunc
	fail   bool
}

func (w *httpInterruptWriter) Write(b []byte) (int, error) {
	w.writes++
	if w.writes == w.after {
		if w.cancel != nil {
			w.cancel()
		}
		if w.fail {
			return 0, io.ErrClosedPipe
		}
	}
	return w.ResponseRecorder.Write(b)
}

func TestHTTPStreamStopsOnDisconnectAndCancellation(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			count, closed := 0, false
			result := &etsdb.Result{Series: func(yield func(*etsdb.Series, error) bool) {
				yield(&etsdb.Series{Table: "t", SeriesID: "s", Columns: []string{"time", "n"}, Rows: func(yield func([]point.Value, error) bool) {
					defer func() { closed = true }()
					for i := range 100 {
						count++
						if !yield([]point.Value{point.NewTime(time.Now()), point.NewInt(int64(i))}, nil) {
							return
						}
					}
				}}, nil)
			}}
			h := &storeHTTPHandler{opts: Options{MaxJSONResponseBytes: 1 << 20, StreamChunkRows: 1}}
			w := &httpInterruptWriter{ResponseRecorder: httptest.NewRecorder(), after: 2, fail: fail}
			if !fail {
				w.cancel = cancel
			}
			if err := h.writeNDJSON(w, httptest.NewRequest("POST", "/query", nil).WithContext(ctx), result); err != nil {
				t.Fatal(err)
			}
			if !closed || count != 1 || strings.Contains(w.Body.String(), `"type":"end"`) || w.writes != 2 {
				t.Fatal(closed, count, w.writes, w.Body.String())
			}
		})
	}
	s := newHTTPTestStore(t)
	if _, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	r := httptest.NewRequest("POST", PathPrefix+"databases/d/query", strings.NewReader(`{"table":"t"}`)).WithContext(ctx)
	w := httptest.NewRecorder()
	mustHTTPHandler(t, s).ServeHTTP(w, r)
	if w.Code != 504 {
		t.Fatal(w.Code, w.Body.String())
	}
}

func TestHTTPHistoryResponseLimit(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		if err := db.Write(t.Context(), "t", nil, time.Now().Add(time.Duration(i)*time.Second), map[string]any{"text": strings.Repeat("a", 128)}); err != nil {
			t.Fatal(err)
		}
	}
	h, err := NewHandler(s, Options{MaxJSONResponseBytes: 512})
	if err != nil {
		t.Fatal(err)
	}
	httpRequireStatus(t, h, "GET", "databases/d/tables/t/history?limit=4", "", 422)
}
