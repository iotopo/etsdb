package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func TestHTTPCreateDatabaseResponseBudgetIsAtomic(t *testing.T) {
	s := newHTTPTestStore(t)
	before, err := s.ListDatabases(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var maxID uint64
	for _, info := range before {
		maxID = max(maxID, info.ID)
	}
	h, err := NewHandler(s, Options{MaxJSONResponseBytes: 64})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		w := httpRequireStatus(t, h, "POST", "databases", `{"name":"reject"}`, 422)
		if w.Header().Get("Location") != "" || !strings.Contains(w.Body.String(), `"code":"result_too_large"`) {
			t.Fatal(w.Header(), w.Body.String())
		}
		if _, err := s.Database(t.Context(), "reject"); !errors.Is(err, etsdb.ErrNotExist) {
			t.Fatalf("failed response created a database: %v", err)
		}
	}
	after, err := s.ListDatabases(t.Context())
	if err != nil || !reflect.DeepEqual(before, after) {
		t.Fatal(before, after, err)
	}
	w := httpRequireStatus(t, mustHTTPHandler(t, s), "POST", "databases", `{"name":"budget"}`, 201)
	var created httpDatabaseResponse
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID != maxID+1 {
		t.Fatalf("rejected creation consumed an ID: %d -> %d", maxID, created.ID)
	}

	// Equal-length names and single-digit IDs give equal-size actual responses.
	// Check the exact byte boundary rather than a conservative upper estimate.
	size := int64(w.Body.Len())
	for _, limit := range []int64{size - 1, size} {
		h, err := NewHandler(s, Options{MaxJSONResponseBytes: limit})
		if err != nil {
			t.Fatal(err)
		}
		status := 422
		if limit == size {
			status = 201
		}
		w := httpRequireStatus(t, h, "POST", "databases", `{"name":"fitted"}`, status)
		if status == 422 {
			if _, err := s.Database(t.Context(), "fitted"); !errors.Is(err, etsdb.ErrNotExist) {
				t.Fatal(err)
			}
		} else if int64(w.Body.Len()) != size {
			t.Fatal(w.Body.Len(), size)
		}
	}

	// Failed creation must also remain absent from the durable catalog.
	path := s.RootPath()
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened, err := etsdb.Open(path, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	if _, err := reopened.Database(t.Context(), "reject"); !errors.Is(err, etsdb.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := reopened.Database(t.Context(), "fitted"); err != nil {
		t.Fatal(err)
	}
}

func TestHTTPBatchUsesStorageLimit(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	h := mustHTTPHandler(t, s)
	point := `{"table":"limit","fields":{"n":9223372036854775807}}`
	points := strings.TrimSuffix(strings.Repeat(point+",", 2049), ",")
	httpRequireStatus(t, h, "POST", "databases/d/write/batch", `{"points":[`+points+`]}`, 204)
	p, err := db.Get(t.Context(), "limit")
	if err != nil || p.Fields["n"].I != math.MaxInt64 {
		t.Fatal(p, err)
	}

	// Without a fixed record-count limit, the extra record is decoded and its
	// normal schema validation error is reported.
	w := httpRequireStatus(t, h, "POST", "databases/d/write/batch", `{"points":[`+points+`,{"table":"rejected","unknown":true}]}`, 400)
	if !strings.Contains(w.Body.String(), `"code":"invalid_argument"`) {
		t.Fatal(w.Body.String())
	}
	fields, err := db.Schema(t.Context(), "rejected")
	if err != nil || len(fields) != 0 {
		t.Fatal(fields, err)
	}
	count, err := db.Count(t.Context(), &etsdb.Query{Table: "limit"})
	if err != nil || count != 1 {
		t.Fatal(count, err)
	}
	for _, body := range []string{`{"points":{}}`, `{"points":[{"table":"t","unknown":true}]}`} {
		httpRequireStatus(t, h, "POST", "databases/d/write/batch", body, 400)
	}
	for _, body := range []string{`{"points":null}`, `{"points":[]}`} {
		httpRequireStatus(t, h, "POST", "databases/d/write/batch", body, 204)
	}
	tooMany := make([]etsdb.Record, 2049)
	tooMany[0] = etsdb.Record{Table: "t", Fields: map[string]any{"invalid": struct{}{}}}
	if err := db.WriteBatch(t.Context(), tooMany); !errors.Is(err, etsdb.ErrInvalidArgument) {
		t.Fatalf("expected field validation before storage submission: %v", err)
	}
}

func TestHTTPQueryOmitsEmptySeries(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	devices := []string{"a", "b", "c"}
	for i, device := range devices {
		if err := db.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(time.Duration(i)*time.Hour), map[string]any{"n": i}); err != nil {
			t.Fatal(err)
		}
	}
	check := func(h http.Handler, body string, want []string) {
		t.Helper()
		w := httpRequireStatus(t, h, "POST", "databases/d/query", body, 200)
		var document struct {
			Series []struct {
				Tags   map[string]string `json:"tags"`
				Values [][]any           `json:"values"`
			} `json:"series"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &document); err != nil {
			t.Fatal(err)
		}
		got := []string{}
		for _, series := range document.Series {
			if len(series.Values) == 0 {
				t.Fatal("empty JSON series", w.Body.String())
			}
			got = append(got, series.Tags["device"])
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("query=%s got=%v want=%v", body, got, want)
		}
		if len(want) == 0 && w.Body.String() != "{\"series\":[]}\n" {
			t.Fatal(w.Body.String())
		}

		r := httptest.NewRequest("POST", PathPrefix+"databases/d/query", strings.NewReader(body))
		r.Header.Set("Accept", "application/x-ndjson")
		w = httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		decoder := json.NewDecoder(strings.NewReader(w.Body.String()))
		got = []string{}
		rows, series, end := 0, false, false
		for {
			var frame struct {
				Type   string            `json:"type"`
				Tags   map[string]string `json:"tags"`
				Values [][]any           `json:"values"`
			}
			if err := decoder.Decode(&frame); err == io.EOF {
				break
			} else if err != nil {
				t.Fatal(err)
			}
			if end {
				t.Fatal("data after end", w.Body.String())
			}
			switch frame.Type {
			case "series":
				if series && rows == 0 {
					t.Fatal("empty NDJSON series", w.Body.String())
				}
				got = append(got, frame.Tags["device"])
				series, rows = true, 0
			case "rows":
				if !series || len(frame.Values) == 0 {
					t.Fatal(w.Body.String())
				}
				rows += len(frame.Values)
			case "end":
				end = true
			default:
				t.Fatal(w.Body.String())
			}
		}
		if !end || series && rows == 0 {
			t.Fatal(w.Body.String())
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatal(got, want, w.Body.String())
		}
		if len(want) == 0 && w.Body.String() != "{\"type\":\"end\"}\n" {
			t.Fatal(w.Body.String())
		}
	}
	h := mustHTTPHandler(t, s)
	check(h, `{"table":"t"}`, devices)
	for i, device := range devices {
		since := at.Add(time.Duration(i) * time.Hour)
		check(h, fmt.Sprintf(`{"table":"t","since":%q,"until":%q}`, since.Format(time.RFC3339Nano), since.Add(time.Second).Format(time.RFC3339Nano)), []string{device})
	}
	empty := `{"table":"t","since":"2026-12-12T00:00:00Z"}`
	check(h, empty, nil)
	base := `"table":"t","since":"2026-12-11T01:00:00Z","until":"2026-12-11T01:00:01Z","interval":"1s","fields":[{"name":"n","aggregate":"avg"}]`
	check(h, "{"+base+`}`, []string{"b"})
	check(h, "{"+base+`,"fill":"null"}`, devices)
	limited, err := NewHandler(s, Options{MaxJSONResponseBytes: 14})
	if err != nil {
		t.Fatal(err)
	}
	check(limited, empty, nil)
	if err := db.Delete(t.Context(), etsdb.DeleteOptions{Table: "t"}); err != nil {
		t.Fatal(err)
	}
	check(h, `{"table":"t"}`, nil)
}

func TestHTTPWholeRangeAggregateWithoutInterval(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	for i, value := range []int{2, 4, 8} {
		if err := db.Write(t.Context(), "t", map[string]string{"device": "a"}, at.Add(time.Duration(i)*time.Second), map[string]any{"n": value}); err != nil {
			t.Fatal(err)
		}
	}
	h := mustHTTPHandler(t, s)
	w := httpRequireStatus(t, h, "POST", "databases/d/query", `{"table":"t","fields":[{"name":"n","aggregate":"avg"},{"name":"n","aggregate":"sum"},{"name":"n","aggregate":"count"}]}`, http.StatusOK)
	var document struct {
		Series []struct {
			Values [][]any `json:"values"`
		} `json:"series"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &document); err != nil {
		t.Fatal(err)
	}
	if len(document.Series) != 1 || len(document.Series[0].Values) != 1 {
		t.Fatalf("whole-range aggregate response=%s", w.Body.String())
	}
	row := document.Series[0].Values[0]
	if len(row) != 4 || math.Abs(row[1].(float64)-14.0/3.0) > 1e-12 || row[2] != float64(14) || row[3] != float64(3) {
		t.Fatalf("whole-range aggregate row=%v", row)
	}
}
