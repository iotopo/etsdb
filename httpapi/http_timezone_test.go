package httpapi

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func TestHTTPDatabaseTimezone(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	created := httpRequireStatus(t, h, "POST", "databases", `{"name":"shanghai","timezone":"Asia/Shanghai"}`, 201)
	if !strings.Contains(created.Body.String(), `"timezone":"Asia/Shanghai"`) {
		t.Fatal(created.Body.String())
	}
	for _, path := range []string{"databases", "databases/shanghai"} {
		w := httpRequireStatus(t, h, "GET", path, "", 200)
		if !strings.Contains(w.Body.String(), `"timezone":"Asia/Shanghai"`) {
			t.Fatal(w.Body.String())
		}
	}
	for _, body := range []string{`{"name":"bad","timezone":"invalid"}`} {
		httpRequireStatus(t, h, "POST", "databases", body, 400)
	}
	httpRequireStatus(t, h, "GET", "databases/bad", "", 404)
	httpRequireStatus(t, h, "PATCH", "databases/shanghai", `{"timezone":"UTC"}`, 400)
	base := "databases/shanghai/"
	httpRequireStatus(t, h, "POST", base+"write", `{"table":"t","timestamp":"2026-12-15 08:00:00.123456","fields":{"n":9223372036854775807}}`, 204)
	httpRequireStatus(t, h, "POST", base+"write/batch", `{"points":[{"table":"t","timestamp":"2026-12-15T08:00:01","fields":{"n":2}},{"table":"t","timestamp":"2026-12-15T03:00:02+03:00","fields":{"n":3}}]}`, 204)
	body := `{"table":"t","since":"2026-12-15 08:00:00","until":"2026-12-15T00:00:03Z"}`
	w := httpRequireStatus(t, h, "POST", base+"query", body, 200)
	for _, expected := range []string{"2026-12-15T08:00:00.123+08:00", "2026-12-15T08:00:01+08:00", "2026-12-15T08:00:02+08:00", "9223372036854775807"} {
		if !strings.Contains(w.Body.String(), expected) {
			t.Fatal("missing", expected, w.Body.String())
		}
	}
	w = httpRequireStatus(t, h, "POST", base+"count", body, 200)
	if !strings.Contains(w.Body.String(), `"count":3`) {
		t.Fatal(w.Body.String())
	}
	w = httpRequireStatus(t, h, "GET", base+"tables/t", "", 200)
	if !strings.Contains(w.Body.String(), "2026-12-15T08:00:02+08:00") {
		t.Fatal(w.Body.String())
	}
	request := httptest.NewRequest("POST", PathPrefix+base+"query", strings.NewReader(body))
	request.Header.Set("Accept", "application/x-ndjson")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, request)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "2026-12-15T08:00:01+08:00") || !strings.Contains(w.Body.String(), `"type":"end"`) {
		t.Fatal(w.Code, w.Body.String())
	}
	w = httpRequireStatus(t, h, "POST", base+"query", `{"table":"t","since":"2026-12-15","until":"2026-12-16","interval":"1h","fields":[{"name":"n","aggregate":"count"}]}`, 200)
	if !strings.Contains(w.Body.String(), "2026-12-15T08:00:00+08:00") {
		t.Fatal(w.Body.String())
	}
	params := "?limit=1&since=" + url.QueryEscape("2026-12-15 08:00:00") + "&until=" + url.QueryEscape("2026-12-15 08:00:03")
	w = httpRequireStatus(t, h, "GET", base+"tables/t/history"+params, "", 200)
	var page httpHistoryResponse
	if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || len(page.Items) != 1 || page.Next == "" {
		t.Fatal(page, err)
	}
	if !strings.Contains(w.Body.String(), "2026-12-15T08:00:00.123+08:00") {
		t.Fatal(w.Body.String())
	}
	cursorBody, err := base64.RawURLEncoding.DecodeString(page.Next)
	if err != nil {
		t.Fatal(err)
	}
	var decodedCursor httpHistoryCursor
	if err := json.Unmarshal(cursorBody, &decodedCursor); err != nil || decodedCursor.Timestamp.Location() != time.UTC || !decodedCursor.Timestamp.Equal(time.Date(2026, 12, 15, 0, 0, 0, 123000000, time.UTC)) {
		t.Fatal("history cursor must use its exact UTC instant", decodedCursor, err)
	}
	// Equivalent explicit UTC conditions must accept the same history cursor.
	params = "?limit=1&since=" + url.QueryEscape("2026-12-15T00:00:00Z") + "&until=" + url.QueryEscape("2026-12-15T00:00:03Z")
	w = httpRequireStatus(t, h, "GET", base+"tables/t/history"+params+"&cursor="+url.QueryEscape(page.Next), "", 200)
	if !strings.Contains(w.Body.String(), "2026-12-15T08:00:01+08:00") {
		t.Fatal(w.Body.String())
	}
	// A later malformed timestamp must not commit any earlier batch item.
	httpRequireStatus(t, h, "POST", base+"write/batch", `{"points":[{"table":"t","timestamp":"2026-12-15 08:00:04","fields":{"n":4}},{"table":"t","timestamp":"bad","fields":{"n":5}}]}`, 400)
	for _, invalid := range []string{
		`{"table":"t","since":"not a date"}`,
		`{"table":"t","since":123}`,
		`{"table":"t","since":"2026-12-15","unknown":true}`,
	} {
		httpRequireStatus(t, h, "POST", base+"query", invalid, 400)
	}
	httpRequireStatus(t, h, "POST", base+"delete", `{"table":"t","since":"2026-12-15 08:00:00","until":"2026-12-15 08:00:01"}`, 204)
	w = httpRequireStatus(t, h, "POST", base+"count", `{"table":"t"}`, 200)
	if !strings.Contains(w.Body.String(), `"count":2`) {
		t.Fatal(w.Body.String())
	}
	w = httpRequireStatus(t, h, "POST", "databases", `{"name":"default"}`, 201)
	if !strings.Contains(w.Body.String(), `"timezone":"UTC"`) {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, h, "POST", "databases/default/write", `{"table":"t","timestamp":"2026-12-15 08:00:00","fields":{"n":1}}`, 204)
	w = httpRequireStatus(t, h, "GET", "databases/default/tables/t", "", 200)
	if !strings.Contains(w.Body.String(), "2026-12-15T08:00:00Z") {
		t.Fatal(w.Body.String())
	}
}

func TestHTTPLocalTimezone(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	w := httpRequireStatus(t, h, "POST", "databases", `{"name":"local","timezone":"Local"}`, 201)
	if !strings.Contains(w.Body.String(), `"timezone":"Local"`) {
		t.Fatal(w.Body.String())
	}
	d, err := s.Database(t.Context(), "local")
	if err != nil || d.Location() != time.Local {
		t.Fatal(d, err)
	}
	httpRequireStatus(t, h, "POST", "databases/local/write", `{"table":"t","timestamp":"2026-12-16 08:00:00","fields":{"n":1}}`, 204)
	w = httpRequireStatus(t, h, "GET", "databases/local/tables/t", "", 200)
	var response struct{ Timestamp time.Time }
	want := time.Date(2026, 12, 16, 8, 0, 0, 0, time.Local)
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil || !response.Timestamp.Equal(want) {
		t.Fatal(response, err)
	}
	w = httpRequireStatus(t, h, "GET", "databases/local", "", 200)
	if !strings.Contains(w.Body.String(), `"timezone":"Local"`) {
		t.Fatal(w.Body.String())
	}
}

func TestHTTPTimezoneGapRejectedWithoutMutation(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	httpRequireStatus(t, h, "POST", "databases", `{"name":"ny","timezone":"America/New_York"}`, 201)
	base := "databases/ny/"
	httpRequireStatus(t, h, "POST", base+"write", `{"table":"t","timestamp":"2026-03-08 01:30:00","fields":{"n":1}}`, 204)
	for _, stamp := range []string{"2026-03-08 02:30:00", "2026-03-08T02:30:00.123"} {
		httpRequireStatus(t, h, "POST", base+"write", fmt.Sprintf(`{"table":"t","timestamp":%q,"fields":{"n":2}}`, stamp), 400)
	}
	httpRequireStatus(t, h, "POST", base+"write/batch", `{"points":[{"table":"t","timestamp":"2026-03-08 03:30:00","fields":{"n":3}},{"table":"t","timestamp":"2026-03-08 02:30:00","fields":{"n":2}}]}`, 400)
	for _, endpoint := range []string{"query", "count", "delete"} {
		httpRequireStatus(t, h, "POST", base+endpoint, `{"table":"t","since":"2026-03-08 02:30:00"}`, 400)
		httpRequireStatus(t, h, "POST", base+endpoint, `{"table":"t","until":"2026-03-08 02:30:00"}`, 400)
	}
	httpRequireStatus(t, h, "GET", base+"tables/t/history?since="+url.QueryEscape("2026-03-08 02:30:00"), "", 400)
	w := httpRequireStatus(t, h, "POST", base+"query", `{"table":"t"}`, 200)
	if !strings.Contains(w.Body.String(), `"2026-03-08T01:30:00-05:00",1]`) {
		t.Fatal("gap write overwrote existing sample", w.Body.String())
	}
	w = httpRequireStatus(t, h, "POST", base+"count", `{"table":"t"}`, 200)
	if !strings.Contains(w.Body.String(), `"count":1`) {
		t.Fatal("invalid batch committed a partial result", w.Body.String())
	}
	// An explicit numeric offset remains authoritative, even when the same
	// wall-clock value does not exist in the database's location.
	httpRequireStatus(t, h, "POST", base+"write", `{"table":"t","timestamp":"2026-03-08T02:30:00-05:00","fields":{"n":3}}`, 204)
	w = httpRequireStatus(t, h, "GET", base+"tables/t", "", 200)
	if !strings.Contains(w.Body.String(), `2026-03-08T03:30:00-04:00`) {
		t.Fatal(w.Body.String())
	}
}

func TestHTTPTimezoneHistoricalJSONAndPagination(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	loc, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	d, err := s.CreateDatabase(t.Context(), "shanghai", etsdb.DatabaseOptions{Timezone: loc})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(1900, 1, 1, 0, 0, 0, 123000000, time.UTC)
	for i := range 3 {
		stamp := at.Add(time.Duration(i) * time.Second)
		if err := d.Write(t.Context(), "t", nil, stamp, map[string]any{"clock": stamp}); err != nil {
			t.Fatal(err)
		}
	}
	base := "databases/shanghai/"
	for _, compact := range []bool{false, true} {
		if compact {
			if err := d.Compact(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		w := httpRequireStatus(t, h, "GET", base+"tables/t", "", 200)
		var latest struct {
			Timestamp time.Time
			Fields    map[string]time.Time
		}
		if err := json.Unmarshal(w.Body.Bytes(), &latest); err != nil || !latest.Timestamp.Equal(at.Add(2*time.Second)) || !latest.Fields["clock"].Equal(latest.Timestamp) {
			t.Fatal("latest time changed instant", latest, err)
		}
		for _, ndjson := range []bool{false, true} {
			r := httptest.NewRequest("POST", PathPrefix+base+"query", strings.NewReader(`{"table":"t"}`))
			if ndjson {
				r.Header.Set("Accept", "application/x-ndjson")
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != 200 {
				t.Fatal(w.Code, w.Body.String())
			}
			for i := range 3 {
				// Both the sample timestamp and the time-typed field must round-trip.
				want := at.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano)
				if strings.Count(w.Body.String(), want) != 2 {
					t.Fatal("query time changed instant", want, w.Body.String())
				}
			}
		}
		for _, reverse := range []bool{false, true} {
			cursor := ""
			for i := range 3 {
				path := base + "tables/t/history?limit=1&reverse=" + fmt.Sprint(reverse)
				if cursor != "" {
					path += "&cursor=" + url.QueryEscape(cursor)
				}
				w := httpRequireStatus(t, h, "GET", path, "", 200)
				var page struct {
					Items []struct {
						Timestamp time.Time
						Fields    map[string]time.Time
					}
					Next string
				}
				if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil || len(page.Items) != 1 {
					t.Fatal("history skipped a sample", reverse, i, page, err)
				}
				index := i
				if reverse {
					index = 2 - i
				}
				want := at.Add(time.Duration(index) * time.Second)
				if !page.Items[0].Timestamp.Equal(want) || !page.Items[0].Fields["clock"].Equal(want) {
					t.Fatal("history time changed instant", page.Items[0], want)
				}
				cursor = page.Next
				if i == 2 {
					if cursor != "" {
						t.Fatal("unexpected extra history page", cursor)
					}
					continue
				}
				body, err := base64.RawURLEncoding.DecodeString(cursor)
				if err != nil {
					t.Fatal(err)
				}
				var decoded httpHistoryCursor
				if err := json.Unmarshal(body, &decoded); err != nil || !decoded.Timestamp.Equal(want) || decoded.Timestamp.Location() != time.UTC {
					t.Fatal("cursor must preserve its UTC instant", decoded, err)
				}
			}
		}
	}
}
