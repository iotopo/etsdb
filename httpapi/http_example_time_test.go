package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func TestHTTPTimeAndPrecisionCursor(t *testing.T) {
	db, err := createExampleDatabase(t.TempDir(), etsdb.DatabaseOptions{Precision: etsdb.PrecisionMillisecond}, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	handler := mustHTTPHandler(t, db.owner)
	request := func(method, path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httpExampleRequest(method, path, strings.NewReader(body)))
		if w.Code >= 400 {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		return w
	}
	base := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		body := fmt.Sprintf(`{"table":"one","timestamp":%q,"fields":{"value":%d}}`, base.Add(time.Duration(i)*time.Millisecond+123*time.Microsecond).Format(time.RFC3339Nano), i)
		request("POST", "/write", body)
	}
	page := request("GET", "/tables/one/history?limit=1", "")
	var first httpHistoryResponse
	if err := json.Unmarshal(page.Body.Bytes(), &first); err != nil {
		t.Fatal(err)
	}
	if len(first.Items) != 1 || !first.Items[0].Timestamp.Equal(base) || first.Next == "" {
		t.Fatalf("first page=%+v", first)
	}
	page = request("GET", "/tables/one/history?limit=1&cursor="+url.QueryEscape(first.Next), "")
	var second httpHistoryResponse
	if err := json.Unmarshal(page.Body.Bytes(), &second); err != nil {
		t.Fatal(err)
	}
	if len(second.Items) != 1 || !second.Items[0].Timestamp.Equal(base.Add(time.Millisecond)) {
		t.Fatalf("second page=%+v", second)
	}

	page = request("GET", "/tables/one/history?since="+url.QueryEscape(base.Add(time.Millisecond).Format(time.RFC3339Nano))+"&until="+url.QueryEscape(base.Add(2*time.Millisecond).Format(time.RFC3339Nano)), "")
	var bounded httpHistoryResponse
	if err := json.Unmarshal(page.Body.Bytes(), &bounded); err != nil {
		t.Fatal(err)
	}
	if len(bounded.Items) != 1 || !bounded.Items[0].Timestamp.Equal(base.Add(time.Millisecond)) {
		t.Fatalf("bounded history=%+v", bounded)
	}
	page = request("GET", "/tables/one/history?limit=1&reverse=true", "")
	var firstReverse httpHistoryResponse
	if err := json.Unmarshal(page.Body.Bytes(), &firstReverse); err != nil {
		t.Fatal(err)
	}
	page = request("GET", "/tables/one/history?limit=1&reverse=true&cursor="+url.QueryEscape(firstReverse.Next), "")
	var reverse httpHistoryResponse
	if err := json.Unmarshal(page.Body.Bytes(), &reverse); err != nil {
		t.Fatal(err)
	}
	if len(reverse.Items) != 1 || !reverse.Items[0].Timestamp.Equal(base.Add(time.Millisecond)) {
		t.Fatalf("reverse history=%+v", reverse)
	}
	body := fmt.Sprintf(`{"table":"one","since":%q,"until":%q}`, base.Add(time.Millisecond).Format(time.RFC3339Nano), base.Add(2*time.Millisecond).Format(time.RFC3339Nano))
	page = request("POST", "/query", body)
	var rows struct {
		Series []struct {
			Table   string   `json:"table"`
			Columns []string `json:"columns"`
			Values  [][]any  `json:"values"`
		} `json:"series"`
	}
	if err := json.Unmarshal(page.Body.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows.Series[0].Values) != 1 || rows.Series[0].Values[0][0] != base.Add(time.Millisecond).Format(time.RFC3339Nano) {
		t.Fatalf("query=%+v", rows)
	}
	body = fmt.Sprintf(`{"table":"one","interval":"1ms","fields":[{"name":"value","aggregate":"avg","alias":"avg"},{"name":"value","aggregate":"count","alias":"count"}],"limit":1,"since":%q,"until":%q}`, base.Format(time.RFC3339Nano), base.Add(3*time.Millisecond).Format(time.RFC3339Nano))
	page = request("POST", "/query", body)
	if err := json.Unmarshal(page.Body.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows.Series[0].Values) != 1 || rows.Series[0].Values[0][2] != float64(1) || rows.Series[0].Values[0][1] != float64(0) {
		t.Fatalf("aggregate=%+v", rows)
	}
	body = fmt.Sprintf(`{"table":"one","interval":"3ms","fields":[{"name":"value","aggregate":"avg"},{"name":"value","aggregate":"max"}],"since":%q,"until":%q}`, base.Format(time.RFC3339Nano), base.Add(3*time.Millisecond).Format(time.RFC3339Nano))
	page = request("POST", "/query", body)
	if err := json.Unmarshal(page.Body.Bytes(), &rows); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rows.Series[0].Columns, []string{"time", "value_avg", "value_max"}) || len(rows.Series[0].Values) != 1 || rows.Series[0].Values[0][1] != float64(1) || rows.Series[0].Values[0][2] != float64(2) {
		t.Fatalf("default aggregate names=%+v", rows)
	}
	var document map[string]any
	if err := json.Unmarshal(page.Body.Bytes(), &document); err != nil {
		t.Fatal(err)
	}
	if len(document) != 1 || document["series"] == nil {
		t.Fatalf("unexpected table envelope=%v", document)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httpExampleRequest("POST", "/query", strings.NewReader(`{"interval":"1mo"}`)))
	if w.Code != 400 {
		t.Fatalf("invalid interval status=%d", w.Code)
	}
	w = httptest.NewRecorder()
	body = strings.ReplaceAll(body, `"aggregate":"max"`, `"aggregate":"avg"`)
	handler.ServeHTTP(w, httpExampleRequest("POST", "/query", strings.NewReader(body)))
	if w.Code != 400 {
		t.Fatalf("duplicate column status=%d: %s", w.Code, w.Body.String())
	}
}

func TestHTTPQueryRequestIntervalDuration(t *testing.T) {
	base := time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)
	for text, want := range map[string]time.Duration{"": 0, "5m": 5 * time.Minute, "1w": 7 * 24 * time.Hour, "1h30m": 90 * time.Minute} {
		req := httpQueryRequest{Table: "a", Interval: text, Since: new(base), Until: new(base.Add(24 * time.Hour))}
		q, err := req.toQuery()
		if err != nil || q.Interval != want {
			t.Fatalf("interval %q: query=%+v err=%v", text, q, err)
		}
	}
	for _, text := range []string{"0s", "-1s", "bad"} {
		if _, err := (&httpQueryRequest{Interval: text}).toQuery(); err == nil {
			t.Fatalf("accepted invalid HTTP interval %q", text)
		}
	}
}

func TestHTTPTagQuery(t *testing.T) {
	db, err := createExampleDatabase(t.TempDir(), etsdb.DatabaseOptions{}, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	handler := mustHTTPHandler(t, db.owner)
	for _, line := range []string{"A", "B"} {
		w := httptest.NewRecorder()
		body := fmt.Sprintf(`{"table":"same","timestamp":"2026-12-11T08:00:00Z","tags":{"line":%q},"fields":{"n":1}}`, line)
		handler.ServeHTTP(w, httpExampleRequest("POST", "/write", strings.NewReader(body)))
		if w.Code != 204 {
			t.Fatalf("write: %d %s", w.Code, w.Body.String())
		}
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httpExampleRequest("POST", "/query", strings.NewReader(`{"table":"same","tags":{"line":"A"},"fields":[{"name":"n"}]}`)))
	var table struct {
		Series []struct {
			Columns []string
			Values  [][]any
		}
	}
	if err := json.Unmarshal(w.Body.Bytes(), &table); err != nil || w.Code != 200 || len(table.Series[0].Values) != 1 || table.Series[0].Values[0][1] != float64(1) {
		t.Fatalf("tag query: %d %s err=%v", w.Code, w.Body.String(), err)
	}
	w = httptest.NewRecorder()
	handler.ServeHTTP(w, httpExampleRequest("POST", "/query", strings.NewReader(`{"filters":[]}`)))
	if w.Code != 400 {
		t.Fatalf("removed filters were silently accepted: %d", w.Code)
	}
}
