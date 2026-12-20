package httpapi

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func TestHistoryPagesMatchGroupedQuery(t *testing.T) {
	db, err := createExampleDatabase(t.TempDir(), etsdb.DatabaseOptions{Precision: etsdb.PrecisionMillisecond}, etsdb.Options{Compaction: etsdb.CompactionOptions{Disabled: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, device := range []string{"a", "b", "c"} {
		for i, offset := range []time.Duration{0, time.Millisecond, 2 * time.Hour} {
			if err = db.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(offset), map[string]any{"value": i}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err = db.Compact(t.Context()); err != nil {
		t.Fatal(err)
	}
	handler := mustHTTPHandler(t, db.owner)
	type position struct {
		SeriesID  string
		Timestamp time.Time
	}
	for _, bounded := range []bool{false, true} {
		for _, reverse := range []bool{false, true} {
			q := &etsdb.Query{Table: "t", Reverse: reverse}
			params := url.Values{"reverse": {strconv.FormatBool(reverse)}}
			if bounded {
				q.Since, q.Until = new(at.Add(time.Millisecond)), new(at.Add(2*time.Hour+time.Millisecond))
				params.Set("since", q.Since.Format(time.RFC3339Nano))
				params.Set("until", q.Until.Format(time.RFC3339Nano))
			}
			r, err := db.Query(t.Context(), q)
			if err != nil {
				t.Fatal(err)
			}
			var want []position
			for group, err := range r.Series {
				if err != nil {
					t.Fatal(err)
				}
				for row, err := range group.Rows {
					if err != nil {
						t.Fatal(err)
					}
					want = append(want, position{group.SeriesID, row[0].T})
				}
			}
			for _, limit := range []int{1, 2, 4, 20} {
				t.Run(fmt.Sprintf("bounded=%v/reverse=%v/limit=%d", bounded, reverse, limit), func(t *testing.T) {
					params.Del("cursor")
					params.Set("limit", strconv.Itoa(limit))
					var got []position
					for page := 0; ; page++ {
						if page > len(want) {
							t.Fatal("pagination did not terminate")
						}
						w := httptest.NewRecorder()
						handler.ServeHTTP(w, httpExampleRequest("GET", "/tables/t/history?"+params.Encode(), nil))
						if w.Code != 200 {
							t.Fatal(w.Code, w.Body.String())
						}
						var result httpHistoryResponse
						if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
							t.Fatal(err)
						}
						if len(result.Items) > limit {
							t.Fatal("oversized page", len(result.Items))
						}
						for _, item := range result.Items {
							got = append(got, position{item.SeriesID, item.Timestamp})
						}
						if result.Next == "" {
							break
						}
						if len(result.Items) == 0 {
							t.Fatal("empty page has a cursor")
						}
						params.Set("cursor", result.Next)
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("got=%v\nwant=%v", got, want)
					}
				})
			}
		}
	}
}

func TestHistoryRejectsInvalidPageParameters(t *testing.T) {
	db, err := createExampleDatabase(t.TempDir(), etsdb.DatabaseOptions{}, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	if err = db.Write(t.Context(), "t", nil, time.Now(), map[string]any{"v": 1}); err != nil {
		t.Fatal(err)
	}
	handler := mustHTTPHandler(t, db.owner)
	for _, limit := range []string{"0", "-1", "-2", "nope", strconv.Itoa(int(^uint(0) >> 1)), "999999999999999999999999"} {
		t.Run("limit="+limit, func(t *testing.T) {
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, httpExampleRequest("GET", "/tables/t/history?limit="+limit, nil))
			if w.Code != 400 {
				t.Fatal(w.Code, w.Body.String())
			}
		})
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, httpExampleRequest("GET", "/tables/t/history?limit=1", nil))
	if w.Code != 200 {
		t.Fatal(w.Code, w.Body.String())
	}
	valid := httpHistoryCursor{Version: 1, Table: "t", SeriesID: fmt.Sprintf("%064x", 1), Timestamp: time.Now()}
	encode := func(c httpHistoryCursor) string {
		b, e := json.Marshal(c)
		if e != nil {
			t.Fatal(e)
		}
		return base64.RawURLEncoding.EncodeToString(b)
	}
	invalid := []string{"not-a-cursor", base64.RawURLEncoding.EncodeToString([]byte("{}")), "2024-01-01T00:00:00Z"}
	for _, change := range []func(*httpHistoryCursor){func(c *httpHistoryCursor) { c.Version = 2 }, func(c *httpHistoryCursor) { c.Table = "other" }, func(c *httpHistoryCursor) { c.Reverse = true }, func(c *httpHistoryCursor) { c.SeriesID = "bad" }} {
		c := valid
		change(&c)
		invalid = append(invalid, encode(c))
	}
	for _, cursor := range invalid {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httpExampleRequest("GET", "/tables/t/history?cursor="+url.QueryEscape(cursor), nil))
		if w.Code != 400 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}
