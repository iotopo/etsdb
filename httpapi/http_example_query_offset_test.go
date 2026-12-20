package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func TestHTTPQueryOffsetAndInt64Limit(t *testing.T) {
	db, err := createExampleDatabase(t.TempDir(), etsdb.DatabaseOptions{}, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, device := range []string{"a", "b"} {
		for i := 0; i < 3; i++ {
			if err = db.Write(t.Context(), "t", map[string]string{"device": device}, at.Add(time.Duration(i)*time.Second), map[string]any{"n": i}); err != nil {
				t.Fatal(err)
			}
		}
	}
	handler := mustHTTPHandler(t, db.owner)
	request := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httpExampleRequest("POST", "/query", strings.NewReader(body)))
		return w
	}
	flatten := func(body string) []string {
		t.Helper()
		var result struct {
			Series []struct {
				ID     string              `json:"series_id"`
				Values [][]json.RawMessage `json:"values"`
			}
		}
		if err := json.Unmarshal([]byte(body), &result); err != nil {
			t.Fatal(err)
		}
		var rows []string
		for _, group := range result.Series {
			for _, row := range group.Values {
				b, err := json.Marshal(row)
				if err != nil {
					t.Fatal(err)
				}
				rows = append(rows, group.ID+string(b))
			}
		}
		return rows
	}
	baseline := request(`{"table":"t"}`)
	if baseline.Code != 200 {
		t.Fatal(baseline.Code, baseline.Body.String())
	}
	all := flatten(baseline.Body.String())
	for _, tc := range []struct{ offset, limit int64 }{{2, 3}, {3, 2}, {1, 0}, {1, math.MaxInt64}, {math.MaxInt32 + 1, math.MaxInt64}, {math.MaxInt64, math.MaxInt64}} {
		w := request(fmt.Sprintf(`{"table":"t","offset":%d,"limit":%d}`, tc.offset, tc.limit))
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		var want []string
		if tc.offset < int64(len(all)) {
			want = all[int(tc.offset):]
			if tc.limit > 0 && tc.limit < int64(len(want)) {
				want = want[:int(tc.limit)]
			}
		}
		if got := flatten(w.Body.String()); !reflect.DeepEqual(got, want) {
			t.Fatal(tc, got, want)
		}
	}
	for _, body := range []string{`{"table":"t","offset":-1}`, `{"table":"t","limit":-1}`, `{"table":"t","offset":9223372036854775808}`, `{"table":"t","limit":9223372036854775808}`} {
		if w := request(body); w.Code != 400 {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}
