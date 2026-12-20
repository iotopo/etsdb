package httpapi

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func TestHTTPFillAndCount(t *testing.T) {
	db, err := createExampleDatabase(t.TempDir(), etsdb.DatabaseOptions{}, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(context.Background())
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, second := range []int{1, 3} {
		if err := db.Write(t.Context(), "t", nil, at.Add(time.Duration(second)*time.Second), map[string]any{"x": second * 2}); err != nil {
			t.Fatal(err)
		}
	}
	handler := mustHTTPHandler(t, db.owner)
	request := func(path, body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httpExampleRequest("POST", path, strings.NewReader(body)))
		return w
	}
	base := fmt.Sprintf(`"table":"t","since":%q,"until":%q,"interval":"1s","fields":[{"name":"x","aggregate":"avg"}]`, at.Format(time.RFC3339Nano), at.Add(5*time.Second).Format(time.RFC3339Nano))
	for _, mode := range []string{"none", "null", "number", "previous", "linear"} {
		extra := fmt.Sprintf(`,"fill":%q`, mode)
		if mode == "number" {
			extra += `,"fill_value":9223372036854775807`
		}
		w := request("/query", "{"+base+extra+"}")
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		var r struct {
			Series []struct {
				Values [][]json.RawMessage `json:"values"`
			} `json:"series"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		want := int64(5)
		if mode == "none" {
			want = 2
		}
		if len(r.Series) != 1 || int64(len(r.Series[0].Values)) != want {
			t.Fatal(mode, w.Body.String())
		}
		if mode == "number" && string(r.Series[0].Values[0][1]) != "9223372036854775807" {
			t.Fatal("fill constant lost integer precision", w.Body.String())
		}
		if mode == "previous" && (string(r.Series[0].Values[0][1]) != "null" || string(r.Series[0].Values[2][1]) != "2") {
			t.Fatal(w.Body.String())
		}
		if mode == "linear" && string(r.Series[0].Values[2][1]) != "4" {
			t.Fatal(w.Body.String())
		}
		w = request("/count", "{"+base+extra+`,"limit":1,"offset":99,"reverse":true}`)
		var count struct {
			Count int64 `json:"count"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &count); err != nil || w.Code != 200 || count.Count != want {
			t.Fatal(mode, w.Code, w.Body.String(), err)
		}
	}
	w := request("/count", `{"table":"t"}`)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"count":2`) {
		t.Fatal(w.Code, w.Body.String())
	}
	for _, bad := range []string{`,"fill":"bad"`, `,"fill":"number"`, `,"fill":"number","fill_value":true`, `,"fill":"null","fill_value":1`, `,"emit_empty":true`} {
		for _, path := range []string{"/query", "/count"} {
			if w := request(path, "{"+base+bad+"}"); w.Code != 400 {
				t.Fatal(path, w.Code, w.Body.String())
			}
		}
	}
}
