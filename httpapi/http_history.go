package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
	"github.com/iotopo/etsdb/internal/jsonvalue"
	"github.com/iotopo/etsdb/point"
)

type httpHistoryCursor struct {
	Version   int       `json:"v"`
	Table     string    `json:"table"`
	Reverse   bool      `json:"reverse"`
	Scope     string    `json:"scope"`
	SeriesID  string    `json:"series_id"`
	Timestamp time.Time `json:"timestamp"`
}

type httpHistoryResponse struct {
	Items []httpPointResponse `json:"items"`
	Next  string              `json:"next,omitempty"`
}

func httpHistoryOptions(r *http.Request, db etsdb.Database) (*etsdb.Query, int, string, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, 0, "", httpBadRequest("invalid history parameters")
	}
	for key, v := range values {
		switch key {
		case "since", "until", "reverse", "limit", "cursor", "tags", "series_id":
		default:
			return nil, 0, "", httpBadRequest("unknown history parameter %q", key)
		}
		if len(v) != 1 {
			return nil, 0, "", httpBadRequest("duplicate history parameter %q", key)
		}
	}
	q := &etsdb.Query{Table: r.PathValue("table"), SeriesID: values.Get("series_id")}
	for key, target := range map[string]**time.Time{"since": &q.Since, "until": &q.Until} {
		if text := values.Get(key); text != "" {
			t, err := parseHTTPTime(db, text)
			if err != nil {
				return nil, 0, "", httpBadRequest("invalid %s: %v", key, err)
			}
			t = t.UTC()
			*target = &t
		}
	}
	if text := values.Get("reverse"); text != "" {
		q.Reverse, err = strconv.ParseBool(text)
		if err != nil {
			return nil, 0, "", httpBadRequest("invalid reverse")
		}
	}
	if text := values.Get("tags"); text != "" {
		if err := json.Unmarshal([]byte(text), &q.Tags); err != nil {
			return nil, 0, "", httpBadRequest("invalid tags: expected a JSON string map")
		}
	}
	limit := 100
	if text := values.Get("limit"); text != "" {
		limit, err = strconv.Atoi(text)
		if err != nil || limit <= 0 || limit == int(^uint(0)>>1) {
			return nil, 0, "", httpBadRequest("limit must be a positive integer with room for one lookahead row")
		}
	}
	return q, limit, values.Get("cursor"), nil
}

func httpHistoryScope(db etsdb.Database, q *etsdb.Query, tableID string) string {
	instance := db.InstanceID()
	body, _ := json.Marshal(struct {
		Database string
		Table    string
		Query    *etsdb.Query
	}{instance, tableID, q})
	return httpSHA256(body)
}

func httpSHA256(body []byte) string { sum := sha256.Sum256(body); return hex.EncodeToString(sum[:]) }

func httpDecodeHistoryCursor(raw, table string, reverse bool, scope string) (*httpHistoryCursor, error) {
	body, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, httpBadRequest("invalid cursor")
	}
	var c httpHistoryCursor
	if err = json.Unmarshal(body, &c); err != nil || c.Version != 1 || c.Table != table || c.Reverse != reverse || c.Scope != scope {
		return nil, httpBadRequest("invalid cursor or mismatched database, table or query conditions")
	}
	id, err := hex.DecodeString(c.SeriesID)
	if err != nil || len(id) != 32 || hex.EncodeToString(id) != c.SeriesID {
		return nil, httpBadRequest("invalid cursor series")
	}
	return &c, nil
}

func (h *storeHTTPHandler) history(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	q, limit, raw, err := httpHistoryOptions(r, db)
	if err != nil {
		return err
	}
	q, tableID := engine.PinQueryTable(db, q)
	scope := httpHistoryScope(db, q, tableID)
	var cursor *httpHistoryCursor
	if raw != "" {
		cursor, err = httpDecodeHistoryCursor(raw, q.Table, q.Reverse, scope)
		if err != nil {
			return err
		}
		if err := engine.ValidateTime(db, cursor.Timestamp); err != nil {
			return err
		}
	}
	result, err := db.Query(r.Context(), q)
	if err != nil {
		return err
	}
	response, err := h.historyPage(r.Context(), db, q, result, cursor, limit, scope)
	if err != nil {
		return err
	}
	return h.json(w, http.StatusOK, response)
}

func (h *storeHTTPHandler) historyPage(ctx context.Context, db etsdb.Database, q *etsdb.Query, result *etsdb.Result, cursor *httpHistoryCursor, limit int, scope string) (*httpHistoryResponse, error) {
	items := make([]httpPointResponse, 0)
	var bytes int64
	appendRows := func(series *etsdb.Series, resume bool) error {
		for row, err := range series.Rows {
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			if resume && !q.Reverse && !row[0].T.After(cursor.Timestamp) {
				continue
			}
			fields := make(map[string]any, len(series.Columns)-1)
			for i, name := range series.Columns[1:] {
				if row[i+1].Kind != point.KindNull {
					fields[name] = jsonvalue.Value(row[i+1])
				}
			}
			item := httpPointResponse{series.Table, series.SeriesID, series.Tags, jsonvalue.Time(row[0].T), fields}
			if len(items) < limit {
				encoded, err := json.Marshal(item)
				if err != nil {
					return err
				}
				bytes += int64(len(encoded)) + 1
				if bytes > h.opts.MaxJSONResponseBytes {
					return errHTTPResultTooLarge
				}
			}
			items = append(items, item)
			if len(items) == limit+1 {
				break
			}
		}
		return nil
	}
	for series, err := range result.Series {
		if err != nil {
			return nil, err
		}
		if cursor != nil && series.SeriesID < cursor.SeriesID {
			continue
		}
		if cursor != nil && series.SeriesID == cursor.SeriesID {
			resume := *q
			resume.SeriesID = cursor.SeriesID
			if q.Reverse {
				if resume.Until == nil || cursor.Timestamp.Before(*resume.Until) {
					resume.Until = &cursor.Timestamp
				}
			} else if resume.Since == nil || cursor.Timestamp.After(*resume.Since) {
				resume.Since = &cursor.Timestamp
			}
			if resume.Since != nil && resume.Until != nil && !resume.Since.Before(*resume.Until) {
				continue
			}
			r, err := db.Query(ctx, &resume)
			if err != nil {
				return nil, err
			}
			for group, err := range r.Series {
				if err != nil {
					return nil, err
				}
				if err := appendRows(group, true); err != nil {
					return nil, err
				}
			}
		} else if err := appendRows(series, false); err != nil {
			return nil, err
		}
		if len(items) == limit+1 {
			break
		}
	}
	response := &httpHistoryResponse{Items: items}
	if len(items) > limit {
		response.Items = items[:limit]
		last := response.Items[limit-1]
		body, err := json.Marshal(httpHistoryCursor{Version: 1, Table: q.Table, Reverse: q.Reverse, Scope: scope, SeriesID: last.SeriesID, Timestamp: last.Timestamp.UTC()})
		if err != nil {
			return nil, err
		}
		response.Next = base64.RawURLEncoding.EncodeToString(body)
	}
	return response, nil
}
