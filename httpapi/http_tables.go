package httpapi

import (
	"encoding/base64"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	"github.com/iotopo/etsdb"
)

func (h *storeHTTPHandler) listTables(w http.ResponseWriter, r *http.Request) error {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return httpBadRequest("invalid table parameters")
	}
	for key, v := range values {
		switch key {
		case "prefix", "contains", "order", "limit", "cursor":
		default:
			return httpBadRequest("unknown table parameter %q", key)
		}
		if len(v) != 1 {
			return httpBadRequest("duplicate table parameter %q", key)
		}
	}
	opts := etsdb.TableListOptions{
		Prefix: values.Get("prefix"), Contains: values.Get("contains"),
		Order: etsdb.TableOrder(values.Get("order")), Cursor: values.Get("cursor"),
	}
	// The engine cursor contains the last scanned name, including hidden tables.
	scope := []byte(r.PathValue("database"))
	if h.tableCursor != nil && opts.Cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(opts.Cursor)
		if err != nil {
			return httpBadRequest("invalid table cursor")
		}
		cursor, err := h.tableCursor.Open(nil, nil, raw, scope)
		if err != nil {
			return httpBadRequest("invalid table cursor")
		}
		opts.Cursor = string(cursor)
	}
	if text := values.Get("limit"); text != "" {
		opts.Limit, err = strconv.Atoi(text)
		if err != nil || opts.Limit < 1 {
			return httpBadRequest("limit must be a positive integer")
		}
	}
	db, err := h.database(r)
	if err != nil {
		return err
	}
	page, err := db.ListTablesPage(r.Context(), opts)
	if err != nil {
		return err
	}
	page.Tables = slices.DeleteFunc(page.Tables, func(table string) bool {
		return h.requireTable(r, "data.read", table) != nil
	})
	if h.tableCursor != nil && page.Next != "" {
		page.Next = base64.RawURLEncoding.EncodeToString(h.tableCursor.Seal(nil, nil, []byte(page.Next), scope))
	}
	return h.json(w, http.StatusOK, page)
}
