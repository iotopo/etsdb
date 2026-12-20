package httpapi

import (
	"net/http"
	"time"

	"github.com/iotopo/etsdb"
)

// RFC3339 offsets are authoritative. These additional layouts have no zone and
// are interpreted in the database location, never the server's local timezone.
func parseHTTPTime(s etsdb.Database, value string) (time.Time, error) {
	for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02"} {
		if _, err := time.ParseInLocation(layout, value, time.UTC); err == nil {
			return s.ParseTime(layout, value)
		}
	}
	return time.Time{}, httpBadRequest("invalid time %q: expected RFC3339 or YYYY-MM-DD[ HH:MM:SS[.fraction]]", value)
}

func httpTimeBounds(s etsdb.Database, since, until *string) (*time.Time, *time.Time, error) {
	var from, to *time.Time
	for _, bound := range []struct {
		text *string
		out  **time.Time
	}{{since, &from}, {until, &to}} {
		if bound.text != nil {
			t, err := parseHTTPTime(s, *bound.text)
			if err != nil {
				return nil, nil, err
			}
			*bound.out = &t
		}
	}
	return from, to, nil
}

func (h *storeHTTPHandler) decodeQuery(w http.ResponseWriter, r *http.Request, req *httpQueryRequest) (etsdb.Database, error) {
	// Explicit fields override the embedded request's time.Time fields, while
	// retaining strict unknown-field checking and the normal request size limit.
	body := struct {
		*httpQueryRequest
		Since *string `json:"since,omitempty"`
		Until *string `json:"until,omitempty"`
	}{httpQueryRequest: req}
	if err := h.decode(w, r, &body); err != nil {
		return nil, err
	}
	if req.Table == "" {
		return nil, httpBadRequest("table is required")
	}
	if err := h.requireTable(r, "data.read", req.Table); err != nil {
		return nil, err
	}
	db, err := h.database(r)
	if err != nil {
		return nil, err
	}
	req.Since, req.Until, err = httpTimeBounds(db, body.Since, body.Until)
	return db, err
}
