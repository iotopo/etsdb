package httpapi

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/jsonvalue"
	"github.com/iotopo/etsdb/point"
)

type httpQueryRequest struct {
	Interval         string            `json:"interval,omitempty"`
	Fields           []httpQueryField  `json:"fields,omitempty"`
	Fill             etsdb.FillMode    `json:"fill,omitempty"`
	FillValue        json.RawMessage   `json:"fill_value,omitempty"`
	Table            string            `json:"table"`
	Tags             map[string]string `json:"tags,omitempty"`
	SeriesID         string            `json:"series_id,omitempty"`
	Since            *time.Time        `json:"since,omitempty"`
	Until            *time.Time        `json:"until,omitempty"`
	Limit            int64             `json:"limit,omitempty"`
	Offset           int64             `json:"offset,omitempty"`
	Reverse          bool              `json:"reverse,omitempty"`
	MaxMedianSamples int64             `json:"max_median_samples,omitempty"`
}

type httpQueryField struct {
	Name      string                `json:"name"`
	Aggregate etsdb.Aggregate       `json:"aggregate"`
	Alias     string                `json:"alias,omitempty"`
	Transform *httpTransformOptions `json:"transform,omitempty"`
}

type httpTransformOptions struct {
	Function etsdb.Transform `json:"function"`
	Unit     string          `json:"unit,omitempty"`
}

func (r *httpQueryRequest) toQuery() (*etsdb.Query, error) {
	if r.Table == "" {
		return nil, httpBadRequest("table is required")
	}
	if r.Limit < 0 || r.Offset < 0 {
		return nil, httpBadRequest("limit and offset must not be negative")
	}
	var value any
	if len(r.FillValue) > 0 {
		d := json.NewDecoder(bytes.NewReader(r.FillValue))
		d.UseNumber()
		if err := d.Decode(&value); err != nil {
			return nil, httpBadRequest("invalid fill_value: %v", err)
		}
	}
	var interval time.Duration
	if r.Interval != "" {
		var err error
		interval, err = etsdb.ParseInterval(r.Interval)
		if err != nil {
			return nil, invalidArgument(err)
		}
		if r.Since == nil || r.Until == nil || !r.Since.Before(*r.Until) || r.Reverse {
			return nil, httpBadRequest("interval queries require finite since < until and ascending order")
		}
	}
	fields := make([]etsdb.QueryField, len(r.Fields))
	for i, field := range r.Fields {
		fields[i] = etsdb.QueryField{Name: field.Name, Aggregate: field.Aggregate, Alias: field.Alias}
		if field.Transform != nil {
			transform := &etsdb.TransformOptions{Function: field.Transform.Function}
			if field.Transform.Unit != "" {
				unit, err := etsdb.ParseInterval(field.Transform.Unit)
				if err != nil {
					return nil, invalidArgumentf("invalid transform unit: %w", err)
				}
				transform.Unit = unit
			}
			fields[i].Transform = transform
		}
	}
	if r.MaxMedianSamples < 0 {
		return nil, invalidArgumentf("max_median_samples must not be negative")
	}
	return &etsdb.Query{Interval: interval, Fields: fields, Fill: r.Fill, FillValue: value, Table: r.Table, Tags: r.Tags, SeriesID: r.SeriesID, Since: r.Since, Until: r.Until, Limit: r.Limit, Offset: r.Offset, Reverse: r.Reverse, MaxMedianSamples: r.MaxMedianSamples}, nil
}

func (h *storeHTTPHandler) query(w http.ResponseWriter, r *http.Request) error {
	var req httpQueryRequest
	db, err := h.decodeQuery(w, r, &req)
	if err != nil {
		return err
	}
	q, err := req.toQuery()
	if err != nil {
		return err
	}
	ndjson, acceptable, err := httpQueryFormat(r.Header.Values("Accept"))
	if err != nil {
		return err
	}
	if !acceptable {
		httpWriteAPIError(w, http.StatusNotAcceptable, "not_acceptable", "supported query formats: application/json, application/x-ndjson")
		return nil
	}
	w.Header().Add("Vary", "Accept")
	result, err := db.Query(r.Context(), q)
	if err != nil {
		return err
	}
	if ndjson {
		return h.writeNDJSON(w, r, result)
	}
	return h.writeQueryJSON(w, r, result)
}

// A more specific media range takes precedence over a wildcard, including q=0.
// With equal preference, JSON is the default.
func httpQueryFormat(headers []string) (ndjson, acceptable bool, err error) {
	if len(headers) == 0 || strings.TrimSpace(strings.Join(headers, ",")) == "" {
		return false, true, nil
	}
	scores := [2]float64{-1, -1}
	specificity := [2]int{-1, -1}
	for _, header := range headers {
		for _, item := range strings.Split(header, ",") {
			media, params, e := mime.ParseMediaType(strings.TrimSpace(item))
			if e != nil {
				return false, false, httpBadRequest("invalid Accept header")
			}
			q := 1.0
			if raw, ok := params["q"]; ok {
				q, e = strconv.ParseFloat(raw, 64)
				if e != nil || !(q >= 0 && q <= 1) {
					return false, false, httpBadRequest("invalid Accept quality")
				}
			}
			for i, candidate := range []string{"application/json", "application/x-ndjson"} {
				spec := -1
				switch strings.ToLower(media) {
				case candidate:
					spec = 2
				case "application/*":
					spec = 1
				case "*/*":
					spec = 0
				}
				if spec >= 0 && (spec > specificity[i] || spec == specificity[i] && q > scores[i]) {
					specificity[i], scores[i] = spec, q
				}
			}
		}
	}
	return scores[1] > scores[0], scores[0] > 0 || scores[1] > 0, nil
}

func (h *storeHTTPHandler) count(w http.ResponseWriter, r *http.Request) error {
	var req httpQueryRequest
	db, err := h.decodeQuery(w, r, &req)
	if err != nil {
		return err
	}
	req.Limit, req.Offset, req.Reverse = 0, 0, false
	q, err := req.toQuery()
	if err != nil {
		return err
	}
	n, err := db.Count(r.Context(), q)
	if err != nil {
		return err
	}
	return h.json(w, http.StatusOK, struct {
		Count int64 `json:"count"`
	}{n})
}

type httpSeriesMetadata struct {
	Table    string            `json:"table"`
	SeriesID string            `json:"series_id"`
	Tags     map[string]string `json:"tags"`
	Columns  []string          `json:"columns"`
}

func httpSeriesInfo(s *etsdb.Series) httpSeriesMetadata {
	return httpSeriesMetadata{s.Table, s.SeriesID, s.Tags, s.Columns}
}

func httpRowValues(row []point.Value) []any {
	out := make([]any, len(row))
	for i, value := range row {
		out[i] = jsonvalue.Value(value)
	}
	return out
}

// JSON is encoded incrementally into a bounded buffer. Nothing is published
// until the entire iterator succeeds, and no CollectedResult is retained.
func (h *storeHTTPHandler) writeQueryJSON(w http.ResponseWriter, r *http.Request, result *etsdb.Result) error {
	b := &httpJSONBuffer{max: h.opts.MaxJSONResponseBytes}
	if _, err := b.WriteString(`{"series":[`); err != nil {
		return err
	}
	encoder := json.NewEncoder(b)
	firstSeries := true
	for s, err := range result.Series {
		if err != nil {
			return err
		}
		if err := r.Context().Err(); err != nil {
			return err
		}
		seriesStarted := false
		for row, err := range s.Rows {
			if err != nil {
				return err
			}
			if err := r.Context().Err(); err != nil {
				return err
			}
			if !seriesStarted {
				if !firstSeries {
					if _, err := b.WriteString(","); err != nil {
						return err
					}
				}
				meta, err := json.Marshal(httpSeriesInfo(s))
				if err != nil {
					return err
				}
				if _, err := b.Write(meta[:len(meta)-1]); err != nil {
					return err
				}
				if _, err := b.WriteString(`,"values":[`); err != nil {
					return err
				}
				firstSeries, seriesStarted = false, true
			} else {
				if _, err := b.WriteString(","); err != nil {
					return err
				}
			}
			if err := encoder.Encode(httpRowValues(row)); err != nil {
				return err
			}
		}
		if seriesStarted {
			if _, err := b.WriteString("]}"); err != nil {
				return err
			}
		}
	}
	if err := r.Context().Err(); err != nil {
		return err
	}
	if _, err := b.WriteString("]}\n"); err != nil {
		return err
	}
	httpSendJSON(w, http.StatusOK, b.Bytes())
	return nil
}

// After publication, an error frame terminates the stream. A transport error or
// cancellation terminates silently; absence of end still means incomplete data.
type httpStreamEncodingError struct{ error }

func (e httpStreamEncodingError) Unwrap() error { return e.error }

func (h *storeHTTPHandler) writeNDJSON(w http.ResponseWriter, r *http.Request, result *etsdb.Result) error {
	started := false
	send := func(value any) error {
		if err := r.Context().Err(); err != nil {
			return err
		}
		body, err := json.Marshal(value)
		if err != nil {
			return httpStreamEncodingError{err}
		}
		body = append(body, '\n')
		if !started {
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.WriteHeader(http.StatusOK)
			started = true
		}
		n, err := w.Write(body)
		if err != nil {
			return err
		}
		if n != len(body) {
			return io.ErrShortWrite
		}
		if err := r.Context().Err(); err != nil {
			return err
		}
		err = http.NewResponseController(w).Flush()
		if errors.Is(err, http.ErrNotSupported) {
			return nil
		}
		return err
	}
	fail := func(err error) error {
		if !started {
			return err
		}
		_, code := httpClassifyError(err)
		message := err.Error()
		if code == "internal_error" {
			message = "internal server error"
		}
		_ = send(struct {
			Type  string          `json:"type"`
			Error httpErrorDetail `json:"error"`
		}{"error", httpErrorDetail{code, message}})
		return nil
	}
	sendFailure := func(err error) error {
		var encodingError httpStreamEncodingError
		if errors.As(err, &encodingError) {
			return fail(err)
		}
		return nil // The transport failed or the client canceled; do not write again.
	}
	for s, err := range result.Series {
		if err != nil {
			return fail(err)
		}
		seriesStarted := false
		var rows [][]any
		flush := func() error {
			if len(rows) == 0 {
				return nil
			}
			err := send(struct {
				Type   string  `json:"type"`
				Values [][]any `json:"values"`
			}{"rows", rows})
			rows = nil
			return err
		}
		for row, err := range s.Rows {
			if err != nil {
				return fail(err)
			}
			if err := r.Context().Err(); err != nil {
				return nil
			}
			if !seriesStarted {
				if err := send(struct {
					Type string `json:"type"`
					httpSeriesMetadata
				}{"series", httpSeriesInfo(s)}); err != nil {
					return sendFailure(err)
				}
				seriesStarted = true
			}
			rows = append(rows, httpRowValues(row))
			if len(rows) >= h.opts.StreamChunkRows {
				if err := flush(); err != nil {
					return sendFailure(err)
				}
			}
		}
		if err := flush(); err != nil {
			return sendFailure(err)
		}
	}
	if err := r.Context().Err(); err != nil {
		return fail(err)
	}
	_ = send(struct {
		Type string `json:"type"`
	}{"end"})
	return nil
}

// Compile-time assertions guard accidental bypasses of the response limit.
var _ io.Writer = (*httpJSONBuffer)(nil)
var _ io.StringWriter = (*httpJSONBuffer)(nil)
