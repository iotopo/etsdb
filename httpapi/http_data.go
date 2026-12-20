package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
	"github.com/iotopo/etsdb/internal/jsonvalue"
	"github.com/iotopo/etsdb/point"
)

type httpDatabaseResponse struct {
	ID                uint64                   `json:"id"`
	Name              string                   `json:"name"`
	Precision         etsdb.TimestampPrecision `json:"precision"`
	Timezone          string                   `json:"timezone"`
	Retention         string                   `json:"retention"`
	CompressionWindow string                   `json:"compression_window"`
	State             string                   `json:"state"`
	System            bool                     `json:"system"`
	ExpiredBefore     time.Time                `json:"expired_before"`
}

func httpDuration(d time.Duration) string {
	if d == 0 {
		return "0"
	}
	return d.String()
}

func httpDatabaseInfo(info etsdb.DatabaseInfo) httpDatabaseResponse {
	zone := info.Options.Timezone
	if zone == nil {
		zone = time.UTC
	}
	name := zone.String()
	if zone == time.Local {
		name = "Local"
	}
	return httpDatabaseResponse{info.ID, info.Name, info.Options.Precision, name, httpDuration(info.Options.Retention), httpDuration(info.Options.CompressionWindow), info.State, info.System, info.ExpiredBefore}
}

func httpParseDuration(text string) (time.Duration, error) {
	if text == "" || text == "0" {
		return 0, nil
	}
	if d, err := time.ParseDuration(text); err == nil {
		if d < 0 {
			return 0, invalidArgumentf("duration must not be negative")
		}
		return d, nil
	}
	d, err := etsdb.ParseInterval(text)
	return d, invalidArgument(err)
}

func (h *storeHTTPHandler) health(w http.ResponseWriter, r *http.Request) error {
	if _, err := h.store.ListDatabases(r.Context()); err != nil {
		return err
	}
	return h.json(w, http.StatusOK, struct {
		Status string `json:"status"`
	}{"ok"})
}

func (h *storeHTTPHandler) listDatabases(w http.ResponseWriter, r *http.Request) error {
	infos, err := h.store.ListDatabases(r.Context())
	if err != nil {
		return err
	}
	out := make([]httpDatabaseResponse, 0, len(infos))
	for _, info := range infos {
		if !h.allowed(r, Permission{Action: "database.read", Database: info.Name}) {
			continue
		}
		out = append(out, httpDatabaseInfo(info))
	}
	return h.json(w, http.StatusOK, struct {
		Databases []httpDatabaseResponse `json:"databases"`
	}{out})
}

func (h *storeHTTPHandler) createDatabase(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Name              string                   `json:"name"`
		Precision         etsdb.TimestampPrecision `json:"precision"`
		Timezone          string                   `json:"timezone"`
		Retention         string                   `json:"retention"`
		CompressionWindow string                   `json:"compression_window"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	retention, err := httpParseDuration(req.Retention)
	if err != nil {
		return err
	}
	window, err := httpParseDuration(req.CompressionWindow)
	if err != nil {
		return err
	}
	loc, err := etsdb.LoadTimezone(req.Timezone)
	if err != nil {
		return invalidArgument(err)
	}
	var body []byte
	if !h.allowed(r, Permission{Action: "database.create", Database: req.Name}) {
		return errHTTPForbidden
	}
	_, err = engine.CreateDatabaseWithPrepare(r.Context(), h.store, req.Name, etsdb.DatabaseOptions{Timezone: loc, Precision: req.Precision, Retention: retention, CompressionWindow: window}, func(info etsdb.DatabaseInfo) error {
		var err error
		body, err = h.encodeJSON(httpDatabaseInfo(info))
		return err
	})
	if err != nil {
		return err
	}
	w.Header().Set("Location", PathPrefix+"databases/"+httpEscapeName(req.Name))
	httpSendJSON(w, http.StatusCreated, body)
	return nil
}

func (h *storeHTTPHandler) getDatabase(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	info, err := db.Info(r.Context())
	if err != nil {
		return err
	}
	return h.json(w, http.StatusOK, httpDatabaseInfo(info))
}

func (h *storeHTTPHandler) patchDatabase(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Retention *string `json:"retention"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if req.Retention == nil || *req.Retention == "" {
		return httpBadRequest("retention is required")
	}
	retention, err := httpParseDuration(*req.Retention)
	if err != nil {
		return err
	}
	db, err := h.database(r)
	if err != nil {
		return err
	}
	if err := db.SetRetention(r.Context(), retention); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (h *storeHTTPHandler) dropDatabase(w http.ResponseWriter, r *http.Request) error {
	if err := h.store.DropDatabase(r.Context(), r.PathValue("database")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

type httpPointRequest struct {
	Table     string            `json:"table"`
	Tags      map[string]string `json:"tags,omitempty"`
	Timestamp *string           `json:"timestamp,omitempty"`
	Fields    map[string]any    `json:"fields"`
}

func (p httpPointRequest) record(db etsdb.Database, now time.Time) (etsdb.Record, error) {
	ts := now
	if p.Timestamp != nil {
		var err error
		ts, err = parseHTTPTime(db, *p.Timestamp)
		if err != nil {
			return etsdb.Record{}, err
		}
	}
	return etsdb.Record{Table: p.Table, Tags: p.Tags, Timestamp: ts, Fields: p.Fields}, nil
}

// Decode all points in the request. The core WriteBatch call decides whether
// the resulting atomic transaction fits the configured storage budget.
type httpBatchPoints []httpPointRequest

func (p *httpBatchPoints) UnmarshalJSON(body []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token == nil {
		*p = nil
		return nil
	}
	if token != json.Delim('[') {
		return invalidArgumentf("points must be a JSON array")
	}
	var points httpBatchPoints
	for decoder.More() {
		var point httpPointRequest
		if err := decoder.Decode(&point); err != nil {
			return err
		}
		points = append(points, point)
	}
	if _, err := decoder.Token(); err != nil {
		return err
	}
	*p = points
	return nil
}

func (h *storeHTTPHandler) write(w http.ResponseWriter, r *http.Request) error {
	var req httpPointRequest
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if err := h.requireTable(r, "data.write", req.Table); err != nil {
		return err
	}
	db, err := h.database(r)
	if err != nil {
		return err
	}
	p, err := req.record(db, time.Now())
	if err != nil {
		return err
	}
	if err := db.Write(r.Context(), p.Table, p.Tags, p.Timestamp, p.Fields); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (h *storeHTTPHandler) writeBatch(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Points httpBatchPoints `json:"points"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if len(req.Points) == 0 {
		if err := h.requireTable(r, "data.write", ""); err != nil {
			return err
		}
	}
	checked := make(map[string]bool)
	for _, p := range req.Points {
		if !checked[p.Table] {
			if err := h.requireTable(r, "data.write", p.Table); err != nil {
				return err
			}
			checked[p.Table] = true
		}
	}
	db, err := h.database(r)
	if err != nil {
		return err
	}
	now := time.Now()
	records := make([]etsdb.Record, len(req.Points))
	for i, p := range req.Points {
		records[i], err = p.record(db, now)
		if err != nil {
			return err
		}
	}
	if err := db.WriteBatch(r.Context(), records); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

type httpPointResponse struct {
	Table     string            `json:"table"`
	SeriesID  string            `json:"series_id"`
	Tags      map[string]string `json:"tags,omitempty"`
	Timestamp time.Time         `json:"timestamp"`
	Fields    map[string]any    `json:"fields"`
}

func httpResponsePoint(p *point.Point) httpPointResponse {
	fields := make(map[string]any, len(p.Fields))
	for name, v := range p.Fields {
		fields[name] = jsonvalue.Value(v)
	}
	return httpPointResponse{p.Table, p.SeriesID, p.Tags, jsonvalue.Time(p.Timestamp), fields}
}

func (h *storeHTTPHandler) latest(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	p, err := db.Get(r.Context(), r.PathValue("table"))
	if err != nil {
		return err
	}
	return h.json(w, http.StatusOK, httpResponsePoint(p))
}

func (h *storeHTTPHandler) dropTable(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	if err := db.DropTable(r.Context(), r.PathValue("table")); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (h *storeHTTPHandler) schema(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	fields, err := db.Schema(r.Context(), r.PathValue("table"))
	if err != nil {
		return err
	}
	type fieldResponse struct {
		ID   uint32 `json:"id"`
		Name string `json:"name"`
		Type string `json:"type"`
	}
	kinds := map[point.ValueKind]string{point.KindInt: "int", point.KindFloat: "float", point.KindBool: "bool", point.KindString: "string", point.KindTime: "time", point.KindNull: "null"}
	out := make([]fieldResponse, 0, len(fields))
	for _, f := range fields {
		out = append(out, fieldResponse{f.ID, f.Name, kinds[f.Kind]})
	}
	return h.json(w, http.StatusOK, struct {
		Fields []fieldResponse `json:"fields"`
	}{out})
}

func (h *storeHTTPHandler) deleteSamples(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Table    string            `json:"table"`
		Tags     map[string]string `json:"tags,omitempty"`
		SeriesID string            `json:"series_id,omitempty"`
		Since    *string           `json:"since,omitempty"`
		Until    *string           `json:"until,omitempty"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if err := h.requireTable(r, "data.delete", req.Table); err != nil {
		return err
	}
	db, err := h.database(r)
	if err != nil {
		return err
	}
	since, until, err := httpTimeBounds(db, req.Since, req.Until)
	if err != nil {
		return err
	}
	if err := db.Delete(r.Context(), etsdb.DeleteOptions{Table: req.Table, Tags: req.Tags, SeriesID: req.SeriesID, Since: since, Until: until}); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func httpEscapeName(name string) string {
	if name == "." {
		return "%2E"
	}
	if name == ".." {
		return "%2E%2E"
	}
	return url.PathEscape(name)
}
