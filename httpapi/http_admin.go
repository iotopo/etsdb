package httpapi

import (
	"net/http"
	"time"

	"github.com/iotopo/etsdb"
)

type maintenancePass struct {
	Running      bool      `json:"running"`
	Runs         uint64    `json:"runs"`
	Errors       uint64    `json:"errors"`
	LastStarted  time.Time `json:"last_started"`
	LastFinished time.Time `json:"last_finished"`
}

func maintenanceSummary(s etsdb.MaintenanceStats) map[string]maintenancePass {
	return map[string]maintenancePass{
		"compaction":       {s.Compaction.Running, s.Compaction.Runs, s.Compaction.Errors, s.Compaction.LastStarted, s.Compaction.LastFinished},
		"retention":        {s.Retention.Running, s.Retention.Runs, s.Retention.Errors, s.Retention.LastStarted, s.Retention.LastFinished},
		"value_log_gc":     {s.ValueLogGC.Running, s.ValueLogGC.Runs, s.ValueLogGC.Errors, s.ValueLogGC.LastStarted, s.ValueLogGC.LastFinished},
		"table_cleanup":    {s.TableCleanup.Running, s.TableCleanup.Runs, s.TableCleanup.Errors, s.TableCleanup.LastStarted, s.TableCleanup.LastFinished},
		"database_cleanup": {s.DatabaseCleanup.Running, s.DatabaseCleanup.Runs, s.DatabaseCleanup.Errors, s.DatabaseCleanup.LastStarted, s.DatabaseCleanup.LastFinished},
	}
}

type operationSummary struct {
	Requests         uint64 `json:"requests_total"`
	Errors           uint64 `json:"errors_total"`
	Active           int64  `json:"active"`
	CommittedRecords uint64 `json:"committed_records_total"`
	ReturnedRows     uint64 `json:"returned_rows_total"`
}

func operationSummaries(stats map[string]etsdb.OperationStats) map[string]operationSummary {
	out := make(map[string]operationSummary, len(stats))
	for name, s := range stats {
		out[name] = operationSummary{s.RequestsTotal, s.ErrorsTotal, s.Active, s.CommittedRecordsTotal, s.ReturnedRowsTotal}
	}
	return out
}

func (h *storeHTTPHandler) storeStats(w http.ResponseWriter, r *http.Request) error {
	storage, err := h.store.StorageStats(r.Context())
	if err != nil {
		return err
	}
	s := h.store.Stats()
	return h.json(w, http.StatusOK, struct {
		RunID             string                      `json:"run_id"`
		SnapshotAt        time.Time                   `json:"snapshot_at"`
		Uptime            string                      `json:"uptime"`
		Databases         int                         `json:"databases"`
		DeletingDatabases int                         `json:"deleting_databases"`
		LSMBytes          int64                       `json:"lsm_bytes"`
		ValueLogBytes     int64                       `json:"value_log_bytes"`
		Operations        map[string]operationSummary `json:"operations"`
		Maintenance       map[string]maintenancePass  `json:"maintenance"`
	}{s.RunID, s.SnapshotAt, httpDuration(s.Uptime), s.Databases, s.DeletingDatabases, storage.LSMBytes, storage.ValueLogBytes, operationSummaries(s.Operations), maintenanceSummary(s.Maintenance)})
}

func (h *storeHTTPHandler) databaseStats(w http.ResponseWriter, r *http.Request) error {
	db, err := h.database(r)
	if err != nil {
		return err
	}
	s := db.Stats()
	return h.json(w, http.StatusOK, struct {
		ID          uint64                      `json:"id"`
		Name        string                      `json:"name"`
		State       string                      `json:"state"`
		RunID       string                      `json:"run_id"`
		SnapshotAt  time.Time                   `json:"snapshot_at"`
		Storage     etsdb.DatabaseStorageStats  `json:"storage"`
		Operations  map[string]operationSummary `json:"operations"`
		Maintenance map[string]maintenancePass  `json:"maintenance"`
	}{s.ID, s.Name, s.State, s.RunID, s.SnapshotAt, s.Storage, operationSummaries(s.Operations), maintenanceSummary(s.Maintenance)})
}

type monitoringResponse struct {
	Enabled   bool   `json:"enabled"`
	Interval  string `json:"interval"`
	Retention string `json:"retention"`
}

func (h *storeHTTPHandler) getMonitoring(w http.ResponseWriter, r *http.Request) error {
	cfg := h.store.MonitoringConfig()
	return h.json(w, http.StatusOK, monitoringResponse{cfg.Enabled, httpDuration(cfg.Interval), httpDuration(cfg.Retention)})
}

func (h *storeHTTPHandler) putMonitoring(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Enabled   *bool  `json:"enabled"`
		Interval  string `json:"interval"`
		Retention string `json:"retention"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if req.Enabled == nil {
		return httpBadRequest("enabled is required")
	}
	interval, err := httpParseDuration(req.Interval)
	if err != nil {
		return err
	}
	retention, err := httpParseDuration(req.Retention)
	if err != nil {
		return err
	}
	cfg := etsdb.MonitoringConfig{Enabled: *req.Enabled, Interval: interval, Retention: retention}
	if err := cfg.Validate(); err != nil {
		return invalidArgument(err)
	}
	if err := h.store.SetMonitoringConfig(r.Context(), cfg); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}

func (h *storeHTTPHandler) truncate(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		AllTables bool     `json:"all_tables"`
		Tables    []string `json:"tables"`
		Since     *string  `json:"since"`
		Until     *string  `json:"until"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if req.AllTables == (len(req.Tables) != 0) {
		return httpBadRequest("specify all_tables=true or a nonempty tables array")
	}
	tables := req.Tables
	if req.AllTables {
		tables = []string{""}
	}
	for _, table := range tables {
		if table == "" && !req.AllTables {
			return httpBadRequest("table name is required")
		}
		if err := h.requireTable(r, "maintenance.truncate", table); err != nil {
			return err
		}
	}
	db, err := h.database(r)
	if err != nil {
		return err
	}
	since, until, err := httpTimeBounds(db, req.Since, req.Until)
	if err != nil {
		return err
	}
	if since != nil && until != nil && !since.Before(*until) {
		return httpBadRequest("since must precede until")
	}
	if err := db.Truncate(r.Context(), etsdb.TruncateOptions{Tables: req.Tables, Since: since, Until: until}); err != nil {
		return err
	}
	w.WriteHeader(http.StatusNoContent)
	return nil
}
