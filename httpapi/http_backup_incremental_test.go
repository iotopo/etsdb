package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestHTTPIncrementalBackupAndRestoreUpload(t *testing.T) {
	h := mustHTTPHandler(t, newHTTPTestStore(t))
	httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
	httpRequireStatus(t, h, "POST", "databases", `{"name":"other"}`, 201)
	httpRequireStatus(t, h, "POST", "databases/source/write", `{"table":"original","fields":{"v":1}}`, 204)
	start := func(body string) backupTaskStatus {
		t.Helper()
		w := httpRequireStatus(t, h, "POST", "databases/source/backups", body, 202)
		path := strings.TrimPrefix(w.Header().Get("Location"), PathPrefix)
		deadline := time.Now().Add(10 * time.Second)
		for {
			w := httpRequireStatus(t, h, "GET", path, "", 200)
			var status backupTaskStatus
			if err := json.Unmarshal(w.Body.Bytes(), &status); err != nil {
				t.Fatal(err)
			}
			if status.State == "succeeded" {
				return status
			}
			if status.State != "running" || time.Now().After(deadline) {
				t.Fatal(w.Body.String())
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	full := start(`{"kind":"full","chainable":true}`)
	if !full.Chainable || full.ExpiresAt == nil || time.Until(*full.ExpiresAt) < 24*time.Hour {
		t.Fatalf("unexpected full baseline status: %+v", full)
	}
	req := fmt.Sprintf(`{"kind":"incremental","base_backup_id":%q}`, full.ID)
	httpRequireStatus(t, h, "POST", "databases/other/backups", req, 404)
	httpRequireStatus(t, h, "POST", "databases/source/backups", `{"kind":"incremental"}`, 400)
	httpRequireStatus(t, h, "POST", "databases/source/write", `{"table":"added","fields":{"v":2}}`, 204)
	delta := start(req)
	if delta.Kind != "incremental" || delta.BaseID != full.ID {
		t.Fatalf("unexpected increment status: %+v", delta)
	}
	contents := func(status backupTaskStatus) string {
		t.Helper()
		data := httpRequireStatus(t, h, "GET", strings.TrimPrefix(status.Download, PathPrefix), "", 200).Body.String()
		if int64(len(data)) != status.SizeBytes {
			t.Fatalf("size mismatch: %+v", status)
		}
		return data
	}
	first, second := contents(full), contents(delta)
	data := first + second
	body := fmt.Sprintf(`{"size_bytes":%d,"part_sizes":[%d,%d]}`, len(data), len(first), len(second))
	httpRequireStatus(t, h, "POST", "databases/target/restore/uploads", `{"size_bytes":10,"part_sizes":[8,3]}`, 400)
	w := httpRequireStatus(t, h, "POST", "databases/target/restore/uploads", body, 201)
	path := strings.TrimPrefix(w.Header().Get("Location"), PathPrefix)
	patch := func(offset int, part string) {
		t.Helper()
		r := httptest.NewRequest("PATCH", PathPrefix+path, strings.NewReader(part))
		r.Header.Set("Upload-Offset", strconv.Itoa(offset))
		r.Header.Set("Content-Type", "application/octet-stream")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 204 {
			t.Fatalf("PATCH at %d: %d %s", offset, w.Code, w.Body.String())
		}
	}
	split := len(first) + 1
	patch(0, data[:split])
	head := httpRequireStatus(t, h, "HEAD", path, "", 204)
	if head.Header().Get("Upload-Offset") != strconv.Itoa(split) {
		t.Fatal(head.Header())
	}
	patch(split, data[split:])
	httpRequireStatus(t, h, "POST", path+"/complete", "", 201)
	httpRequireStatus(t, h, "GET", "databases/target/tables/original", "", 200)
	httpRequireStatus(t, h, "GET", "databases/target/tables/added", "", 200)
}
