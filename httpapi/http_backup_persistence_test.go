package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

func waitHTTPBackup(t *testing.T, h *storeHTTPHandler, body string) backupTaskStatus {
	t.Helper()
	w := httpRequireStatus(t, h, "POST", "databases/source/backups", body, 202)
	path := strings.TrimPrefix(w.Header().Get("Location"), PathPrefix)
	deadline := time.Now().Add(10 * time.Second)
	for {
		w = httpRequireStatus(t, h, "GET", path, "", 200)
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
		time.Sleep(time.Millisecond)
	}
}

// Release process-owned resources without deleting the durable records, as an
// OS process exit would. Call only after all backup workers have completed.
func releaseHTTPBackups(t *testing.T, h *storeHTTPHandler) {
	t.Helper()
	h.backups.mu.Lock()
	defer h.backups.mu.Unlock()
	for _, timer := range h.backups.orphans {
		timer.Stop()
	}
	for _, job := range h.backups.jobs {
		if job.timer != nil {
			job.timer.Stop()
		}
		if job.lease != nil {
			if err := job.lease.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
				t.Fatal(err)
			}
			job.lease = nil
		}
	}
}

func testBackupList(t *testing.T, h *storeHTTPHandler) []backupTaskStatus {
	t.Helper()
	w := httpRequireStatus(t, h, "GET", "databases/source/backups", "", 200)
	var result struct {
		Backups []backupTaskStatus `json:"backups"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || result.Backups == nil {
		t.Fatalf("invalid list: %s, %v", w.Body.String(), err)
	}
	return result.Backups
}

func TestHTTPBackupListAndRestart(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s).(*storeHTTPHandler)
	t.Cleanup(func() { _ = os.RemoveAll(h.backups.root) })
	httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
	httpRequireStatus(t, h, "POST", "databases", `{"name":"other"}`, 201)
	if len(testBackupList(t, h)) != 0 {
		t.Fatal("expected empty list")
	}
	httpRequireStatus(t, h, "POST", "databases/source/write", `{"table":"t","fields":{"v":1}}`, 204)
	full := waitHTTPBackup(t, h, `{"chainable":true}`)
	httpRequireStatus(t, h, "POST", "databases/source/write", `{"table":"t","fields":{"v":2}}`, 204)
	delta := waitHTTPBackup(t, h, `{"kind":"incremental","base_backup_id":"`+full.ID+`"}`)
	list := testBackupList(t, h)
	if len(list) != 2 || list[0].ID != delta.ID || list[1].ID != full.ID {
		t.Fatalf("unexpected order: %+v", list)
	}
	w := httpRequireStatus(t, h, "GET", "databases/other/backups", "", 200)
	if strings.TrimSpace(w.Body.String()) != `{"backups":[]}` {
		t.Fatal(w.Body.String())
	}
	path := strings.TrimPrefix(delta.Download, PathPrefix)
	before := httpRequireStatus(t, h, "GET", path, "", 200)
	releaseHTTPBackups(t, h)
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	reopened, err := etsdb.Open(h.store.RootPath(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close(context.Background())
	recovered := mustHTTPHandler(t, reopened).(*storeHTTPHandler)
	defer releaseHTTPBackups(t, recovered)
	list = testBackupList(t, recovered)
	if len(list) != 2 || list[0].ID != delta.ID || !list[0].ExpiresAt.Equal(*delta.ExpiresAt) ||
		!list[0].CreatedAt.Equal(delta.CreatedAt) || !list[0].CompletedAt.Equal(*delta.CompletedAt) {
		t.Fatalf("lost metadata after restart: %+v", list)
	}
	after := httpRequireStatus(t, recovered, "GET", path, "", 200)
	if !bytes.Equal(before.Body.Bytes(), after.Body.Bytes()) || before.Header().Get("ETag") != after.Header().Get("ETag") {
		t.Fatal("backup changed after restart")
	}
	// The recovered ancestry must support another increment.
	next := waitHTTPBackup(t, recovered, `{"kind":"incremental","base_backup_id":"`+delta.ID+`"}`)
	if next.BaseID != delta.ID {
		t.Fatal(next)
	}
	httpRequireStatus(t, recovered, "DELETE", "databases/source", "", 204)
	httpRequireStatus(t, recovered, "POST", "databases", `{"name":"source"}`, 201)
	if len(testBackupList(t, recovered)) != 0 {
		t.Fatal("old database backups leaked to recreated database")
	}
	httpRequireStatus(t, recovered, "GET", path, "", 404)
}

func TestHTTPBackupRecoveryStates(t *testing.T) {
	for _, state := range []string{"interrupted", "missing", "truncated", "expired", "cleanup", "corrupt"} {
		t.Run(state, func(t *testing.T) {
			s := newHTTPTestStore(t)
			h := mustHTTPHandler(t, s).(*storeHTTPHandler)
			t.Cleanup(func() { _ = os.RemoveAll(h.backups.root) })
			httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
			db, err := engine.LookupDatabase(t.Context(), h.store, "source")
			if err != nil {
				t.Fatal(err)
			}
			dir, cleanup, lease, err := h.backups.createDirectory("test")
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			expires := now.Add(time.Hour)
			status := backupTaskStatus{ID: "test", Database: "source", Kind: "full", State: "succeeded",
				CreatedAt: now.Add(-time.Minute), CompletedAt: &now, ExpiresAt: &expires, SizeBytes: 4}
			if state == "interrupted" {
				status.State, status.CompletedAt, status.ExpiresAt = "running", nil, nil
			}
			if state == "expired" {
				expires = now.Add(-time.Second)
			}
			if state == "cleanup" {
				expires = now.Add(300 * time.Millisecond)
			}
			job := &backupTask{status: status, instance: db.InstanceID(), retention: backupRetention,
				path: filepath.Join(dir, "database.etsdb"), cleanup: cleanup, lease: lease}
			if err := job.persist(); err != nil {
				t.Fatal(err)
			}
			if state != "missing" {
				data := []byte("data")
				if state == "truncated" {
					data = []byte("x")
				}
				if err := os.WriteFile(job.path, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if state == "corrupt" {
				if err := os.WriteFile(filepath.Join(dir, backupRecordName), []byte("{"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if err := lease.Close(); err != nil {
				t.Fatal(err)
			}
			recovered := mustHTTPHandler(t, s).(*storeHTTPHandler)
			defer releaseHTTPBackups(t, recovered)
			list := testBackupList(t, recovered)
			if state == "expired" || state == "corrupt" {
				if len(list) != 0 {
					t.Fatal(list)
				}
				if state == "expired" {
					waitBackupCleanup(t, recovered, dir, "test")
				}
				return
			}
			if len(list) != 1 {
				t.Fatal(list)
			}
			if state == "cleanup" {
				waitBackupCleanup(t, recovered, dir, "test")
				return
			}
			want := "backup_file_unavailable"
			if state == "interrupted" {
				want = "backup_interrupted"
			}
			if list[0].State != "failed" || list[0].ErrorCode != want || list[0].Download != "" || list[0].CompletedAt == nil {
				t.Fatal(list)
			}
			httpRequireStatus(t, recovered, "GET", "databases/source/backups/test/file", "", 409)
			// The repaired failure must itself survive a later restart.
			releaseHTTPBackups(t, recovered)
			again := mustHTTPHandler(t, s).(*storeHTTPHandler)
			defer releaseHTTPBackups(t, again)
			if items := testBackupList(t, again); len(items) != 1 || items[0].ErrorCode != want {
				t.Fatal(items)
			}
		})
	}
}

func waitBackupCondition(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("backup condition timed out")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitBackupCleanup(t *testing.T, h *storeHTTPHandler, dir, id string) {
	t.Helper()
	waitBackupCondition(t, func() bool {
		h.backups.mu.Lock()
		defer h.backups.mu.Unlock()
		_, taskExists := h.backups.jobs[id]
		_, pending := h.backups.orphans[dir]
		_, err := os.Stat(dir)
		return !taskExists && !pending && os.IsNotExist(err)
	})
}

func TestHTTPBackupExpiredCleanupRetriesAfterStartup(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("requires Windows file sharing semantics")
	}
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s).(*storeHTTPHandler)
	t.Cleanup(func() { _ = os.RemoveAll(h.backups.root) })
	httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
	status := waitHTTPBackup(t, h, "")
	h.backups.mu.Lock()
	job := h.backups.jobs[status.ID]
	expires := time.Now().Add(-time.Second)
	job.status.ExpiresAt = &expires
	err := job.persist()
	h.backups.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	releaseHTTPBackups(t, h)
	file, err := os.Open(job.path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	recovered := mustHTTPHandler(t, s).(*storeHTTPHandler)
	defer releaseHTTPBackups(t, recovered)
	httpRequireStatus(t, recovered, "GET", "health", "", 200)
	if len(testBackupList(t, recovered)) != 0 {
		t.Fatal("expired backup was listed")
	}
	// Wait for the immediate attempt to fail and schedule its retry. Stop the
	// retry timer so the test can retry directly without waiting a minute.
	waitBackupCondition(t, func() bool {
		recovered.backups.mu.Lock()
		defer recovered.backups.mu.Unlock()
		pending := recovered.backups.jobs[status.ID]
		return pending != nil && pending.timer.Stop()
	})
	retained := recovered.backups.jobs[status.ID]
	// Also cover an explicit failed retry while the file is still occupied.
	recovered.backups.cleanupExpired(retained)
	retained.timer.Stop()
	if _, err := os.Stat(job.path); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	recovered.backups.cleanupExpired(retained)
	waitBackupCleanup(t, recovered, filepath.Dir(job.path), status.ID)
}

func TestHTTPBackupOrphanCleanup(t *testing.T) {
	for _, state := range []string{"recent", "old", "busy", "completed", "removed"} {
		t.Run(state, func(t *testing.T) {
			s := newHTTPTestStore(t)
			h := mustHTTPHandler(t, s).(*storeHTTPHandler)
			t.Cleanup(func() { _ = os.RemoveAll(h.backups.root) })
			httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, 201)
			dir, _, lease, err := h.backups.createDirectory("orphan")
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "database.etsdb")
			if err := os.WriteFile(path, []byte("data"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := lease.Close(); err != nil {
				t.Fatal(err)
			}
			age := time.Hour - 500*time.Millisecond
			if state == "old" {
				age = time.Hour + time.Second
			}
			stamp := time.Now().Add(-age)
			if err := os.Chtimes(dir, stamp, stamp); err != nil {
				t.Fatal(err)
			}
			recovered := mustHTTPHandler(t, s).(*storeHTTPHandler)
			defer releaseHTTPBackups(t, recovered)
			if state == "completed" {
				db, err := engine.LookupDatabase(t.Context(), h.store, "source")
				if err != nil {
					t.Fatal(err)
				}
				now := time.Now().UTC()
				expires := now.Add(time.Hour)
				job := &backupTask{path: path, instance: db.InstanceID(), retention: backupRetention,
					status: backupTaskStatus{ID: "orphan", Database: "source", Kind: "full", State: "succeeded",
						CreatedAt: now, CompletedAt: &now, ExpiresAt: &expires, SizeBytes: 4}}
				if err := job.persist(); err != nil {
					t.Fatal(err)
				}
				waitBackupCondition(t, func() bool { return len(testBackupList(t, recovered)) == 1 })
				httpRequireStatus(t, recovered, "GET", "databases/source/backups/orphan/file", "", 200)
				return
			}
			if state == "removed" {
				if err := os.RemoveAll(dir); err != nil {
					t.Fatal(err)
				}
			}
			if state == "busy" {
				lease, err = stageLease(dir)
				if err != nil || lease == nil {
					t.Fatalf("acquire writer lease: %v", err)
				}
				defer lease.Close()
				// A direct attempt while the writer owns the directory must retain
				// the files and schedule another check.
				recovered.backups.mu.Lock()
				recovered.backups.orphans[dir].Stop()
				recovered.backups.mu.Unlock()
				recovered.backups.cleanOrphan(dir)
				if _, err := os.Stat(path); err != nil {
					t.Fatal(err)
				}
				lease.Close()
				recovered.backups.mu.Lock()
				recovered.backups.orphans[dir].Stop()
				recovered.backups.mu.Unlock()
				// Advance the orphan's age and execute the scheduled recheck.
				old := time.Now().Add(-2 * time.Hour)
				if err := os.Chtimes(dir, old, old); err != nil {
					t.Fatal(err)
				}
				recovered.backups.cleanOrphan(dir)
			}
			waitBackupCleanup(t, recovered, dir, "orphan")
		})
	}
}
