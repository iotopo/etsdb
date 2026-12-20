package etsdb_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/point"
)

func newPackageAPIStore(t *testing.T) etsdb.Store {
	t.Helper()
	monitoring := etsdb.DefaultMonitoringConfig()
	monitoring.Enabled = false
	s, err := etsdb.Create(t.TempDir(), etsdb.Options{Monitoring: &monitoring})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return s
}

func TestPackageAPIBackupRestore(t *testing.T) {
	ctx := t.Context()
	s := newPackageAPIStore(t)
	db, err := s.CreateDatabase(ctx, "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	tags := map[string]string{"host": "alpha"}
	if err := db.Write(ctx, "cpu", tags, at, map[string]any{"load": 42}); err != nil {
		t.Fatal(err)
	}
	assertSample := func(t *testing.T, store etsdb.Store, database string) {
		t.Helper()
		db, err := store.Database(t.Context(), database)
		if err != nil {
			t.Fatal(err)
		}
		sample, err := db.GetAt(t.Context(), "cpu", at, tags)
		if err != nil {
			t.Fatal(err)
		}
		if sample == nil || !sample.Timestamp.Equal(at) || sample.Tags["host"] != "alpha" || sample.Fields["load"] != point.NewInt(42) {
			t.Fatalf("unexpected restored sample: %+v", sample)
		}
	}
	t.Run("whole store", func(t *testing.T) {
		parent := t.TempDir()
		backupDir := filepath.Join(parent, "backup")
		target := filepath.Join(parent, "restored")
		backup, err := s.BackupStore(t.Context(), backupDir)
		if err != nil {
			t.Fatal(err)
		}
		inspected, err := etsdb.InspectBackup(t.Context(), backupDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(inspected.Databases) == 0 || len(inspected.Databases) != len(backup.Databases) {
			t.Fatalf("unexpected backup databases: %+v", inspected.Databases)
		}
		if err := etsdb.VerifyBackup(t.Context(), backupDir); err != nil {
			t.Fatal(err)
		}
		if _, err := etsdb.Restore(t.Context(), backupDir, target); err != nil {
			t.Fatal(err)
		}
		opened, err := etsdb.Open(target, etsdb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := opened.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		assertSample(t, opened, "app")
	})
	t.Run("offline database", func(t *testing.T) {
		if err := s.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		backupDir := filepath.Join(t.TempDir(), "backup")
		if _, err := etsdb.BackupOffline(t.Context(), s.RootPath(), backupDir, "app", etsdb.BackupOptions{}); err != nil {
			t.Fatal(err)
		}
		target := newPackageAPIStore(t)
		if _, err := target.Restore(t.Context(), backupDir, "imported", etsdb.RestoreOptions{}); err != nil {
			t.Fatal(err)
		}
		assertSample(t, target, "imported")
	})
}

func TestPackageAPICreationAndMetadataLifecycle(t *testing.T) {
	s := newPackageAPIStore(t)
	if missing, err := s.Database(t.Context(), "app"); missing != nil || !errors.Is(err, etsdb.ErrNotExist) {
		t.Fatalf("missing database: %v, %v", missing, err)
	}
	db, err := s.CreateDatabase(t.Context(), "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if existing, err := s.Database(t.Context(), "app"); err != nil || existing != db {
		t.Fatalf("Database did not return the original handle: %p, %v", existing, err)
	}
	if existing, err := s.CreateDatabaseIfNotExist(t.Context(), "app", etsdb.DatabaseOptions{}); err != nil || existing != db {
		t.Fatalf("CreateDatabaseIfNotExist did not return the original handle: %p, %v", existing, err)
	}
	if duplicate, err := s.CreateDatabase(t.Context(), "app", etsdb.DatabaseOptions{}); duplicate != nil || !errors.Is(err, etsdb.ErrAlreadyExists) {
		t.Fatalf("duplicate database: %v, %v", duplicate, err)
	}
	snapshot, err := db.Info(t.Context())
	if err != nil || snapshot.Name != "app" || snapshot.Options.Precision != etsdb.PrecisionMillisecond || snapshot.Options.Timezone != time.UTC {
		t.Fatalf("unexpected database metadata: %+v, error=%v", snapshot, err)
	}
	if err := db.SetRetention(t.Context(), time.Hour); err != nil {
		t.Fatal(err)
	}
	current, err := db.Info(t.Context())
	if err != nil || snapshot.Options.Retention != 0 || current.Options.Retention != time.Hour {
		t.Fatal(snapshot, current, err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := db.Info(canceled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := db.SetRetention(canceled, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("Database.SetRetention with canceled context: %v", err)
	}
	if got := db.Retention(); got != time.Hour {
		t.Fatalf("retention after canceled updates = %s, want %s", got, time.Hour)
	}
	if err := s.DropDatabase(t.Context(), "app"); err != nil {
		t.Fatal(err)
	}
	replacement, err := s.CreateDatabase(t.Context(), "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if replacement == db || replacement.InstanceID() == db.InstanceID() {
		t.Fatal("database identity reused")
	}
	if _, err := db.Info(t.Context()); !errors.Is(err, etsdb.ErrDatabaseDropped) {
		t.Fatal(err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := replacement.Info(t.Context()); !errors.Is(err, etsdb.ErrClosed) {
		t.Fatal(err)
	}
}
