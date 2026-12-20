package engine

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dgraph-io/badger/v4"
)

func TestValueLogOptionsValidation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    Options
		invalid string
	}{
		{"defaults", Options{}, ""},
		{"minimum file", Options{ValueLogFileBytes: 1 << 20}, ""},
		{"maximum file", Options{ValueLogFileBytes: 2<<30 - 1}, ""},
		{"negative file", Options{ValueLogFileBytes: -1}, "ValueLogFileBytes"},
		{"small file", Options{ValueLogFileBytes: 1<<20 - 1}, "ValueLogFileBytes"},
		{"large file", Options{ValueLogFileBytes: 2 << 30}, "ValueLogFileBytes"},
		{"minimum threshold", Options{ValueThresholdBytes: 1}, ""},
		{"maximum threshold", Options{ValueThresholdBytes: 1 << 20}, ""},
		{"negative threshold", Options{ValueThresholdBytes: -1}, "ValueThresholdBytes"},
		{"large threshold", Options{ValueThresholdBytes: 1<<20 + 1}, "ValueThresholdBytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.opts.Validate()
			if tc.invalid == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.invalid) {
				t.Fatalf("expected %s validation error, got %v", tc.invalid, err)
			}
		})
	}
}

func assertActiveValueLogSize(t *testing.T, path string, want int64) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(path, "*.vlog"))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no value log file")
	}
	info, err := os.Stat(files[len(files)-1])
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != want {
		t.Fatalf("active value log size=%d, want %d", info.Size(), want)
	}
}

func TestValueLogOptionsOpenAndReopen(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		opts                 Options
		fileBytes, threshold int64
	}{
		{"defaults", Options{}, 64 << 20, 1 << 20},
		{"custom", Options{ValueLogFileBytes: 1 << 20, ValueThresholdBytes: 64, MemTableBytes: 2 << 20}, 1 << 20, 64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			s, err := OpenOrCreate(path, tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close(context.Background())
			if got := s.engine.raw.Opts(); got.ValueLogFileSize != tc.fileBytes || got.ValueThreshold != tc.threshold {
				t.Fatalf("file size=%d threshold=%d, want %d/%d", got.ValueLogFileSize, got.ValueThreshold, tc.fileBytes, tc.threshold)
			}
			assertActiveValueLogSize(t, s.root, 2*tc.fileBytes)
			key, value := []byte("storage-options/value"), bytes.Repeat([]byte("v"), 4096)
			if err = s.engine.Update(func(tx *badger.Txn) error { return tx.Set(key, value) }); err != nil {
				t.Fatal(err)
			}
			if err = s.Close(t.Context()); err != nil {
				t.Fatal(err)
			}

			// Switch both settings on the same directory. Previously stored inline
			// values and value-log pointers must remain readable after reopening.
			reopened, err := Open(path, Options{ValueLogFileBytes: 2 << 20, ValueThresholdBytes: 128})
			if err != nil {
				t.Fatal(err)
			}
			defer reopened.Close(context.Background())
			assertActiveValueLogSize(t, reopened.root, 4<<20)
			if got := reopened.engine.raw.Opts(); got.ValueLogFileSize != 2<<20 || got.ValueThreshold != 128 {
				t.Fatalf("reopen file size=%d threshold=%d", got.ValueLogFileSize, got.ValueThreshold)
			}
			if err = reopened.engine.View(func(tx *badger.Txn) error {
				item, err := tx.Get(key)
				if err != nil {
					return err
				}
				return item.Value(func(got []byte) error {
					if !bytes.Equal(got, value) {
						t.Errorf("value changed after reopening")
					}
					return nil
				})
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestValueLogOptionsMemTableCompatibility(t *testing.T) {
	path := t.TempDir()
	if s, err := OpenOrCreate(path, Options{MemTableBytes: 2 << 20}); err == nil {
		_ = s.Close(context.Background())
		t.Fatal("expected Badger to reject default threshold exceeding transaction capacity")
	}
	s, err := OpenOrCreate(path, Options{MemTableBytes: 2 << 20, ValueThresholdBytes: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
}

func TestValueLogOptionsReplicationBuild(t *testing.T) {
	opts := Options{ValueLogFileBytes: 1 << 20, ValueThresholdBytes: 64, MemTableBytes: 2 << 20}
	path := filepath.Join(t.TempDir(), "build")
	b, err := OpenReplicationBuild(path, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	assertActiveValueLogSize(t, path, 2<<20)
	if got := b.raw.Opts(); got.ValueThreshold != 64 || got.MemTableSize != 2<<20 || !got.SyncWrites {
		t.Fatalf("replication options: threshold=%d memtable=%d sync=%v", got.ValueThreshold, got.MemTableSize, got.SyncWrites)
	}
}

func TestValueLogOptionsReplicationValidation(t *testing.T) {
	for _, fileBytes := range []int64{-1, 1<<20 - 1, 2 << 30} {
		opts := Options{ValueLogFileBytes: fileBytes}
		path := filepath.Join(t.TempDir(), "invalid")
		if b, err := OpenReplicationBuild(path, opts); err == nil {
			_ = b.Close()
			t.Fatal("replication build accepted invalid options")
		}
		if s, err := restoreReplicationStream(t.Context(), bytes.NewReader(nil), path, 0, opts); err == nil || !strings.Contains(err.Error(), "ValueLogFileBytes") {
			if s != nil {
				_ = s.Close(context.Background())
			}
			t.Fatalf("expected option validation before decoding stream, got %v", err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("invalid options created target: %v", err)
		}
	}
}

func TestReplicationOptionsAreIndependent(t *testing.T) {
	syncWrites := true
	monitoring := DefaultMonitoringConfig()
	wantMonitoring := monitoring
	s, err := Create(t.TempDir(), Options{SyncWrites: &syncWrites, Monitoring: &monitoring})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(t.Context())

	syncWrites = false
	monitoring.Enabled = !wantMonitoring.Enabled
	snapshot := ReplicationOptions(s)
	if !*snapshot.SyncWrites || *snapshot.Monitoring != wantMonitoring {
		t.Fatalf("mutating input changed stored options: %v, %+v", *snapshot.SyncWrites, *snapshot.Monitoring)
	}

	*snapshot.SyncWrites = false
	snapshot.Monitoring.Enabled = !wantMonitoring.Enabled
	next := ReplicationOptions(s)
	if !*next.SyncWrites || *next.Monitoring != wantMonitoring {
		t.Fatalf("mutating snapshot changed stored options: %v, %+v", *next.SyncWrites, *next.Monitoring)
	}
}
