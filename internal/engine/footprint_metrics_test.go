package engine

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

// Validate the report's accounting with known overwrites and tombstones, so a
// deleted newest value cannot accidentally promote an older version to live.
func TestFootprintVersionAccounting(t *testing.T) {
	db, e := openBadgerDB(badgerOptions(t.TempDir(), logger.NopLogger{}).WithNumVersionsToKeep(10).WithNumCompactors(0))
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if e := db.Close(); e != nil {
			t.Error(e)
		}
	})
	if e = db.Update(func(tx *badger.Txn) error {
		for k, v := range map[string]string{"point/a": "v", "b/a/h": "hdr", "d/a": "old", "x/a": "old"} {
			if e := tx.Set([]byte(k), []byte(v)); e != nil {
				return e
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	if e = db.Update(func(tx *badger.Txn) error { return tx.Set([]byte("d/a"), []byte("new")) }); e != nil {
		t.Fatal(e)
	}
	if e = db.Update(func(tx *badger.Txn) error { return tx.Delete([]byte("x/a")) }); e != nil {
		t.Fatal(e)
	}
	out := footprintDB{Levels: map[int]int{}}
	if e = inspectFootprintDB(t.Context(), db, &out); e != nil {
		t.Fatal(e)
	}
	if out.LiveKeys != 3 || out.LiveBytes != 22 || out.RowPayload != 8 || out.Blocks != 8 || out.BlockHeaders != 8 || out.Delta != 6 || out.Markers != 0 || out.RetainedVersions != 3 || out.RetainedVersionBytes != 39 {
		t.Fatalf("bad version accounting: %+v", out)
	}
}
func TestFootprintFileAccounting(t *testing.T) {
	root := t.TempDir()
	files := map[string]int{"metadata/MANIFEST": 1, "metadata/DISCARD": 2, "partitions/0/MANIFEST": 3, "partitions/0/DISCARD": 4, "partitions/0/1.sst": 5, "partitions/0/1.vlog": 6, "partitions/0/1.mem": 7, "partitions/0/KEYREGISTRY": 8, "extra": 9}
	for name, size := range files {
		path := filepath.Join(root, name)
		if e := os.MkdirAll(filepath.Dir(path), 0755); e != nil {
			t.Fatal(e)
		}
		if e := os.WriteFile(path, make([]byte, size), 0644); e != nil {
			t.Fatal(e)
		}
	}
	got, e := inspectFootprintFiles(root)
	if e != nil {
		t.Fatal(e)
	}
	want := footprintFiles{Total: 45, SST: 5, Vlog: 6, WAL: 7, Discard: 6, Control: 12, Other: 9, Databases: 2}
	if got != want {
		t.Fatalf("got %+v want %+v", got, want)
	}
}
