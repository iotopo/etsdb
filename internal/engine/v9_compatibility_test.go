package engine

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

// This backup was produced by the actual pre-Truncate revision, not by changing
// a version byte on current data. Exercise both an existing v9 directory and the
// public backup restore path without any migration or format-header rewrite.
func TestV9DataAndBackupBackwardCompatibility(t *testing.T) {
	ctx := t.Context()
	fixture := filepath.Join("..", "..", "testdata", "v9", "backup")
	info, err := InspectBackup(ctx, fixture)
	if err != nil || info.StorageVersion != 9 || info.FormatVersion != 4 {
		t.Fatal("invalid frozen v9 fixture", info, err)
	}
	if err := VerifyBackup(ctx, fixture); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []string{"open_existing_directory", "restore_old_backup"} {
		t.Run(mode, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "store")
			if mode == "restore_old_backup" {
				if _, err := Restore(ctx, fixture, root); err != nil {
					t.Fatal(err)
				}
			} else {
				// Load old native KVs directly with Badger. No current ETSDB
				// bootstrap or restore code has touched the directory before Open.
				f, err := os.Open(filepath.Join(fixture, "data.bin"))
				if err != nil {
					t.Fatal(err)
				}
				defer f.Close()
				raw, err := badger.OpenManaged(badgerOptions(root, nil))
				if err != nil {
					t.Fatal(err)
				}
				loadErr := raw.Load(f, 1)
				closeErr := raw.Close()
				if err := errors.Join(loadErr, closeErr); err != nil {
					t.Fatal(err)
				}
			}
			s, err := Open(root, Options{})
			if err != nil {
				t.Fatal("cannot open old v9 data", err)
			}
			defer s.Close(context.Background())
			d, err := LookupDatabase(ctx, s, "compat")
			if err != nil {
				t.Fatal(err)
			}
			if d.Location() != time.UTC || d.record.Options.Timezone != time.UTC {
				t.Fatal("old v9 databases must default to UTC", d.Location())
			}
			at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			tags := map[string]string{"device": "a"}
			rows, err := d.queryPoints(&Query{Table: "metrics", Tags: tags})
			if err != nil || len(rows) != 6 {
				t.Fatal("old compacted blocks and deltas unreadable", rows, err)
			}
			for i, want := range []int64{0, 99, 3, 4, 5, 6} {
				if rows[i].Fields["v"].I != want {
					t.Fatal("old value or point deletion changed", rows)
				}
			}
			if rows[0].Fields["label"].S != "old" || !rows[0].Fields["enabled"].B || rows[4].Fields["ratio"].F != 2.5 || len(rows[1].Fields) != 1 {
				t.Fatal("old field encoding or complete-row replacement changed", rows)
			}
			if n, err := d.Count(ctx, &Query{Table: "metrics"}); err != nil || n != 7 {
				t.Fatal("old multi-series count", n, err)
			}
			if n, err := d.Count(ctx, &Query{Table: "empty"}); err != nil || n != 0 {
				t.Fatal("old deleted sample resurrected", n, err)
			}
			if schema, err := d.Schema(ctx, "empty"); err != nil || len(schema) != 1 || schema[0].Name != "v" || schema[0].Kind != point.KindInt {
				t.Fatal("old empty table schema lost", schema, err)
			}
			if d.state.resolveTable("empty") == "" || d.state.resolveTable("dropped") != "" || len(d.state.tables.dropped) != 1 {
				t.Fatal("old table catalog or drop tombstone changed")
			}
			id, sid := d.state.resolveTable("metrics"), rows[0].SeriesID
			if err := d.Truncate(ctx, TruncateOptions{Since: new(at.Add(3 * time.Second)), Until: new(at.Add(5 * time.Second))}); err != nil {
				t.Fatal("range truncate on old store", err)
			}
			if n, err := d.Count(ctx, &Query{Table: "metrics"}); err != nil || n != 5 {
				t.Fatal("range truncate on old data", n, err)
			}
			if err := d.Write(ctx, "metrics", tags, at.Add(4*time.Second), map[string]any{"v": int64(44), "label": "new"}); err != nil {
				t.Fatal("cannot append to old v9 store", err)
			}
			if err := d.Compact(ctx); err != nil {
				t.Fatal("cannot compact old and new data together", err)
			}
			if p, err := d.GetAt(t.Context(), "metrics", at.Add(4*time.Second), tags); err != nil || p.Fields["v"].I != 44 || p.Fields["label"].S != "new" || len(p.Fields) != 2 || p.SeriesID != sid || d.state.resolveTable("metrics") != id {
				t.Fatal("rewritten old sample lost value/identity", p, err)
			}
			if err := s.engine.View(func(tx *badger.Txn) error {
				item, err := tx.Get([]byte{1})
				if err != nil {
					return err
				}
				return item.Value(func(b []byte) error {
					if len(b) != 1 || b[0] != 9 {
						t.Fatal("opening/writing upgraded the format header", b)
					}
					return nil
				})
			}); err != nil {
				t.Fatal(err)
			}
			backup := filepath.Join(t.TempDir(), "roundtrip")
			if got, err := s.BackupStore(ctx, backup); err != nil || got.StorageVersion != 9 || got.FormatVersion != 4 {
				t.Fatal("new backup changed format", got, err)
			}
			if err := s.Close(ctx); err != nil {
				t.Fatal(err)
			}
			target := filepath.Join(t.TempDir(), "restored")
			if _, err := Restore(ctx, backup, target); err != nil {
				t.Fatal(err)
			}
			r, err := Open(target, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close(context.Background())
			rd, err := r.Database(ctx, "compat")
			if err != nil {
				t.Fatal(err)
			}
			if n, err := rd.Count(ctx, &Query{Table: "metrics"}); err != nil || n != 6 {
				t.Fatal("old/new data or range mark lost on backup roundtrip", n, err)
			}
		})
	}
}

func TestLegacyV9RangeTombstone(t *testing.T) {
	d := newSingleTestDatabase(t)
	ctx, at := t.Context(), time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tags := map[string]string{"device": "a"}
	for _, device := range []string{"a", "b"} {
		for n := 0; n < 6; n++ {
			if err := d.Write(ctx, "t", map[string]string{"device": device}, at.Add(time.Duration(n)*time.Second), map[string]any{"v": n}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := d.Compact(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Delete(ctx, DeleteOptions{Table: "t", Tags: map[string]string{"device": "b"}, Since: new(at.Add(5 * time.Second))}); err != nil {
		t.Fatal(err)
	}
	meta := identifyID("t", d.state.resolveTable("t"), tags)
	// Reproduce the earlier v9 columnMark layout verbatim. A high but valid
	// revision also makes the legacy scan cross and skip modern point keys.
	const rev = uint64(math.MaxInt64 - 100)
	if err := d.db().Update(func(tx *namespaceTxn) error {
		mark := deleteMark{TableID: meta.TableID, SeriesID: meta.Key, Tags: tags, From: d.clock.encode(at.Add(time.Second)), To: d.clock.encode(at.Add(2 * time.Second)), Revision: rev}
		if err := putObject(tx, fmt.Sprintf("x/%016x", rev), mark); err != nil {
			return err
		}
		for _, key := range []string{"_revision", "_delete_revision"} {
			if err := tx.Set([]byte(key), binary.BigEndian.AppendUint64(nil, rev)); err != nil {
				return err
			}
		}
		return tx.Set([]byte("_delete_dirty"), []byte{1})
	}); err != nil {
		t.Fatal(err)
	}
	if n, err := d.Count(ctx, &Query{Table: "t"}); err != nil || n != 9 {
		t.Fatal("legacy range or modern point tombstone ignored", n, err)
	}
	if err := d.Write(ctx, "t", tags, at.Add(2*time.Second), map[string]any{"v": 22}); err != nil {
		t.Fatal(err)
	}
	for pass := 0; pass < 2; pass++ {
		if n, err := d.Count(ctx, &Query{Table: "t"}); err != nil || n != 10 {
			t.Fatal("legacy deletion lost after rewrite/compaction", n, err)
		}
		if err := d.Compact(ctx); err != nil {
			t.Fatal(err)
		}
	}
	sample := RecoverySample{Database: d.Name(), DatabaseInstance: d.InstanceID(), Table: "t", TableInstance: meta.TableID, Tags: tags, Timestamp: at.Add(time.Second), Fields: map[string]point.Value{"v": point.NewInt(1)}}
	if got, err := d.recoverMissing(ctx, d.InstanceID(), "", "", []RecoverySample{sample}); err != nil || len(got) != 1 || got[0].Reason != "new_primary_tombstone" {
		t.Fatal("legacy recovery barrier ignored", got, err)
	}
}
