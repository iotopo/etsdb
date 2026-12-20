package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/point"
)

func mustTimezone(t *testing.T, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	if err != nil {
		t.Fatal(err)
	}
	return loc
}

func TestDatabaseTimezoneDefaultsValidationAndReopen(t *testing.T) {
	root := t.TempDir()
	s, err := openStore(root, Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(context.Background()) }()
	utc, err := s.CreateDatabase(t.Context(), "utc", DatabaseOptions{})
	if err != nil || utc.Location() != time.UTC {
		t.Fatal(utc, err)
	}
	local, err := s.CreateDatabase(t.Context(), "local", DatabaseOptions{Timezone: time.Local})
	if err != nil || local.Location() != time.Local {
		t.Fatal(local, err)
	}
	d, err := s.CreateDatabase(t.Context(), "shanghai", DatabaseOptions{Timezone: mustTimezone(t, "Asia/Shanghai")})
	if err != nil {
		t.Fatal(err)
	}
	if existing, err := s.CreateDatabaseIfNotExist(t.Context(), "shanghai", DatabaseOptions{Timezone: time.Local}); err != nil || existing != d {
		t.Fatal(existing, err)
	}
	at := time.Date(2026, 12, 15, 8, 0, 0, 0, d.Location())
	if err := d.Write(t.Context(), "t", nil, at, map[string]any{"at": at}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	s, err = openStore(root, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	d, err = s.Database(t.Context(), "shanghai")
	if err != nil || d.Location().String() != "Asia/Shanghai" {
		t.Fatal(d, err)
	}
	local, err = s.Database(t.Context(), "local")
	if err != nil || local.Location() != time.Local {
		t.Fatal("Local policy was not preserved on reopen", local, err)
	}
	p, err := d.Get(t.Context(), "t")
	if err != nil || p.Timestamp.Format(time.RFC3339) != "2026-12-15T08:00:00+08:00" || p.Fields["at"].T.Location() != d.Location() {
		t.Fatal(p, err)
	}
	infos, err := s.ListDatabases(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, info := range infos {
		if info.Options.Timezone == nil {
			t.Fatal("timezone missing from catalog", info)
		}
	}
}

func TestDatabaseTimezoneQueryPaths(t *testing.T) {
	for _, zone := range []string{"UTC", "Asia/Shanghai", "America/New_York"} {
		t.Run(zone, func(t *testing.T) {
			d, err := createTestDatabase(t.TempDir(), DatabaseOptions{Timezone: mustTimezone(t, zone)}, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close(context.Background())
			at := time.Date(2026, 6, 1, 12, 0, 0, 123456789, time.UTC)
			base := at.Truncate(time.Millisecond)
			for i := range 2 {
				if err := d.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second).In(time.FixedZone("input", 3*3600)), map[string]any{"n": i, "clock": at}); err != nil {
					t.Fatal(err)
				}
			}
			queries := []Query{
				{Table: "t"},
				{Table: "t", Reverse: true, Fields: []QueryField{{Name: "clock"}, {Name: "n"}}},
				{Table: "t", Fields: []QueryField{{Name: "n", Transform: &TransformOptions{Function: TransformDiff}}}},
				{Table: "t", Since: new(base), Until: new(base.Add(3 * time.Second)), Interval: time.Second, Fill: FillPrevious, Fields: []QueryField{{Name: "n", Aggregate: AggregateFirst}, {Name: "clock", Aggregate: AggregateFirst}}},
			}
			for _, state := range []string{"delta", "compacted", "overlay"} {
				if state == "compacted" {
					if err := d.Compact(t.Context()); err != nil {
						t.Fatal(err)
					}
				}
				if state == "overlay" {
					if err := d.Write(t.Context(), "t", nil, base, map[string]any{"n": 99}); err != nil {
						t.Fatal(err)
					}
				}
				for qi, q := range queries {
					stream, err := d.Query(t.Context(), &q)
					if err != nil {
						t.Fatal(state, qi, err)
					}
					result, err := stream.Collect()
					if err != nil || len(result.Series) != 1 {
						t.Fatal(state, qi, result, err)
					}
					wantRows := 2
					if qi == 2 {
						wantRows = 1
					} else if qi == 3 {
						wantRows = 3
					}
					rows := result.Series[0].Values
					if len(rows) != wantRows {
						t.Fatalf("%s query %d: got %d rows, want %d", state, qi, len(rows), wantRows)
					}
					for _, row := range rows {
						for i, cell := range row {
							if cell.Kind != point.KindTime {
								continue
							}
							if cell.T.Location() != d.Location() {
								t.Fatalf("%s query %d column %d: location %s", state, qi, i, cell.T.Location())
							}
							if i > 0 && !cell.T.Equal(at) {
								t.Fatalf("time field changed instant: %s", cell.T)
							}
						}
						if row[0].T.Before(base) || !row[0].T.Before(base.Add(3*time.Second)) {
							t.Fatal("sample instant changed", row[0].T)
						}
					}
				}
				p, err := d.GetAt(t.Context(), "t", base)
				if err != nil || !p.Timestamp.Equal(base) || p.Timestamp.Location() != d.Location() || !p.Fields["clock"].T.Equal(at) || p.Fields["clock"].T.Location() != d.Location() {
					t.Fatal(state, p, err)
				}
				// Output conversion must not mutate cached time values.
				for p, err := range d.pointIter(t.Context(), &Query{Table: "t"}) {
					if err != nil || p.Timestamp.Location() != time.UTC || p.Fields["clock"].T.Location() != time.UTC {
						t.Fatal("storage/cache location changed", p, err)
					}
				}
			}
		})
	}
}

func TestDatabaseTimezoneParseTimeAndDST(t *testing.T) {
	d, err := createTestDatabase(t.TempDir(), DatabaseOptions{Timezone: mustTimezone(t, "America/New_York")}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	for _, tc := range []struct{ layout, value, want string }{
		{"2006-01-02 15:04:05", "2026-01-15 08:00:00", "2026-01-15T13:00:00Z"},
		{"2006-01-02 15:04:05", "2026-07-15 08:00:00", "2026-07-15T12:00:00Z"},
		{time.RFC3339Nano, "2026-07-15T08:00:00+08:00", "2026-07-15T00:00:00Z"},
	} {
		at, err := d.ParseTime(tc.layout, tc.value)
		if err != nil || at.UTC().Format(time.RFC3339) != tc.want {
			t.Fatal(tc, at, err)
		}
	}
	for _, tc := range []struct{ utc, want string }{
		{"2026-03-08T06:30:00Z", "2026-03-08T01:30:00-05:00"},
		{"2026-03-08T07:30:00Z", "2026-03-08T03:30:00-04:00"},
		{"2026-11-01T05:30:00Z", "2026-11-01T01:30:00-04:00"},
		{"2026-11-01T06:30:00Z", "2026-11-01T01:30:00-05:00"},
	} {
		at, _ := time.Parse(time.RFC3339, tc.utc)
		if err := d.Write(t.Context(), "dst", nil, at, nil); err != nil {
			t.Fatal(err)
		}
		p, err := d.GetAt(t.Context(), "dst", at)
		if err != nil || p.Timestamp.Format(time.RFC3339) != tc.want {
			t.Fatal(tc, p, err)
		}
	}
}

func TestDatabaseTimezoneBackupAndReplication(t *testing.T) {
	s := lifecycleStore(t)
	d, err := s.CreateDatabase(t.Context(), "shanghai", DatabaseOptions{Timezone: mustTimezone(t, "Asia/Shanghai")})
	if err != nil {
		t.Fatal(err)
	}
	at, _ := d.ParseTime("2006-01-02 15:04:05", "2026-12-15 08:00:00")
	if err := d.Write(t.Context(), "t", nil, at, nil); err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(t.TempDir(), "backup")
	info, err := s.BackupStore(t.Context(), backup)
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "restored")
	if _, err := Restore(t.Context(), backup, root); err != nil {
		t.Fatal(err)
	}
	replica, err := openStoreContextMonitoring(t.Context(), root, Options{}, modeOpen, false, false)
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close(context.Background())
	check := func() {
		t.Helper()
		copyDB, err := replica.Database(t.Context(), "shanghai")
		if err != nil || copyDB.Location().String() != d.Location().String() {
			t.Fatal(copyDB, err)
		}
		p, err := copyDB.Get(t.Context(), "t")
		if err != nil || p.Timestamp.Location() != copyDB.Location() {
			t.Fatal(p, err)
		}
	}
	check()
	if err := d.Write(t.Context(), "t", nil, at.Add(time.Second), nil); err != nil {
		t.Fatal(err)
	}
	var stream bytes.Buffer
	export, err := s.exportReplicationStream(t.Context(), info.ReadVersion, &stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := replica.applyReplicationStream(t.Context(), bytes.NewReader(stream.Bytes()), export.To); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestDatabaseTimezoneInvalidMetadataFailsOpen(t *testing.T) {
	root := t.TempDir()
	s, err := openStore(root, Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	d, err := CreateDatabaseWithPrepare(t.Context(), s, "bad", DatabaseOptions{Timezone: mustTimezone(t, "Asia/Shanghai")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := d.record
	body, _ := json.Marshal(r)
	body = bytes.Replace(body, []byte(`"Name":"Asia/Shanghai"`), []byte(`"Name":"invalid/timezone"`), 1)
	if err := s.engine.update(t.Context(), func(tx *badger.Txn) error { return tx.Set(databaseMetaKey(d.ID()), body) }); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	if reopened, err := openStore(root, Options{}, modeOpen, false); !errors.Is(err, ErrInvalidDatabase) {
		if reopened != nil {
			_ = reopened.Close(context.Background())
		}
		t.Fatal("invalid persisted timezone was accepted", err)
	}
}

func TestDatabaseTimezoneRejectsNonexistentWallTimes(t *testing.T) {
	for _, tc := range []struct{ name, zone, layout, value string }{
		{"hour_gap", "America/New_York", "2006-01-02 15:04:05", "2026-03-08 02:30:00"},
		{"fractional_gap", "America/New_York", "2006-01-02T15:04:05", "2026-03-08T02:30:00.123456789"},
		{"half_hour_gap", "Australia/Lord_Howe", "2006-01-02 15:04:05", "2026-10-04 02:15:00"},
		{"midnight_gap", "America/Sao_Paulo", "2006-01-02", "2018-11-04"},
		{"skipped_day", "Pacific/Apia", "2006-01-02", "2011-12-30"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := createTestDatabase(t.TempDir(), DatabaseOptions{Timezone: mustTimezone(t, tc.zone)}, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close(context.Background())
			if at, err := d.ParseTime(tc.layout, tc.value); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("nonexistent wall time %q accepted as %s: %v", tc.value, at, err)
			}
		})
	}
	d, err := createTestDatabase(t.TempDir(), DatabaseOptions{Timezone: mustTimezone(t, "America/New_York")}, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close(context.Background())
	for _, tc := range []struct{ layout, value, want string }{
		{"2006-01-02 15:04:05", "2026-03-08 01:30:00", "2026-03-08T06:30:00Z"},
		{"2006-01-02 15:04:05", "2026-03-08 03:30:00", "2026-03-08T07:30:00Z"},
		{"2006-1-2 15:4:5", "2026-3-8 3:30:0", "2026-03-08T07:30:00Z"},
		{"2006-01-02 15:04:05", "2026-03-08 03:30:00.123456789", "2026-03-08T07:30:00.123456789Z"},
		{time.RFC3339Nano, "2026-03-08T02:30:00Z", "2026-03-08T02:30:00Z"},
		{time.RFC3339Nano, "2026-03-08T02:30:00-05:00", "2026-03-08T07:30:00Z"},
		{time.RFC3339Nano, "2026-11-01T01:30:00-04:00", "2026-11-01T05:30:00Z"},
		{time.RFC3339Nano, "2026-11-01T01:30:00-05:00", "2026-11-01T06:30:00Z"},
	} {
		at, err := d.ParseTime(tc.layout, tc.value)
		if err != nil || at.UTC().Format(time.RFC3339Nano) != tc.want {
			t.Fatal(tc, at, err)
		}
	}
}

func TestDatabaseTimezoneHistoricalJSONPreservesInstant(t *testing.T) {
	for _, zone := range []string{"Asia/Shanghai", "America/New_York"} {
		t.Run(zone, func(t *testing.T) {
			d, err := createTestDatabase(t.TempDir(), DatabaseOptions{Timezone: mustTimezone(t, zone)}, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close(context.Background())
			at := time.Date(1800, 1, 1, 0, 0, 0, 123000000, time.UTC)
			if err := d.Write(t.Context(), "t", nil, at, map[string]any{"clock": at}); err != nil {
				t.Fatal(err)
			}
			stream, err := d.Query(t.Context(), &Query{Table: "t"})
			if err != nil {
				t.Fatal(err)
			}
			result, err := stream.Collect()
			if err != nil {
				t.Fatal(err)
			}
			for _, value := range result.Series[0].Values[0] {
				if value.T.Location() != d.Location() || !value.T.Equal(at) {
					t.Fatal("native Go time must retain database location and instant", value.T)
				}
			}
			body, err := json.Marshal(result)
			if err != nil {
				t.Fatal(err)
			}
			var decoded struct {
				Series []struct{ Values [][]time.Time }
			}
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatal(err)
			}
			for _, value := range decoded.Series[0].Values[0] {
				if !value.Equal(at) || value.Location() != time.UTC {
					t.Fatalf("historical time changed instant: %s, want %s; JSON %s", value, at, body)
				}
			}
		})
	}
}
