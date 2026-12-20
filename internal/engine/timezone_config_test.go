package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestLocationOptionsRoundTrip(t *testing.T) {
	for _, loc := range []*time.Location{
		nil, time.UTC, time.Local, mustTimezone(t, "Asia/Shanghai"), mustTimezone(t, "America/New_York"),
		time.FixedZone("custom", 90*60), time.FixedZone("Asia/Shanghai", -5*3600),
		time.FixedZone("", 8*3600), time.FixedZone("seconds", 8*3600+43), time.FixedZone("Local", 90*60),
	} {
		name := "nil"
		if loc != nil {
			name = loc.String()
		}
		t.Run(name, func(t *testing.T) {
			options := DatabaseOptions{Timezone: loc, Precision: PrecisionMicrosecond, Retention: time.Hour, CompressionWindow: time.Minute}
			body, err := json.Marshal(options)
			if err != nil {
				t.Fatal(err)
			}
			var decoded DatabaseOptions
			if err := json.Unmarshal(body, &decoded); err != nil {
				t.Fatal(err)
			}
			if !databaseOptionsEqual(options, decoded) || decoded.Timezone == nil {
				t.Fatalf("location changed after decoding %s: %+v", body, decoded)
			}
			if loc == nil {
				loc = time.UTC
			}
			for _, month := range []time.Month{time.January, time.July} {
				at := time.Date(2026, month, 15, 0, 0, 0, 0, time.UTC)
				if at.In(decoded.Timezone).Format(time.RFC3339Nano) != at.In(loc).Format(time.RFC3339Nano) {
					t.Fatal("timezone rules changed", month, loc, decoded.Timezone)
				}
			}
		})
	}
	// Equality must compare meaning rather than freshly decoded pointer addresses.
	a := DatabaseOptions{Timezone: mustTimezone(t, "America/New_York")}
	b := DatabaseOptions{Timezone: mustTimezone(t, "America/New_York")}
	if a.Timezone == b.Timezone || !databaseOptionsEqual(a, b) {
		t.Fatal("equivalent IANA locations must compare equal")
	}
	b.Timezone = time.FixedZone("America/New_York", -5*3600)
	if databaseOptionsEqual(a, b) {
		t.Fatal("a fixed offset must not compare equal to a DST location with the same name")
	}
}

func TestLocationPersistenceBackupAndReplication(t *testing.T) {
	t.Run("fixed", func(t *testing.T) {
		// The name deliberately matches an IANA zone with different rules.
		testLocationPersistenceBackupAndReplication(t, time.FixedZone("Asia/Shanghai", -5*3600))
	})
	t.Run("local", func(t *testing.T) {
		testLocationPersistenceBackupAndReplication(t, time.Local)
	})
}

func testLocationPersistenceBackupAndReplication(t *testing.T, loc *time.Location) {
	s := lifecycleStore(t)
	d, err := CreateDatabaseWithPrepare(t.Context(), s, "fixed", DatabaseOptions{Timezone: loc}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if d.Location() != loc {
		t.Fatal("creation discarded the supplied location")
	}
	at := time.Date(2026, 7, 15, 0, 0, 0, 0, time.UTC)
	if err := d.Write(t.Context(), "t", nil, at, map[string]any{"v": 1}); err != nil {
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
	check := func(want time.Time) {
		t.Helper()
		copyDB, err := LookupDatabase(t.Context(), replica, "fixed")
		if err != nil {
			t.Fatal(err)
		}
		if loc == time.Local && copyDB.Location() != time.Local {
			t.Fatal("Local must resolve to the current host location")
		}
		p, err := copyDB.Get(t.Context(), "t")
		if err != nil || !p.Timestamp.Equal(want) || p.Timestamp.Format(time.RFC3339) != want.In(loc).Format(time.RFC3339) {
			t.Fatal("fixed offset changed", p, err)
		}
		if !databaseOptionsEqual(d.record.Options, copyDB.record.Options) {
			t.Fatal("restored options differ")
		}
	}
	check(at)
	if err := d.Write(t.Context(), "t", nil, at.Add(time.Second), map[string]any{"v": 2}); err != nil {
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
	check(at.Add(time.Second))
	if err := replica.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	replica, err = openStore(root, Options{}, modeOpen, false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = replica.Close(context.Background()) }()
	check(at.Add(time.Second))
}

func TestLocalTimezoneResolvesOnCurrentHost(t *testing.T) {
	const marker = "ETSDB_LOCAL_TIMEZONE_TEST"
	if os.Getenv(marker) != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLocalTimezoneResolvesOnCurrentHost$")
		cmd.Env = append(os.Environ(), marker+"=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("local timezone subprocess: %v\n%s", err, output)
		}
		return
	}
	// Only this subprocess modifies the process-global Local pointer, so other
	// tests never observe simulated hosts or race with a timezone change.
	time.Local = time.FixedZone("first-host", 8*3600)
	body, err := json.Marshal(DatabaseOptions{Timezone: time.Local})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"Timezone":{"Name":"Local"}`)) {
		t.Fatal("Local was incorrectly frozen as a host name or fixed offset", string(body))
	}
	time.Local = time.FixedZone("second-host", -5*3600)
	var decoded DatabaseOptions
	if err := json.Unmarshal(body, &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Timezone != time.Local {
		t.Fatal("Local did not follow the current host", decoded.Timezone)
	}
	if loc, err := LoadTimezone("Local"); err != nil || loc != time.Local {
		t.Fatal(loc, err)
	}
	if offset := time.Date(2026, 7, 15, 8, 0, 0, 0, decoded.Timezone).UTC().Hour(); offset != 13 {
		t.Fatal("decoded Local retained the first host's offset", offset)
	}
	body, err = json.Marshal(DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &decoded); err != nil || decoded.Timezone != time.UTC {
		t.Fatal("default timezone must remain UTC", decoded, err)
	}
}
