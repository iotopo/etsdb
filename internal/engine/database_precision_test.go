package engine

import (
	"context"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestIndependentStores(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		stores := make([]*Database, 2)
		configs := make([]*testConfig, 2)
		for i, p := range []TimestampPrecision{"ms", "s"} {
			configs[i] = &testConfig{Storage: testStorageConfig{DataDir: t.TempDir()}, Precision: p}
			var err error
			if persistent {
				stores[i], err = openConfiguredTestStore(configs[i])
			} else {
				stores[i], err = newDiskTestStore(t, configs[i])
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		at := time.Date(2026, 12, 11, 0, 0, 0, 123456789, time.UTC)
		for i, db := range stores {
			if err := writeTestPoint(db, &point.Point{Table: "telemetry", Tags: map[string]string{"device": "pump"}, Timestamp: at, Fields: map[string]point.Value{"n": point.NewInt(int64(i))}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := stores[0].DropTable(t.Context(), "telemetry"); err != nil {
			t.Fatal(err)
		}
		p, err := stores[1].Get(t.Context(), "telemetry")
		if err != nil || p.Fields["n"].I != 1 || !p.Timestamp.Equal(at.Truncate(time.Second)) {
			t.Fatalf("isolated store: %+v %v", p, err)
		}
		for _, db := range stores {
			if err := db.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		if persistent {
			db, err := openConfiguredTestStore(configs[1])
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.Get(t.Context(), "telemetry"); err != nil {
				t.Fatal(err)
			}
			db.Close(context.Background())
		}
	}
}

func TestDatabasePrecisionDefaultsToMillisecondsAndIsIndependent(t *testing.T) {
	s, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())

	defaultDB, err := s.CreateDatabase(t.Context(), "default", DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	secondsDB, err := s.CreateDatabase(t.Context(), "seconds", DatabaseOptions{Precision: PrecisionSecond})
	if err != nil {
		t.Fatal(err)
	}
	if defaultDB.TimestampPrecision() != PrecisionMillisecond || defaultDB.TimestampResolution() != time.Millisecond {
		t.Fatalf("default precision=%s resolution=%s", defaultDB.TimestampPrecision(), defaultDB.TimestampResolution())
	}
	if secondsDB.TimestampPrecision() != PrecisionSecond || secondsDB.TimestampResolution() != time.Second {
		t.Fatalf("seconds precision=%s resolution=%s", secondsDB.TimestampPrecision(), secondsDB.TimestampResolution())
	}
	if unit, err := (DatabaseOptions{}).Precision.Duration(); err != nil || unit != time.Millisecond {
		t.Fatalf("zero-value precision duration=%s err=%v", unit, err)
	}
}
