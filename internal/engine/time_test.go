package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestValidateTimeRangeByPrecision(t *testing.T) {
	s := lifecycleStore(t)
	future := time.Date(2500, 1, 1, 0, 0, 0, 123456789, time.UTC)
	for _, precision := range []TimestampPrecision{PrecisionNanosecond, PrecisionMillisecond} {
		db, err := CreateDatabaseWithPrepare(t.Context(), s, string(precision), DatabaseOptions{Precision: precision}, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = ValidateTime(db, future)
		if precision == PrecisionNanosecond {
			if !errors.Is(err, ErrInvalidArgument) {
				t.Fatal(err)
			}
		} else if err != nil {
			t.Fatal(err)
		}
	}
}

func TestPrecisionPersistedOnReopen(t *testing.T) {
	for _, precision := range []TimestampPrecision{"ns", "us", "ms", "s"} {
		t.Run(string(precision), func(t *testing.T) {
			cfg := &testConfig{Storage: testStorageConfig{DataDir: t.TempDir()}, Precision: precision}
			db, err := openConfiguredTestStore(cfg)
			if err != nil {
				t.Fatal(err)
			}
			at := time.Now()
			unit := db.TimestampResolution()
			if err := writeTestPoint(db, &point.Point{Table: "one", Timestamp: at}); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			db, err = openTestDatabase(cfg.Storage.DataDir, Options{})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close(context.Background())
			got, err := db.Get(t.Context(), "one")
			if err != nil || !got.Timestamp.Equal(at.Truncate(unit)) {
				t.Fatalf("reopened=%+v error=%v", got, err)
			}
		})
	}
}

func TestTimestampValidationAndPreEpoch(t *testing.T) {
	if db, err := newDiskTestStore(t, &testConfig{Precision: "minutes"}); err == nil {
		db.Close(context.Background())
		t.Fatal("expected invalid precision")
	}
	for _, precision := range []TimestampPrecision{"ns", "us", "ms", "s"} {
		t.Run(string(precision), func(t *testing.T) {
			db, err := newDiskTestStore(t, &testConfig{Precision: precision})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close(context.Background())
			at := time.Unix(-1, 123456789)
			if err := writeTestPoint(db, &point.Point{Table: "negative", Timestamp: at}); err != nil {
				t.Fatal(err)
			}
			got, err := db.Get(t.Context(), "negative")
			if err != nil || !got.Timestamp.Equal(at.Truncate(db.TimestampResolution())) {
				t.Fatalf("pre-epoch=%+v error=%v", got, err)
			}
			if _, err := db.queryPoints(&Query{Table: "a", Since: new(at), Until: new(at.Add(-time.Second))}); err == nil {
				t.Fatal("expected reversed range error")
			}
			if precision == "ns" {
				if err := writeTestPoint(db, &point.Point{Table: "overflow", Timestamp: time.Date(2500, 1, 1, 0, 0, 0, 0, time.UTC)}); err == nil {
					t.Fatal("expected nanosecond overflow error")
				}
			}
		})
	}
}

func TestHalfOpenQueryBounds(t *testing.T) {
	for _, precision := range []TimestampPrecision{"ns", "us", "ms", "s"} {
		t.Run(string(precision), func(t *testing.T) {
			db, err := newDiskTestStore(t, &testConfig{Precision: precision})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close(context.Background())
			unit := db.TimestampResolution()
			base := time.Unix(-2, 0).UTC()
			for i := 0; i < 3; i++ {
				if err := db.Write(t.Context(), "bounds", nil, base.Add(time.Duration(i)*unit), map[string]any{"n": i}); err != nil {
					t.Fatal(err)
				}
			}
			cases := []struct {
				name         string
				since, until *time.Time
				count        int
			}{
				{"unbounded", nil, nil, 3},
				{"lower", new(base.Add(unit)), nil, 2},
				{"upper", nil, new(base.Add(unit)), 1},
				{"bounded", new(base), new(base.Add(2 * unit)), 2},
			}
			if unit > time.Nanosecond {
				cases = append(cases, struct {
					name         string
					since, until *time.Time
					count        int
				}{"fractional", new(base.Add(time.Nanosecond)), new(base.Add(unit + time.Nanosecond)), 1})
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					q := &Query{Table: "bounds", Since: tc.since, Until: tc.until}
					result, err := db.Query(t.Context(), q)
					if err != nil {
						t.Fatal(err)
					}
					// Public streams retain independent copies of caller-owned bounds.
					if q.Since != nil {
						*q.Since = base.Add(time.Hour)
					}
					if q.Until != nil {
						*q.Until = base.Add(-time.Hour)
					}
					collected, err := result.Collect()
					if err != nil {
						t.Fatal(err)
					}
					count := 0
					for _, series := range collected.Series {
						count += len(series.Values)
					}
					if count != tc.count {
						t.Fatalf("got %d rows, want %d", count, tc.count)
					}
				})
			}
			for _, until := range []time.Time{base, base.Add(-unit)} {
				if _, err := db.Query(t.Context(), &Query{Table: "bounds", Since: new(base), Until: new(until)}); err == nil {
					t.Fatal("invalid bounds accepted")
				}
			}
			rows, err := db.queryPoints(&Query{Table: "bounds"})
			if err != nil || len(rows) != 3 {
				t.Fatalf("query changed records: %d %v", len(rows), err)
			}
		})
	}
}

func TestExplicitZeroAndExtremeTimeBounds(t *testing.T) {
	seconds, _ := newTimestampCodec(PrecisionSecond)
	db := &Database{clock: seconds, cutoff: new(time.Time)}
	zero := time.Time{}
	from, _, err := db.timeBounds(&zero, nil)
	if err != nil || from != zero.Unix() {
		t.Fatalf("zero time treated as absent: %d %v", from, err)
	}
	nanos, _ := newTimestampCodec(PrecisionNanosecond)
	db.clock = nanos
	if _, _, err := db.timeBounds(&zero, nil); err == nil {
		t.Fatal("unrepresentable explicit zero accepted")
	}
	min := nanos.decode(-1 << 63)
	from, to, err := db.timeBounds(nil, &min)
	if err != nil || from <= to {
		t.Fatalf("minimum exclusive bound must be empty: %d %d %v", from, to, err)
	}
}

func TestGetAtInclusiveTimestamp(t *testing.T) {
	for _, precision := range []TimestampPrecision{"ns", "us", "ms", "s"} {
		t.Run(string(precision), func(t *testing.T) {
			db, err := newDiskTestStore(t, &testConfig{Precision: precision})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close(t.Context())
			base := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
			unit := db.TimestampResolution()
			for i := 0; i < 3; i++ {
				if err := db.Write(t.Context(), "t", nil, base.Add(time.Duration(i)*unit), nil); err != nil {
					t.Fatal(err)
				}
			}
			for _, at := range []time.Time{base.Add(unit), base.Add(unit + unit/2)} {
				got, err := db.GetAt(t.Context(), "t", at)
				if err != nil || !got.Timestamp.Equal(base.Add(unit)) {
					t.Fatalf("GetAt(%s)=%v, %v", at, got, err)
				}
			}
		})
	}
}

func TestGetAtZeroTimestamp(t *testing.T) {
	for _, precision := range []TimestampPrecision{PrecisionMillisecond, PrecisionNanosecond} {
		t.Run(string(precision), func(t *testing.T) {
			ctx := t.Context()
			db, err := newDiskTestStore(t, &testConfig{Precision: precision})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close(ctx)
			var zero time.Time
			latest := time.Unix(0, 0).UTC()
			if err := db.Write(ctx, "t", nil, latest, nil); err != nil {
				t.Fatal(err)
			}
			if got, err := db.Get(ctx, "t"); err != nil || !got.Timestamp.Equal(latest) {
				t.Fatalf("Get() = %v, %v; want latest sample", got, err)
			}
			if precision == PrecisionNanosecond {
				if _, err := db.GetAt(ctx, "t", zero); !errors.Is(err, ErrInvalidArgument) {
					t.Fatalf("GetAt(zero) error = %v; want ErrInvalidArgument", err)
				}
				return
			}
			if _, err := db.GetAt(ctx, "t", zero); !errors.Is(err, ErrNotFound) {
				t.Fatalf("GetAt(zero) error = %v; want ErrNotFound", err)
			}
			if err := db.Write(ctx, "t", nil, zero, nil); err != nil {
				t.Fatal(err)
			}
			if got, err := db.GetAt(ctx, "t", zero); err != nil || !got.Timestamp.Equal(zero) {
				t.Fatalf("GetAt(zero) = %v, %v; want sample at zero", got, err)
			}
		})
	}
}
