// Command industrial demonstrates storing industrial sensor time series in ETSDB.
// Run from the repository root: go run ./examples/industrial
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/logger"
	"github.com/iotopo/etsdb/point"
)

func main() {
	dataDir := flag.String("data-dir", "./data/industrial", "Badger database directory")
	precision := flag.String("precision", "ms", "Timestamp precision: ns, us, ms, or s")
	flag.Parse()
	if err := run(*dataDir, etsdb.TimestampPrecision(*precision)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(dataDir string, precision etsdb.TimestampPrecision) (err error) {
	// The application owns configuration and logging; no config file is needed.
	appLogger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	engine, err := etsdb.OpenOrCreate(dataDir, etsdb.Options{Logger: logger.SlogLogger{Logger: appLogger}})
	if err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err = errors.Join(err, engine.Close(ctx))
	}()
	db, err := engine.CreateDatabaseIfNotExist(context.Background(), "industrial", etsdb.DatabaseOptions{Precision: precision, Retention: 30 * 24 * time.Hour})
	if err != nil {
		return err
	}

	now := time.Now().Truncate(db.TimestampResolution())
	if err := writeSamples(db, now); err != nil {
		return err
	}
	fmt.Println("Wrote 420 samples: 360 point readings and 60 multi-field equipment snapshots.")
	fmt.Println("Database:", dataDir)
	fmt.Println("Compression window:", db.CompressionWindow())

	// Stream each device series without collecting the complete result.
	stream, err := db.Query(context.Background(), &etsdb.Query{
		Table: "readings", Tags: map[string]string{"metric": "temperature"}, Since: new(now.Add(-15 * time.Minute)), Until: new(now),
		Fields: []etsdb.QueryField{{Name: "value"}, {Name: "quality"}},
	})
	if err != nil {
		return err
	}
	for group, err := range stream.Series {
		if err != nil {
			return err
		}
		fmt.Println(group.Tags, group.Columns)
		for row, err := range group.Rows {
			if err != nil {
				return err
			}
			fmt.Println(row[0].ToValue(), row[1].ToValue(), row[2].ToValue())
		}
	}
	aggregate, err := queryDownsample(context.Background(), db, "pump-001", "temperature", now.Add(-time.Hour), now, 5*time.Minute)
	if err != nil {
		return err
	}
	for group, err := range aggregate.Series {
		if err != nil {
			return err
		}
		fmt.Println("Aggregates:", group.Tags, group.Columns)
		for row, err := range group.Rows {
			if err != nil {
				return err
			}
			fmt.Println(row)
		}
	}
	return nil
}

func writeSamples(db etsdb.Database, now time.Time) error {
	devices := []struct{ id, line string }{
		{"pump-001", "line-A"},
		{"pump-002", "line-A"},
		{"compressor-001", "line-B"},
	}
	for minute := 0; minute < 60; minute++ {
		batch := make([]etsdb.Record, 0, 7)
		ts := now.Add(time.Duration(minute-60) * time.Minute)
		batch = append(batch, etsdb.Record{Table: "telemetry", Timestamp: ts, Tags: map[string]string{"line": "line-A", "device_type": "pump"}, Fields: map[string]any{
			"temperature": 60 + float64(minute)*0.3,
			"pressure":    5 + float64(minute%7)*0.1,
			"vibration":   1 + float64(minute%5)*0.2,
		}})
		for deviceIndex, device := range devices {
			for _, metric := range []string{"temperature", "vibration"} {
				value, unit := 55+float64(deviceIndex)*3+float64(minute)*0.2, "degC"
				if metric == "vibration" {
					value, unit = 1.2+float64(deviceIndex)*0.15+float64(minute%10)*0.02, "mm/s"
				}
				// Simulate overheating and increased vibration on one pump.
				if deviceIndex == 0 && minute >= 45 {
					if metric == "temperature" {
						value += 20
					} else {
						value += 3
					}
				}
				quality := "good"
				if minute%17 == 0 {
					quality = "bad"
				}
				reading := etsdb.Record{
					Table: "readings", Timestamp: ts,
					Tags: map[string]string{"device_id": device.id, "line": device.line, "metric": metric},
					Fields: map[string]any{
						"device_id": device.id,
						"line":      device.line,
						"metric":    metric,
						"value":     value,
						"unit":      unit,
						"quality":   quality,
					},
				}
				batch = append(batch, reading)
			}
		}
		if err := db.WriteBatch(context.Background(), batch); err != nil {
			return fmt.Errorf("write sample batch: %w", err)
		}
	}
	return nil
}

func printReading(reading *point.Point) {
	fmt.Printf("  %s  %-15s %-11s %6.2f %-4s quality=%s\n",
		reading.Timestamp.Local().Format("15:04:05"),
		reading.Fields["device_id"].S, reading.Fields["metric"].S,
		reading.Fields["value"].F, reading.Fields["unit"].S, reading.Fields["quality"].S)
}
