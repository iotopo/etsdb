// Run this generator against the pre-Truncate v9 revision recorded in README.md.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"reflect"
	"time"

	"github.com/iotopo/etsdb/pkg/config"
	"github.com/iotopo/etsdb/pkg/store"
)

func main() {
	if len(os.Args) != 3 || store.StorageFormatVersion() != 9 {
		log.Fatal("usage: v9fixture <new-store-dir> <new-backup-dir>; requires v9")
	}
	if _, ok := reflect.TypeOf((*store.Database)(nil)).MethodByName("Truncate"); ok {
		log.Fatal("generate only with the recorded pre-Truncate revision")
	}
	ctx := context.Background()
	s, err := store.Create(os.Args[1], store.Options{
		Compaction: config.CompactionOptions{Disabled: true},
		Retention:  config.RetentionOptions{Paused: true},
	})
	check(err)
	defer s.Close(ctx)
	d, err := s.CreateDatabase(ctx, "compat", store.DatabaseOptions{Precision: config.PrecisionMillisecond})
	check(err)
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tags := map[string]string{"device": "a"}
	for n := 0; n < 6; n++ {
		check(d.Write(ctx, "metrics", tags, at.Add(time.Duration(n)*time.Second), map[string]any{
			"v": int64(n), "label": "old", "enabled": n%2 == 0, "ratio": float64(n) / 2,
		}))
	}
	check(d.Compact(ctx))
	check(d.Delete(ctx, store.DeleteOptions{Table: "metrics", Since: new(at.Add(time.Second)), Until: new(at.Add(2 * time.Second))}))
	check(d.Write(ctx, "metrics", tags, at.Add(2*time.Second), map[string]any{"v": int64(99)}))
	check(d.Write(ctx, "metrics", tags, at.Add(6*time.Second), map[string]any{"v": int64(6)}))
	check(d.Write(ctx, "metrics", map[string]string{"device": "b"}, at, map[string]any{"v": int64(700)}))
	check(d.Write(ctx, "empty", nil, at, map[string]any{"v": int64(1)}))
	check(d.Delete(ctx, store.DeleteOptions{Table: "empty"}))
	check(d.Write(ctx, "dropped", nil, at, map[string]any{"v": int64(1)}))
	check(d.DropTable(ctx, "dropped"))
	info, err := s.BackupStore(ctx, os.Args[2])
	check(err)
	fmt.Printf("fixture storage=%d backup=%d readVersion=%d bytes=%d\n", info.StorageVersion, info.FormatVersion, info.ReadVersion, info.TotalBytes)
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
