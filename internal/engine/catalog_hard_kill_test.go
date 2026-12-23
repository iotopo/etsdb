package engine

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"
)

const catalogKillRootEnv = "ETSDB_CATALOG_KILL_ROOT"

func TestCatalogHardKillRecovery(t *testing.T) {
	if root := os.Getenv(catalogKillRootEnv); root != "" {
		runCatalogKillWriter(t, root)
		return
	}
	if os.Getenv("ETSDB_RUN_KILL_STRESS") != "1" {
		t.Skip("set ETSDB_RUN_KILL_STRESS=1 to run process-kill stress")
	}

	iterations := 24
	if raw := os.Getenv("ETSDB_KILL_STRESS_ITERATIONS"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 {
			t.Fatalf("invalid ETSDB_KILL_STRESS_ITERATIONS %q", raw)
		}
		iterations = parsed
	}

	options := catalogKillOptions()
	delays := []time.Duration{time.Millisecond, 2 * time.Millisecond, 4 * time.Millisecond, 8 * time.Millisecond, 16 * time.Millisecond, 32 * time.Millisecond}
	for i := 0; i < iterations; i++ {
		t.Run(fmt.Sprintf("iteration-%02d", i), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "store")
			var output bytes.Buffer
			cmd := exec.Command(os.Args[0], "-test.run=^TestCatalogHardKillRecovery$")
			cmd.Env = append(os.Environ(), catalogKillRootEnv+"="+root)
			cmd.Stdout = &output
			cmd.Stderr = &output
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			wait := make(chan error, 1)
			go func() { wait <- cmd.Wait() }()

			ready := filepath.Join(root, "kill-stress.ready")
			deadline := time.Now().Add(30 * time.Second)
			for {
				if _, err := os.Stat(ready); err == nil {
					break
				}
				select {
				case err := <-wait:
					t.Fatalf("writer exited before readiness: %v\n%s", err, output.String())
				default:
				}
				if time.Now().After(deadline) {
					_ = cmd.Process.Kill()
					<-wait
					t.Fatalf("writer did not become ready\n%s", output.String())
				}
				time.Sleep(time.Millisecond)
			}

			time.Sleep(delays[i%len(delays)])
			if err := cmd.Process.Kill(); err != nil {
				t.Fatalf("kill writer: %v", err)
			}
			<-wait

			s, err := openStore(root, options, modeOpen, false)
			if err != nil {
				t.Fatalf("reopen after kill: %v\nchild output:\n%s", err, output.String())
			}
			defer s.Close(context.Background())
			if err := s.validateCatalog(); err != nil {
				t.Fatalf("catalog validation after kill: %v", err)
			}
			d := s.databases["stable"]
			if d == nil {
				t.Fatal("stable database disappeared after kill")
			}
			rows, err := d.queryPoints(&Query{Table: "metrics"})
			if err != nil || len(rows) == 0 {
				t.Fatalf("column data after kill: rows=%d err=%v", len(rows), err)
			}
		})
	}
}

func catalogKillOptions() Options {
	return Options{
		MemTableBytes:       32 << 20,
		NumMemtables:        2,
		ValueThresholdBytes: 256 << 10,
		BlockCacheBytes:     16 << 20,
		IndexCacheBytes:     8 << 20,
		Compaction: CompactionOptions{
			MemoryBytes: 16 << 20,
			CacheBytes:  8 << 20,
		},
	}
}

func runCatalogKillWriter(t *testing.T, root string) {
	t.Helper()
	options := catalogKillOptions()
	s, err := openStore(root, options, modeCreate, true)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	stable, err := s.CreateDatabase(ctx, "stable", DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().UTC()
	for i := 0; i < 8; i++ {
		if err := stable.Write(ctx, "metrics", nil, base.Add(time.Duration(i)*time.Second), map[string]any{"value": i}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "kill-stress.ready"), []byte("ready"), 0600); err != nil {
		t.Fatal(err)
	}

	for i := 0; ; i++ {
		if err := stable.Write(ctx, "metrics", nil, base.Add(time.Duration(i+8)*time.Second), map[string]any{"value": i}); err != nil {
			t.Fatal(err)
		}
		if i%8 == 0 {
			retention := time.Duration(1+(i/8)%2) * time.Hour
			if err := stable.SetRetention(ctx, retention); err != nil {
				t.Fatal(err)
			}
		}
		if i%16 == 0 {
			name := fmt.Sprintf("ephemeral-%d", i)
			if _, err := s.CreateDatabase(ctx, name, DatabaseOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := s.DropDatabase(ctx, name); err != nil {
				t.Fatal(err)
			}
		}
		if i%32 == 0 {
			if err := stable.Compact(ctx); err != nil {
				t.Fatal(err)
			}
		}
	}
}
