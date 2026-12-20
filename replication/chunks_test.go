package replication

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

type chunkTransport func(*http.Request) (*http.Response, error)

func (f chunkTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSnapshotChunksResumeAcrossRestart(t *testing.T) {
	ctx := context.Background()
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := openManager(ctx, db, Options{root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	app, err := db.CreateDatabase(ctx, "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Truncate(time.Second)
	for i := 0; i < 64; i++ {
		if err = app.Write(t.Context(), "t", nil, at.Add(time.Duration(i)*time.Second), map[string]any{"v": strings.Repeat("x", 400)}); err != nil {
			t.Fatal(err)
		}
	}
	server := httptest.NewServer(source.Handler())
	defer server.Close()
	root := t.TempDir()
	local, err := engine.Create(filepath.Join(t.TempDir(), "data"), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	requests := 0
	client := &http.Client{Transport: chunkTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/exports/snapshot") {
			requests++
			if requests == 2 {
				return nil, errors.New("injected disconnection")
			}
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	replica, err := openManager(ctx, local, Options{root: root, role: RoleReplica, MaxPackageBytes: 2048, HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	status, err := replica.syncDiagnostic(ctx, server.URL)
	if err == nil || status.Transfer == nil || status.Transfer.Chunks != 1 || status.Position != 0 || !status.Applying {
		t.Fatalf("partial snapshot published or lost progress: %+v %v", status, err)
	}
	target := status.Transfer.Target
	session := status.Transfer.ID
	if _, err = replica.failover(ctx, status.HistoryID, true, true); err == nil {
		t.Fatal("promoted incomplete snapshot")
	}
	if err = app.Write(t.Context(), "t", nil, at.Add(100*time.Second), map[string]any{"v": "after snapshot"}); err != nil {
		t.Fatal(err)
	}
	if err = replica.Close(); err != nil {
		t.Fatal(err)
	}
	replica, err = openManagerFromRoot(ctx, Options{root: root, MaxPackageBytes: 2048})
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	if replica.Status().Transfer.ID != session {
		t.Fatal("restart discarded valid session")
	}
	status, err = replica.syncDiagnostic(ctx, server.URL)
	if err != nil {
		t.Fatal(err)
	}
	if status.Position != target || status.FullRequired || status.Applying || status.Transfer != nil || status.LastPackageBytes <= 2048 {
		t.Fatalf("incorrect complete snapshot: %+v", status)
	}
	if _, err = replica.syncDiagnostic(ctx, server.URL); err != nil {
		t.Fatal(err)
	}
	if _, err = replica.failover(ctx, replica.Status().HistoryID, true, true); err != nil {
		t.Fatal(err)
	}
	if err = replica.withPrimary(ctx, func(db *engine.Store) error {
		app, err := db.Database(ctx, "app")
		if err != nil {
			return err
		}
		count, err := app.Count(ctx, &etsdb.Query{Table: "t"})
		if err != nil {
			return err
		}
		if count != 65 {
			return fmt.Errorf("snapshot/increment count=%d", count)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotSessionExpiryDoesNotAdvancePosition(t *testing.T) {
	ctx := context.Background()
	db, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	source, err := openManager(ctx, db, Options{root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	app, err := db.CreateDatabase(ctx, "app", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if err = app.Write(t.Context(), "t", nil, time.Now().Truncate(time.Second).Add(time.Duration(i)*time.Second), map[string]any{"v": strings.Repeat("x", 400)}); err != nil {
			t.Fatal(err)
		}
	}
	server := httptest.NewServer(source.Handler())
	defer server.Close()
	local, err := engine.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	gets := 0
	client := &http.Client{Transport: chunkTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodGet {
			gets++
		}
		if r.Method == http.MethodGet && gets > 1 {
			return nil, errors.New("disconnected")
		}
		return http.DefaultTransport.RoundTrip(r)
	})}
	replica, err := openManager(ctx, local, Options{root: t.TempDir(), role: RoleReplica, MaxPackageBytes: 2048, HTTPClient: client})
	if err != nil {
		t.Fatal(err)
	}
	defer replica.Close()
	_, _ = replica.syncDiagnostic(ctx, server.URL)
	progress := replica.Status().Transfer
	_, staging := replica.generationPaths()
	if progress == nil || progress.Chunks != 1 {
		t.Fatal("no persisted transfer")
	}
	source.closeSnapshot(progress.ID)
	replica.client = http.DefaultClient
	if _, err = replica.syncDiagnostic(ctx, server.URL); !errors.Is(err, errSnapshotExpired) {
		t.Fatalf("expired session: %v", err)
	}
	if replica.Status().Position != 0 || replica.Status().Transfer != nil {
		t.Fatalf("expired partial snapshot was published: %+v error=%v", replica.Status(), err)
	}
	for _, path := range []string{staging, filepath.Join(replica.root, "transfers", progress.ID)} {
		if _, err = os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("abandoned transfer leaked %s: %v", path, err)
		}
	}
	if _, err = replica.syncDiagnostic(ctx, server.URL); err != nil {
		t.Fatal(err)
	}
}
