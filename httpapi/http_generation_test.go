package httpapi

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

func TestHTTPHandlerFollowsReplicationGeneration(t *testing.T) {
	s := newHTTPTestStore(t)
	db, err := s.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Write(t.Context(), "t", nil, time.Now(), map[string]any{"n": int64(1)}); err != nil {
		t.Fatal(err)
	}
	h := mustHTTPHandler(t, s)
	httpRequireStatus(t, h, "GET", "databases/d/tables/t", "", 200)

	dir := t.TempDir()
	seed, err := etsdb.Create(dir, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Database(t.Context(), "d"); !errors.Is(err, etsdb.ErrNotExist) {
		t.Fatal(err)
	}
	seedDB, err := seed.CreateDatabase(t.Context(), "d", etsdb.DatabaseOptions{})
	if err != nil {
		seed.Close(context.Background())
		t.Fatal(err)
	}
	if err := seedDB.Write(t.Context(), "t", nil, time.Now(), map[string]any{"n": "new generation"}); err != nil {
		seed.Close(context.Background())
		t.Fatal(err)
	}
	if err := seed.Close(t.Context()); err != nil {
		t.Fatal(err)
	}
	candidate, err := engine.OpenForReplication(dir, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	adopted := false
	t.Cleanup(func() {
		if !adopted {
			candidate.Close(context.Background())
		}
	})
	control, err := engine.AttachReplication(t.Context(), s.(*engine.Store))
	if err != nil {
		t.Fatal(err)
	}
	defer control.Release()
	if err := control.SetRole(t.Context(), false); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ method, path, body string }{
		{"GET", "health", ""},
		{"GET", "databases", ""},
		{"POST", "databases/d/write", `{"table":"t","fields":{"n":2}}`},
		{"POST", "databases/d/query", `{"table":"t"}`},
	} {
		httpRequireStatus(t, h, tc.method, tc.path, tc.body, 503)
	}
	if err := control.Adopt(t.Context(), candidate); err != nil {
		t.Fatal(err)
	}
	adopted = true
	if err := control.SetRole(t.Context(), true); err != nil {
		t.Fatal(err)
	}
	httpRequireStatus(t, h, "GET", "health", "", 200)
	w := httpRequireStatus(t, h, "GET", "databases/d/tables/t", "", 200)
	if !strings.Contains(w.Body.String(), `"n":"new generation"`) {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, h, "POST", "databases/d/write", `{"table":"t","fields":{"n":"after switch"}}`, 204)
	if _, err := db.Get(t.Context(), "t"); !errors.Is(err, etsdb.ErrStaleGeneration) {
		t.Fatal(err)
	}
}

func TestHTTPDatabaseDurationRoundTrip(t *testing.T) {
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s)
	w := httpRequireStatus(t, h, "POST", "databases", `{"name":"fraction","retention":"1500ms","compression_window":"0.5s"}`, 201)
	if !strings.Contains(w.Body.String(), `"retention":"1.5s"`) || !strings.Contains(w.Body.String(), `"compression_window":"500ms"`) {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, h, "PATCH", "databases/fraction", `{"retention":"1.5s"}`, 204)
}
