package httpapi

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestHTTPHandlerConfiguredStagingDir(t *testing.T) {
	// A broken default cache must not affect an explicitly configured root.
	blocked := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocked, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CACHE_HOME", blocked)
	t.Setenv("LocalAppData", blocked)
	t.Setenv("HOME", blocked)
	root := filepath.Join(t.TempDir(), "custom", "staging")
	s := newHTTPTestStore(t)
	handler, err := NewHandler(s, Options{StagingDir: root})
	if err != nil {
		t.Fatal(err)
	}
	h := handler.(*storeHTTPHandler)
	if h.stagingDir != root {
		t.Fatalf("staging directory = %q; want %q", h.stagingDir, root)
	}
	httpRequireStatus(t, h, "POST", "databases", `{"name":"source"}`, http.StatusCreated)
	status := waitHTTPBackup(t, h, `{}`)
	releaseHTTPBackups(t, h)
	handler, err = NewHandler(s, Options{StagingDir: root})
	if err != nil {
		t.Fatal(err)
	}
	h = handler.(*storeHTTPHandler)
	t.Cleanup(func() { releaseHTTPBackups(t, h) })
	backups := testBackupList(t, h)
	if len(backups) != 1 || backups[0].ID != status.ID {
		t.Fatalf("backup was not recovered from custom staging: %+v", backups)
	}
	dir, cleanup, err := h.stage()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if filepath.Dir(dir) != root {
		t.Fatalf("transfer directory %q is outside configured root %q", dir, root)
	}
	if handler, err := NewHandler(s, Options{StagingDir: filepath.Join(blocked, "staging")}); err == nil || handler != nil {
		t.Fatalf("invalid configured directory must fail without fallback: %v, %v", handler, err)
	}
	if _, err := os.Stat(filepath.Join(root, "etsdb", "http-staging")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("configured root must be used without a suffix: %v", err)
	}
}

func TestStagingRootResolvesRelativePath(t *testing.T) {
	want, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if got, err := stagingRoot("."); err != nil || got != want {
		t.Fatalf("stagingRoot(.) = %q, %v; want %q", got, err, want)
	}
}

func TestStagingRootUsesUserCache(t *testing.T) {
	cache := t.TempDir()
	switch runtime.GOOS {
	case "windows":
		t.Setenv("LocalAppData", cache)
	case "darwin", "ios":
		t.Setenv("HOME", cache)
		cache = filepath.Join(cache, "Library", "Caches")
	case "plan9":
		t.Setenv("home", cache)
		cache = filepath.Join(cache, "lib", "cache")
	default:
		t.Setenv("XDG_CACHE_HOME", cache)
	}
	got, err := stagingRoot("")
	if want := filepath.Join(cache, "etsdb", "http-staging"); err != nil || got != want {
		t.Fatalf("stagingRoot() = %q, %v; want %q", got, err, want)
	}
}

func TestHTTPHandlerWithoutUserCache(t *testing.T) {
	// Isolate the fallback so this test never uses the machine's staging files.
	temp := t.TempDir()
	t.Setenv("TMPDIR", temp)
	t.Setenv("TMP", temp)
	t.Setenv("TEMP", temp)
	t.Setenv("XDG_CACHE_HOME", "")
	t.Setenv("HOME", "")
	t.Setenv("LocalAppData", "")
	t.Setenv("home", "")
	if _, err := os.UserCacheDir(); err == nil {
		t.Fatal("expected user cache to be unavailable")
	}
	s := newHTTPTestStore(t)
	h := mustHTTPHandler(t, s).(*storeHTTPHandler)
	if want := filepath.Join(os.TempDir(), "etsdb", "http-staging"); h.stagingDir != want {
		t.Fatalf("staging directory = %q; want %q", h.stagingDir, want)
	}
	httpRequireStatus(t, h, "GET", "health", "", http.StatusOK)
	dir, cleanup, err := h.stage()
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	if filepath.Dir(dir) != h.stagingDir {
		t.Fatalf("transfer directory %q is outside staging root %q", dir, h.stagingDir)
	}
}
