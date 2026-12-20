package main

import (
	"bytes"
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
)

func TestCommandRoundTrip(t *testing.T) {
	root := filepath.Join(t.TempDir(), "db")
	s, e := createExampleDatabase(root, etsdb.DatabaseOptions{}, etsdb.Options{Retention: etsdb.RetentionOptions{Paused: true}})
	if e != nil {
		t.Fatal(e)
	}
	if e = s.Write(t.Context(), "t", nil, time.Now().UTC(), map[string]any{"v": 1}); e != nil {
		t.Fatal(e)
	}
	if e = s.Close(context.Background()); e != nil {
		t.Fatal(e)
	}
	scoped := filepath.Join(t.TempDir(), "scoped")
	since := time.Now().UTC().Add(-720 * time.Hour)
	if e = run(t.Context(), []string{"backup", "--data-dir", root, "--out", scoped, "--database", "test", "--since", since.Format(time.RFC3339Nano)}, &bytes.Buffer{}); e != nil {
		t.Fatal(e)
	}
	for _, command := range []string{"inspect", "verify"} {
		if e = run(t.Context(), []string{"backup", command, scoped}, &bytes.Buffer{}); e != nil {
			t.Fatalf("%s: %v", command, e)
		}
	}
	info, e := etsdb.InspectBackup(t.Context(), scoped)
	if e != nil || info.Database != "test" || info.TotalBytes <= 0 {
		t.Fatalf("unexpected scoped backup: %v, %v", info, e)
	}
	target := filepath.Join(t.TempDir(), "existing")
	store, e := etsdb.Create(target, etsdb.Options{})
	if e != nil {
		t.Fatal(e)
	}
	if e = store.Close(t.Context()); e != nil {
		t.Fatal(e)
	}
	if e = run(t.Context(), []string{"restore", "--from", scoped, "--data-dir", target, "--database", "restored_test"}, &bytes.Buffer{}); e != nil {
		t.Fatal(e)
	}
	if e = run(t.Context(), []string{"restore", "--from", scoped, "--data-dir", target, "--database", "restored_unlimited", "--unlimited"}, &bytes.Buffer{}); e != nil {
		t.Fatal(e)
	}
	store, e = etsdb.Open(target, etsdb.Options{})
	if e != nil {
		t.Fatal(e)
	}
	defer store.Close(t.Context())
	if _, e = store.Database(t.Context(), "restored_test"); e != nil {
		t.Fatal(e)
	}
	if _, e = store.Database(t.Context(), "restored_unlimited"); e != nil {
		t.Fatal(e)
	}
}
func TestCommandValidation(t *testing.T) {
	for _, args := range [][]string{
		{"backup", "--data-dir", "x", "--out", "y"},
		{"restore", "--from", "x", "--data-dir", "y"},
	} {
		if err := run(t.Context(), args, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "--database") {
			t.Fatalf("%v: expected required database error, got %v", args, err)
		}
	}
	for _, args := range [][]string{nil, {"unknown"}, {"backup"}, {"restore"}, {"backup", "inspect"}, {"backup", "--data-dir", "x", "--out", "y", "--last", "720h", "--since", "2026-01-01T00:00:00Z"}, {"backup", "--data-dir", "x", "--out", "y", "--last", "0h"}, {"backup", "--data-dir", "x", "--out", "y", "--since", "invalid"}} {
		if e := run(t.Context(), args, &bytes.Buffer{}); e == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}
