package main

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/identity"
)

func TestAuthCommandsPersistAndRecover(t *testing.T) {
	root := filepath.Join(t.TempDir(), "store")
	var out bytes.Buffer
	if err := run(t.Context(), []string{"auth", "init", "--data-dir", root, "--name", "studio-admin"}, &out); err != nil {
		t.Fatal(err)
	}
	secret := ""
	for _, line := range strings.Split(out.String(), "\n") {
		if strings.HasPrefix(line, "Token:") {
			secret = strings.TrimSpace(strings.TrimPrefix(line, "Token:"))
		}
	}
	if secret == "" {
		t.Fatal("missing initial credential")
	}
	out.Reset()
	if err := run(t.Context(), []string{"auth", "status", "--data-dir", root}, &out); err != nil || !strings.Contains(out.String(), "true") {
		t.Fatal(out.String(), err)
	}
	if err := run(t.Context(), []string{"auth", "init", "--data-dir", root}, io.Discard); err == nil {
		t.Fatal("initialized twice")
	}
	out.Reset()
	if err := run(t.Context(), []string{"auth", "recover-admin", "--data-dir", root}, &out); err != nil {
		t.Fatal(err)
	}
	store, err := etsdb.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	manager, _ := identity.Open(store)
	if subject, err := manager.Authenticate(t.Context(), secret); err != nil || subject.User.Name != "studio-admin" {
		t.Fatal(subject, err)
	}
	users, err := manager.Users(t.Context())
	if err != nil || len(users) != 2 {
		t.Fatal(users, err)
	}
}
