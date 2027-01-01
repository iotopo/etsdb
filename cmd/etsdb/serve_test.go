package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/identity"
)

type serveOutput chan string

func (out serveOutput) Write(p []byte) (int, error) {
	out <- string(p)
	return len(p), nil
}

func TestServeLifecycle(t *testing.T) {
	t.Run("authenticated", func(t *testing.T) { testServeLifecycle(t, true) })
	t.Run("default anonymous", func(t *testing.T) { testServeLifecycle(t, false) })
}

func testServeLifecycle(t *testing.T, authenticated bool) {
	root := filepath.Join(t.TempDir(), "store")
	var secret string
	ctx, cancel := context.WithCancel(t.Context())
	out := make(serveOutput, 1)
	done := make(chan error, 1)
	args := []string{"serve", "--data-dir", root, "--addr", "127.0.0.1:0"}
	staging := filepath.Join(t.TempDir(), "staging")
	args = append(args, "--staging-dir", staging)
	if authenticated {
		store, err := etsdb.Create(root, etsdb.Options{})
		if err != nil {
			t.Fatal(err)
		}
		manager, err := identity.Open(store)
		if err != nil {
			t.Fatal(err)
		}
		secret = "configured-studio-admin-token-for-tests"
		_, _, err = manager.Initialize(t.Context(), "studio-admin", secret)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	go func() {
		done <- run(ctx, args, out)
	}()
	var finished bool
	t.Cleanup(func() {
		cancel()
		if !finished {
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(10 * time.Second):
				t.Error("serve did not stop")
			}
		}
	})
	var baseURL string
	select {
	case line := <-out:
		baseURL = strings.TrimSpace(strings.TrimPrefix(line, "ETSDB listening on "))
	case err := <-done:
		finished = true
		t.Fatalf("serve exited before startup: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not start")
	}
	client := &http.Client{Timeout: 5 * time.Second}
	if info, err := os.Stat(staging); err != nil || !info.IsDir() {
		t.Fatalf("configured staging directory was not created: %v", err)
	}
	request := func(method, path, body string, status int) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, baseURL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if authenticated {
			req.Header.Set("Authorization", "Bearer "+secret)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		data, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != status {
			t.Fatalf("%s %s: %d %s", method, path, resp.StatusCode, data)
		}
	}
	defer client.CloseIdleConnections()
	if authenticated {
		resp, err := client.Get(baseURL + "health")
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatal("initialized Store must require credentials")
		}
	}
	request("GET", "health", "", http.StatusOK)
	request("POST", "databases", `{"name":"factory","precision":"ms"}`, http.StatusCreated)
	cancel()
	select {
	case err := <-done:
		finished = true
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop")
	}
	// Reopening verifies that shutdown released the Store lock and persisted data.
	store, err := etsdb.Open(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	if _, err := store.Database(t.Context(), "factory"); err != nil {
		t.Fatal(err)
	}
	if resp, err := client.Get(baseURL + "health"); err == nil {
		resp.Body.Close()
		t.Fatal("HTTP listener still accepts requests after shutdown")
	}
}

func TestServeValidation(t *testing.T) {
	for _, args := range [][]string{
		{"--data-dir", ""}, {"--addr", ""}, {"--shutdown-timeout", "0s"},
		{"--shutdown-timeout", "-1s"}, {"unexpected"}, {"--unknown"},
	} {
		if err := run(t.Context(), append([]string{"serve"}, args...), io.Discard); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
	var help bytes.Buffer
	if err := run(t.Context(), []string{"serve", "--help"}, &help); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(help.String(), "-data-dir") || !strings.Contains(help.String(), "-staging-dir") {
		t.Fatalf("missing help: %s", help.String())
	}
}

func TestServeStartupFailures(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if err := run(t.Context(), []string{"serve", "--addr", listener.Addr().String()}, io.Discard); err == nil || !strings.Contains(err.Error(), "listen:") {
		t.Fatal("expected occupied port error")
	}
	root := filepath.Join(t.TempDir(), "store")
	store, err := etsdb.Create(root, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	if err := run(t.Context(), []string{"serve", "--data-dir", root, "--addr", "127.0.0.1:0"}, io.Discard); err == nil || !strings.Contains(err.Error(), "open Store:") {
		t.Fatal("expected locked Store error")
	}
}
