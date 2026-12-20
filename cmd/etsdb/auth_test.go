package main

import (
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/httpapi"
	"github.com/iotopo/etsdb/internal/identity"
)

func TestTokenGenerate(t *testing.T) {
	seen := make(map[string]bool)
	for range 2 {
		var out bytes.Buffer
		if err := run(t.Context(), []string{"token", "generate"}, &out); err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(strings.TrimSuffix(out.String(), "\n"), "\n")
		if len(lines) != 1 || !strings.HasSuffix(out.String(), "\n") {
			t.Fatal("expected a single Token line")
		}
		token := lines[0]
		if len(token) != 49 || !strings.HasPrefix(token, "etsdb_") || seen[token] {
			t.Fatal("invalid or repeated generated credential")
		}
		seen[token] = true
	}
	for _, args := range [][]string{{"token"}, {"token", "unknown"}, {"token", "generate", "extra"}} {
		if err := run(t.Context(), args, io.Discard); err == nil {
			t.Fatalf("accepted %v", args)
		}
	}
}

func TestRolePermissions(t *testing.T) {
	expected := map[string]map[string]bool{
		"reader":   {"database.read": true, "data.read": true},
		"writer":   {"database.read": true, "data.write": true},
		"operator": {"database.read": true, "database.stats": true, "database.backup": true, "maintenance.compact": true},
	}
	actions := []string{"database.read", "database.create", "database.configure", "database.drop", "database.stats", "database.backup", "database.restore", "data.read", "data.write", "data.delete", "maintenance.truncate", "maintenance.compact"}
	for _, role := range []string{"admin", "db_admin", "reader", "writer", "operator"} {
		t.Run(role, func(t *testing.T) {
			grant := identity.Grant{Role: role}
			if role != "admin" {
				grant.Database = "factory"
			}
			p := identity.User{Grants: []identity.Grant{grant}}
			for _, action := range actions {
				for _, db := range []string{"factory", "other", ""} {
					want := role == "admin" || (db == "factory" && (role == "db_admin" || expected[role][action]))
					if got := p.Allowed(action, db); got != want {
						t.Errorf("%s %s: allowed=%v want %v", action, db, got, want)
					}
				}
			}
			for _, action := range []string{"store.stats", "monitoring.read", "monitoring.configure", "unknown"} {
				if got := p.Allowed(action, ""); got != (role == "admin") {
					t.Errorf("unexpected instance permission %s", action)
				}
			}
		})
	}
}

func TestAuthHTTP(t *testing.T) {
	store, err := etsdb.Create(filepath.Join(t.TempDir(), "store"), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close(context.Background())
	manager, err := identity.Open(store)
	if err != nil {
		t.Fatal(err)
	}
	secret := "configured-admin-token-for-tests"
	_, _, err = manager.Initialize(t.Context(), "admin", secret)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := manager.Authenticate(t.Context(), secret)
	if err != nil {
		t.Fatal(err)
	}
	secrets := map[string]string{"admin": secret}
	future := time.Now().Add(time.Hour)
	for _, role := range []string{"db_admin", "reader", "writer", "operator", "disabled"} {
		grant := identity.Grant{Role: role, Database: "factory"}
		if role == "disabled" {
			grant.Role = "reader"
		}
		user, err := manager.CreateUser(t.Context(), actor, role, "", []identity.Grant{grant})
		if err != nil {
			t.Fatal(err)
		}
		_, tokenSecret, err := manager.CreateToken(t.Context(), actor, user.ID, "client", &future)
		if err != nil {
			t.Fatal(err)
		}
		secrets[role] = tokenSecret
		if role == "disabled" {
			disabled := true
			if _, err := manager.UpdateUser(t.Context(), actor, user.ID, identity.Update{Version: user.Version, Disabled: &disabled}); err != nil {
				t.Fatal(err)
			}
		}
	}
	for _, db := range []string{"factory", "private"} {
		if _, err := store.CreateDatabase(t.Context(), db, etsdb.DatabaseOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	handler, err := httpapi.NewHandler(store, httpapi.Options{UseBuiltinAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	request := func(token, method, path, body string, status int) string {
		t.Helper()
		req := httptest.NewRequest(method, httpapi.PathPrefix+path, strings.NewReader(body))
		if token != "" {
			credential := secrets[token]
			if credential == "" {
				credential = token
			}
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != status {
			t.Fatalf("%s %s %s: %d %s", token, method, path, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	for _, token := range []string{"", "invalid", "disabled"} {
		request(token, "GET", "health", "", 401)
	}
	for _, header := range []string{"Basic dGVzdDp0ZXN0", "Bearer", "Bearer admin extra"} {
		r := httptest.NewRequest("GET", httpapi.PathPrefix+"health", nil)
		r.Header.Set("Authorization", header)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 401 {
			t.Fatal("accepted malformed credentials")
		}
	}
	for _, role := range []string{"reader", "writer", "operator", "db_admin"} {
		request(role, "GET", "health", "", 200)
		body := request(role, "GET", "databases", "", 200)
		if strings.Contains(body, "private") || !strings.Contains(body, "factory") {
			t.Fatalf("incorrect filtered list: %s", body)
		}
		request(role, "GET", "databases/private", "", 403)
		request(role, "GET", "stats", "", 403)
		request(role, "PUT", "monitoring", "{}", 403)
	}
	request("reader", "POST", "databases/factory/write", `{"table":"telemetry","timestamp":"2026-12-20T08:00:00Z","fields":{"v":1}}`, 403)
	request("operator", "POST", "databases/factory/restore", "{}", 403)
	request("writer", "DELETE", "databases/factory", "", 403)
	request("reader", "POST", "databases", `{"name":"forbidden"}`, 403)
	request("db_admin", "POST", "databases", `{"name":"other"}`, 403)
	request("admin", "POST", "databases", `{"name":"created"}`, 201)
	request("writer", "POST", "databases/factory/write", `{"table":"telemetry","fields":{"v":1}}`, 204)
	request("reader", "GET", "databases/factory/tables/telemetry/schema", "", 200)
	request("writer", "GET", "databases/factory/tables/telemetry/schema", "", 403)
	request("writer", "POST", "databases/private/write", `{"table":"telemetry","fields":{"v":1}}`, 403)
	request("db_admin", "PATCH", "databases/factory", `{"retention":"720h"}`, 204)
	permissions := request("admin", "GET", "permissions", "", 200)
	if !strings.Contains(permissions, "monitoring.configure") {
		t.Fatal("missing Studio admin permissions")
	}
	permissions = request("db_admin", "GET", "permissions?database=factory&table=telemetry", "", 200)
	if !strings.Contains(permissions, "data.delete") {
		t.Fatal("missing db_admin permission")
	}
	permissions = request("reader", "GET", "permissions?database=private", "", 200)
	if strings.Contains(permissions, "database.read") {
		t.Fatal("leaked other database permissions")
	}
	request("db_admin", "DELETE", "databases/factory", "", 204)
}
