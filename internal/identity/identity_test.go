package identity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

func testManager(t *testing.T) (etsdb.Store, *Manager) {
	t.Helper()
	s, err := etsdb.Create(filepath.Join(t.TempDir(), "store"), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	m, err := Open(s)
	if err != nil {
		t.Fatal(err)
	}
	return s, m
}
func initialized(t *testing.T, m *Manager) (User, Token, string, *Subject) {
	t.Helper()
	secret := "configured-admin-token-for-tests"
	u, token, err := m.Initialize(t.Context(), "admin", secret)
	if err != nil {
		t.Fatal(err)
	}
	actor, err := m.Authenticate(t.Context(), secret)
	if err != nil {
		t.Fatal(err)
	}
	return u, token, secret, actor
}
func TestInitializeWithPlaintextToken(t *testing.T) {
	store, m := testManager(t)
	secret := "Caller.Configured-Token_123+/="
	user, token, err := m.Initialize(t.Context(), "admin", secret)
	if err != nil {
		t.Fatal(err)
	}
	subject, err := m.Authenticate(t.Context(), secret)
	if err != nil || subject == nil || subject.User.ID != user.ID || subject.Token.ID != token.ID || !subject.User.Allowed("auth.users.manage", "") {
		t.Fatal("supplied Token did not authenticate the administrator", err)
	}
	for _, other := range []string{Hash(secret), strings.ToLower(secret), secret + " "} {
		if _, err := m.Authenticate(t.Context(), other); !errors.Is(err, ErrUnauthorized) {
			t.Fatal("accepted a different credential", err)
		}
	}
	data, err := engine.AuthMetadata(t.Context(), store.(*engine.Store))
	if err != nil || bytes.Contains(data, []byte(secret)) || !bytes.Contains(data, []byte(Hash(secret))) {
		t.Fatal("expected only the Token digest to be persisted", err)
	}
	if _, _, err := m.Initialize(t.Context(), "another", "replacement-token"); !errors.Is(err, etsdb.ErrAlreadyExists) {
		t.Fatal(err)
	}
	if _, err := m.Authenticate(t.Context(), secret); err != nil {
		t.Fatal("repeat initialization changed the original credential", err)
	}
	if _, err := m.Authenticate(t.Context(), "replacement-token"); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("repeat initialization registered a credential", err)
	}
}

func TestInitializeRejectsInvalidToken(t *testing.T) {
	_, m := testManager(t)
	for i, secret := range []string{"", " ", " leading", "trailing ", "inner space", "tab\tvalue", "line\nbreak", "null\x00value", "del\x7fvalue", "nonascii-中文", strings.Repeat("x", 4097)} {
		user, token, err := m.Initialize(t.Context(), "admin", secret)
		if !errors.Is(err, etsdb.ErrInvalidArgument) || user.ID != "" || token.ID != "" {
			t.Fatalf("case %d: expected validation error and empty metadata", i)
		}
		if strings.TrimSpace(secret) != "" && strings.Contains(err.Error(), secret) {
			t.Fatalf("case %d: error exposed the supplied Token", i)
		}
		if required, err := m.Required(t.Context()); err != nil || required {
			t.Fatalf("case %d: invalid Token changed initialization state: %v", i, err)
		}
	}
	if _, _, err := m.Initialize(t.Context(), "admin", strings.Repeat("x", 4096)); err != nil {
		t.Fatal("maximum length Token rejected", err)
	}
}

func TestIdentityLifecycleAndRevocation(t *testing.T) {
	store, m := testManager(t)
	if required, err := m.Required(t.Context()); err != nil || required {
		t.Fatal(required, err)
	}
	if subject, err := m.Authenticate(t.Context(), ""); subject != nil || err != nil {
		t.Fatal(subject, err)
	}
	_, _, adminSecret, actor := initialized(t, m)
	if _, _, err := m.Initialize(t.Context(), "another", "replacement-admin-token"); !errors.Is(err, etsdb.ErrAlreadyExists) {
		t.Fatal(err)
	}
	u, err := m.CreateUser(t.Context(), actor, "collector", "", []Grant{{Role: "reader", Database: "factory"}})
	if err != nil {
		t.Fatal(err)
	}
	_, secret, err := m.CreateToken(t.Context(), actor, u.ID, "app", nil)
	if err != nil {
		t.Fatal(err)
	}
	subject, err := m.Authenticate(t.Context(), secret)
	if err != nil || !subject.User.Allowed("data.read", "factory") || subject.User.Allowed("data.read", "private") {
		t.Fatal(subject, err)
	}
	grants := []Grant{{Role: "writer", Database: "factory"}}
	updated, err := m.UpdateUser(t.Context(), actor, u.ID, Update{Version: u.Version, Grants: &grants})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.UpdateUser(t.Context(), actor, u.ID, Update{Version: u.Version}); !errors.Is(err, ErrConflict) {
		t.Fatal(err)
	}
	subject, err = m.Authenticate(t.Context(), secret)
	if err != nil || subject.User.Allowed("data.read", "factory") || !subject.User.Allowed("data.write", "factory") {
		t.Fatal(subject, err)
	}
	disabled := true
	updated, err = m.UpdateUser(t.Context(), actor, u.ID, Update{Version: updated.Version, Disabled: &disabled})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.Authenticate(t.Context(), secret); !errors.Is(err, ErrUnauthorized) {
		t.Fatal(err)
	}
	disabled = false
	if _, err := m.UpdateUser(t.Context(), actor, u.ID, Update{Version: updated.Version, Disabled: &disabled}); err != nil {
		t.Fatal(err)
	}
	tokens, err := m.Tokens(t.Context(), u.ID)
	if err != nil || len(tokens) != 1 {
		t.Fatal(tokens, err)
	}
	if err := m.RevokeToken(t.Context(), actor, u.ID, tokens[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Authenticate(t.Context(), secret); !errors.Is(err, ErrUnauthorized) {
		t.Fatal(err)
	}
	data, err := engine.AuthMetadata(t.Context(), store.(*engine.Store))
	if err != nil || bytes.Contains(data, []byte(secret)) || bytes.Contains(data, []byte(adminSecret)) {
		t.Fatal("metadata contains a plaintext credential", err)
	}
}
func TestTokenExpiry(t *testing.T) {
	store, manager := testManager(t)
	user, _, _, actor := initialized(t, manager)
	past := time.Now().Add(-time.Hour)
	if _, _, err := manager.CreateToken(t.Context(), actor, user.ID, "expired", &past); !errors.Is(err, etsdb.ErrInvalidArgument) {
		t.Fatal("accepted expiry in the past", err)
	}
	future := time.Now().Add(time.Hour)
	_, secret, err := manager.CreateToken(t.Context(), actor, user.ID, "expiring", &future)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Authenticate(t.Context(), secret); err != nil {
		t.Fatal(err)
	}
	// Advance this credential's persisted expiry without waiting for wall time.
	if err := engine.UpdateAuthMetadata(t.Context(), store.(*engine.Store), func(data []byte) ([]byte, error) {
		doc, err := decode(data)
		if err != nil {
			return nil, err
		}
		record := doc.Tokens[Hash(secret)]
		record.ExpiresAt = &past
		doc.Tokens[Hash(secret)] = record
		return json.Marshal(doc)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.Authenticate(t.Context(), secret); !errors.Is(err, ErrUnauthorized) {
		t.Fatal("accepted expired credential", err)
	}
}

func TestLastAdminAndConcurrentChanges(t *testing.T) {
	_, m := testManager(t)
	u, token, _, actor := initialized(t, m)
	disabled := true
	if _, err := m.UpdateUser(t.Context(), actor, u.ID, Update{Version: u.Version, Disabled: &disabled}); !errors.Is(err, ErrLastAdmin) {
		t.Fatal(err)
	}
	if err := m.DeleteUser(t.Context(), actor, u.ID, u.Version); !errors.Is(err, ErrLastAdmin) {
		t.Fatal(err)
	}
	if err := m.RevokeToken(t.Context(), actor, u.ID, token.ID); !errors.Is(err, ErrLastAdmin) {
		t.Fatal(err)
	}
	other, err := m.CreateUser(t.Context(), actor, "other", "", []Grant{{Role: "admin"}})
	if err != nil {
		t.Fatal(err)
	}
	_, secret, err := m.CreateToken(t.Context(), actor, other.ID, "initial", nil)
	if err != nil {
		t.Fatal(err)
	}
	otherActor, err := m.Authenticate(t.Context(), secret)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for _, p := range []*Subject{actor, otherActor} {
		wg.Add(1)
		go func(p *Subject) {
			defer wg.Done()
			_, err := m.UpdateUser(t.Context(), p, p.User.ID, Update{Version: p.User.Version, Disabled: &disabled})
			results <- err
		}(p)
	}
	wg.Wait()
	close(results)
	success, blocked := 0, 0
	for err := range results {
		if err == nil {
			success++
		} else if errors.Is(err, ErrLastAdmin) {
			blocked++
		} else {
			t.Fatal(err)
		}
	}
	if success != 1 || blocked != 1 {
		t.Fatal(success, blocked)
	}
	_, _, recovered, err := m.Recover(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if p, err := m.Authenticate(t.Context(), recovered); err != nil || !p.User.Allowed("auth.users.manage", "") {
		t.Fatal(p, err)
	}
}
func TestIdentityBackupAndDatabaseRestore(t *testing.T) {
	store, m := testManager(t)
	_, _, secret, actor := initialized(t, m)
	db, err := store.CreateDatabase(t.Context(), "factory", etsdb.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	scoped := filepath.Join(t.TempDir(), "factory.bin")
	if _, err := db.Backup(t.Context(), scoped, etsdb.BackupOptions{}); err != nil {
		t.Fatal(err)
	}
	before, err := m.Users(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Restore(t.Context(), scoped, "restored", etsdb.RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	after, err := m.Users(t.Context())
	if err != nil || len(before) != len(after) {
		t.Fatal(after, err)
	}
	backup := filepath.Join(t.TempDir(), "backup")
	info, err := store.BackupStore(t.Context(), backup)
	if err != nil || info.StorageVersion != 9 {
		t.Fatal(info, err)
	}
	target := filepath.Join(t.TempDir(), "copy")
	if _, err := etsdb.Restore(t.Context(), backup, target); err != nil {
		t.Fatal(err)
	}
	copyStore, err := etsdb.Open(target, etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer copyStore.Close(context.Background())
	copied, _ := Open(copyStore)
	if p, err := copied.Authenticate(t.Context(), secret); err != nil || p.User.ID != actor.User.ID {
		t.Fatal(p, err)
	}
	// A database-only restore into a fresh Store does not import authentication.
	fresh, freshManager := testManager(t)
	if _, err := fresh.Restore(t.Context(), scoped, "factory", etsdb.RestoreOptions{}); err != nil {
		t.Fatal(err)
	}
	if required, err := freshManager.Required(t.Context()); err != nil || required {
		t.Fatal(required, err)
	}
}
func TestIdentityCorruptionDoesNotBecomeAnonymous(t *testing.T) {
	store, m := testManager(t)
	initialized(t, m)
	if err := engine.UpdateAuthMetadata(t.Context(), store.(*engine.Store), func([]byte) ([]byte, error) { return []byte("invalid"), nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := m.Authenticate(t.Context(), ""); !errors.Is(err, ErrCorrupt) {
		t.Fatal(err)
	}
}
