// Package identity implements optional Store-backed users and role grants.
package identity

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
)

var (
	ErrUnauthorized = errors.New("invalid credentials")
	ErrForbidden    = errors.New("permission denied")
	ErrConflict     = errors.New("identity changed; refresh and retry")
	ErrLastAdmin    = errors.New("operation would remove the last administrator credential")
	ErrCorrupt      = errors.New("invalid identity metadata")
)

type Grant struct {
	Role     string `json:"role"`
	Database string `json:"database,omitempty"`
}
type User struct {
	ID          string    `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	Disabled    bool      `json:"disabled"`
	Grants      []Grant   `json:"grants"`
	Version     uint64    `json:"version"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}
type Token struct {
	ID        string     `json:"id"`
	UserID    string     `json:"user_id"`
	Name      string     `json:"name"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at"`
	RevokedAt *time.Time `json:"revoked_at"`
}
type tokenRecord struct {
	Token
	Hash string `json:"hash"`
}
type Event struct {
	Time    time.Time `json:"time"`
	Actor   string    `json:"actor"`
	TokenID string    `json:"token_id,omitempty"`
	Action  string    `json:"action"`
	Target  string    `json:"target"`
}
type document struct {
	Format   int                    `json:"format"`
	Revision uint64                 `json:"revision"`
	Users    map[string]User        `json:"users"`
	Tokens   map[string]tokenRecord `json:"tokens"`
	Events   []Event                `json:"events"`
}
type Subject struct {
	User  User  `json:"user"`
	Token Token `json:"token"`
	hash  string
}
type Update struct {
	Version     uint64   `json:"version"`
	Name        *string  `json:"name,omitempty"`
	Description *string  `json:"description,omitempty"`
	Disabled    *bool    `json:"disabled,omitempty"`
	Grants      *[]Grant `json:"grants,omitempty"`
}
type Manager struct{ store *engine.Store }

func Open(store etsdb.Store) (*Manager, error) {
	s, ok := store.(*engine.Store)
	if !ok || s == nil {
		return nil, invalid("a Store opened by ETSDB is required")
	}
	return &Manager{store: s}, nil
}
func invalid(message string) error { return fmt.Errorf("%w: %s", etsdb.ErrInvalidArgument, message) }
func validName(name string) bool {
	if strings.TrimSpace(name) != name || len(name) == 0 || len(name) > 128 {
		return false
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

var roleActions = map[string][]string{
	"db_admin": {"database.read", "database.create", "database.configure", "database.drop", "database.stats", "database.backup", "database.restore", "data.read", "data.write", "data.delete", "maintenance.truncate", "maintenance.compact"},
	"reader":   {"database.read", "data.read"},
	"writer":   {"database.read", "data.write"},
	"operator": {"database.read", "database.stats", "database.backup", "maintenance.compact"},
}

func ValidateGrants(grants []Grant) error {
	if len(grants) == 0 || len(grants) > 256 {
		return invalid("1 to 256 grants are required")
	}
	for _, g := range grants {
		if g.Role == "admin" {
			if g.Database != "" {
				return invalid("admin must not specify a database")
			}
			continue
		}
		if _, ok := roleActions[g.Role]; !ok {
			return invalid("unknown role")
		}
		if strings.TrimSpace(g.Database) == "" || len(g.Database) > 255 || g.Database == "*" {
			return invalid("database roles require an explicit database")
		}
	}
	return nil
}
func (u User) Allowed(action, database string) bool {
	if u.Disabled {
		return false
	}
	for _, g := range u.Grants {
		if g.Role == "admin" {
			return true
		}
		if database == "" && (action == "health.read" || action == "database.list") {
			return true
		}
		if database == "" || database != g.Database {
			continue
		}
		for _, a := range roleActions[g.Role] {
			if a == action {
				return true
			}
		}
	}
	return false
}
func Hash(secret string) string { h := sha256.Sum256([]byte(secret)); return hex.EncodeToString(h[:]) }
func GenerateToken() (string, string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", "", err
	}
	secret := "etsdb_" + base64.RawURLEncoding.EncodeToString(b[:])
	return secret, Hash(secret), nil
}
func newID(prefix string) string {
	var b [16]byte
	rand.Read(b[:])
	return prefix + hex.EncodeToString(b[:])
}
func decode(data []byte) (*document, error) {
	if len(data) == 0 {
		return nil, nil
	}
	var d document
	if json.Unmarshal(data, &d) != nil || d.Format != 1 || d.Revision == 0 || d.Users == nil || d.Tokens == nil {
		return nil, ErrCorrupt
	}
	names := map[string]bool{}
	for id, u := range d.Users {
		if id != u.ID || !validName(u.Name) || u.Version == 0 || names[u.Name] || ValidateGrants(u.Grants) != nil {
			return nil, ErrCorrupt
		}
		names[u.Name] = true
	}
	for hash, t := range d.Tokens {
		b, err := hex.DecodeString(hash)
		if err != nil || len(b) != 32 || hash != t.Hash || d.Users[t.UserID].ID == "" || t.ID == "" {
			return nil, ErrCorrupt
		}
	}
	return &d, nil
}
func (m *Manager) read(ctx context.Context) (*document, error) {
	data, err := engine.AuthMetadata(ctx, m.store)
	if err != nil {
		return nil, err
	}
	return decode(data)
}
func (m *Manager) Required(ctx context.Context) (bool, error) {
	d, err := m.read(ctx)
	return d != nil, err
}
func active(t tokenRecord, now time.Time) bool {
	return t.RevokedAt == nil && (t.ExpiresAt == nil || now.Before(*t.ExpiresAt))
}
func authenticate(d *document, hash string) (*Subject, error) {
	if d == nil {
		return nil, ErrUnauthorized
	}
	t, ok := d.Tokens[hash]
	if !ok || !active(t, time.Now()) {
		return nil, ErrUnauthorized
	}
	u, ok := d.Users[t.UserID]
	if !ok || u.Disabled {
		return nil, ErrUnauthorized
	}
	return &Subject{User: u, Token: t.Token, hash: hash}, nil
}

// Authenticate reads the mode, credential and user from one current snapshot.
// A nil subject with no error means an uninitialized, anonymous Store.
func (m *Manager) Authenticate(ctx context.Context, secret string) (*Subject, error) {
	d, err := m.read(ctx)
	if err != nil || d == nil {
		return nil, err
	}
	return authenticate(d, Hash(secret))
}
func hasAdmin(d *document) bool {
	for _, t := range d.Tokens {
		if active(t, time.Now()) && d.Users[t.UserID].Allowed("auth.users.manage", "") {
			return true
		}
	}
	return false
}
func (m *Manager) change(ctx context.Context, actor *Subject, local bool, action, target string, fn func(*document) error) error {
	return engine.UpdateAuthMetadata(ctx, m.store, func(data []byte) ([]byte, error) {
		d, err := decode(data)
		if err != nil {
			return nil, err
		}
		if !local {
			if actor == nil {
				return nil, ErrUnauthorized
			}
			current, err := authenticate(d, actor.hash)
			if err != nil {
				return nil, err
			}
			if !current.User.Allowed(action, "") {
				return nil, ErrForbidden
			}
		}
		if d == nil {
			d = &document{Format: 1, Users: map[string]User{}, Tokens: map[string]tokenRecord{}}
		}
		if err := fn(d); err != nil {
			return nil, err
		}
		if !hasAdmin(d) {
			return nil, ErrLastAdmin
		}
		d.Revision++
		event := Event{Time: time.Now().UTC(), Actor: "local", Action: action, Target: target}
		if actor != nil {
			event.Actor = actor.User.ID
			event.TokenID = actor.Token.ID
		}
		d.Events = append(d.Events, event)
		if len(d.Events) > 1024 {
			d.Events = d.Events[len(d.Events)-1024:]
		}
		return json.Marshal(d)
	})
}

// Initialize creates the first administrator using the caller's plaintext Token.
// Only its SHA-256 digest is persisted. The Token must contain 1 to 4096 visible
// ASCII characters without whitespace; it is hashed exactly as supplied.
func (m *Manager) Initialize(ctx context.Context, name, secret string) (User, Token, error) {
	var user User
	var token Token
	err := m.change(ctx, nil, true, "auth.initialize", name, func(d *document) error {
		if d.Revision != 0 {
			return etsdb.ErrAlreadyExists
		}
		if !validName(name) {
			return invalid("invalid user name")
		}
		if len(secret) == 0 || len(secret) > 4096 {
			return invalid("token must contain 1 to 4096 visible ASCII characters without whitespace")
		}
		for i := 0; i < len(secret); i++ {
			if secret[i] < 0x21 || secret[i] > 0x7e {
				return invalid("token must contain 1 to 4096 visible ASCII characters without whitespace")
			}
		}
		hash := Hash(secret)
		now := time.Now().UTC()
		user = User{ID: newID("user_"), Name: name, Grants: []Grant{{Role: "admin"}}, Version: 1, CreatedAt: now, UpdatedAt: now}
		token = Token{ID: newID("token_"), UserID: user.ID, Name: "initial", CreatedAt: now}
		d.Users[user.ID] = user
		d.Tokens[hash] = tokenRecord{token, hash}
		return nil
	})
	if err != nil {
		return User{}, Token{}, err
	}
	return user, token, nil
}
func (m *Manager) Recover(ctx context.Context) (User, Token, string, error) {
	secret, hash, err := GenerateToken()
	if err != nil {
		return User{}, Token{}, "", err
	}
	var user User
	var token Token
	err = m.change(ctx, nil, true, "auth.recover", "", func(d *document) error {
		if d.Revision == 0 {
			return invalid("initialize authentication first")
		}
		now := time.Now().UTC()
		id := newID("user_")
		user = User{ID: id, Name: "recovery-" + strings.TrimPrefix(id, "user_"), Grants: []Grant{{Role: "admin"}}, Version: 1, CreatedAt: now, UpdatedAt: now}
		token = Token{ID: newID("token_"), UserID: id, Name: "recovery", CreatedAt: now}
		d.Users[id] = user
		d.Tokens[hash] = tokenRecord{token, hash}
		return nil
	})
	if err != nil {
		secret = ""
	}
	return user, token, secret, err
}
func (m *Manager) Users(ctx context.Context) ([]User, error) {
	d, err := m.read(ctx)
	if err != nil {
		return nil, err
	}
	out := []User{}
	if d != nil {
		for _, u := range d.Users {
			out = append(out, u)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
func (m *Manager) CreateUser(ctx context.Context, actor *Subject, name, description string, grants []Grant) (User, error) {
	var user User
	err := m.change(ctx, actor, false, "auth.users.manage", name, func(d *document) error {
		if !validName(name) || len(description) > 2048 {
			return invalid("invalid name or description")
		}
		if err := ValidateGrants(grants); err != nil {
			return err
		}
		for _, u := range d.Users {
			if u.Name == name {
				return etsdb.ErrAlreadyExists
			}
		}
		now := time.Now().UTC()
		user = User{ID: newID("user_"), Name: name, Description: description, Grants: grants, Version: 1, CreatedAt: now, UpdatedAt: now}
		d.Users[user.ID] = user
		return nil
	})
	return user, err
}
func (m *Manager) UpdateUser(ctx context.Context, actor *Subject, id string, update Update) (User, error) {
	var result User
	err := m.change(ctx, actor, false, "auth.users.manage", id, func(d *document) error {
		u, ok := d.Users[id]
		if !ok {
			return etsdb.ErrNotExist
		}
		if update.Version != u.Version {
			return ErrConflict
		}
		if update.Name != nil {
			if !validName(*update.Name) {
				return invalid("invalid user name")
			}
			for uid, other := range d.Users {
				if uid != id && other.Name == *update.Name {
					return etsdb.ErrAlreadyExists
				}
			}
			u.Name = *update.Name
		}
		if update.Description != nil {
			if len(*update.Description) > 2048 {
				return invalid("description too long")
			}
			u.Description = *update.Description
		}
		if update.Disabled != nil {
			u.Disabled = *update.Disabled
		}
		if update.Grants != nil {
			if err := ValidateGrants(*update.Grants); err != nil {
				return err
			}
			u.Grants = *update.Grants
		}
		u.Version++
		u.UpdatedAt = time.Now().UTC()
		d.Users[id] = u
		result = u
		return nil
	})
	return result, err
}
func (m *Manager) DeleteUser(ctx context.Context, actor *Subject, id string, version uint64) error {
	return m.change(ctx, actor, false, "auth.users.manage", id, func(d *document) error {
		u, ok := d.Users[id]
		if !ok {
			return etsdb.ErrNotExist
		}
		if u.Version != version {
			return ErrConflict
		}
		delete(d.Users, id)
		for hash, t := range d.Tokens {
			if t.UserID == id {
				delete(d.Tokens, hash)
			}
		}
		return nil
	})
}
func (m *Manager) Tokens(ctx context.Context, user string) ([]Token, error) {
	d, err := m.read(ctx)
	if err != nil {
		return nil, err
	}
	if d == nil || d.Users[user].ID == "" {
		return nil, etsdb.ErrNotExist
	}
	out := []Token{}
	for _, t := range d.Tokens {
		if t.UserID == user {
			out = append(out, t.Token)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
func (m *Manager) CreateToken(ctx context.Context, actor *Subject, user, name string, expires *time.Time) (Token, string, error) {
	secret, hash, err := GenerateToken()
	if err != nil {
		return Token{}, "", err
	}
	var token Token
	err = m.change(ctx, actor, false, "auth.tokens.manage", user, func(d *document) error {
		if d.Users[user].ID == "" {
			return etsdb.ErrNotExist
		}
		if !validName(name) {
			return invalid("invalid token name")
		}
		if expires != nil && !time.Now().Before(*expires) {
			return invalid("expiry must be in the future")
		}
		for _, t := range d.Tokens {
			if t.UserID == user && t.Name == name && t.RevokedAt == nil {
				return etsdb.ErrAlreadyExists
			}
		}
		token = Token{ID: newID("token_"), UserID: user, Name: name, CreatedAt: time.Now().UTC(), ExpiresAt: expires}
		d.Tokens[hash] = tokenRecord{token, hash}
		return nil
	})
	if err != nil {
		secret = ""
	}
	return token, secret, err
}
func (m *Manager) RevokeToken(ctx context.Context, actor *Subject, user, id string) error {
	return m.change(ctx, actor, false, "auth.tokens.manage", id, func(d *document) error {
		for hash, t := range d.Tokens {
			if t.ID == id && t.UserID == user {
				now := time.Now().UTC()
				t.RevokedAt = &now
				d.Tokens[hash] = t
				return nil
			}
		}
		return etsdb.ErrNotExist
	})
}
