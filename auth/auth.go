// Package auth provides optional Store-backed user and Token management.
// Applications retain responsibility for their network listeners and TLS.
package auth

import (
	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/identity"
)

type (
	Manager = identity.Manager
	User    = identity.User
	Grant   = identity.Grant
	Token   = identity.Token
	Subject = identity.Subject
	Update  = identity.Update
)

var (
	ErrUnauthorized = identity.ErrUnauthorized
	ErrForbidden    = identity.ErrForbidden
	ErrConflict     = identity.ErrConflict
	ErrLastAdmin    = identity.ErrLastAdmin
	ErrCorrupt      = identity.ErrCorrupt
)

// Open accesses identities through the Store's active generation; it opens no
// additional database and does not initialize or enable authentication.
func Open(store etsdb.Store) (*Manager, error) { return identity.Open(store) }

// GenerateToken returns a fresh bearer credential and its SHA-256 hex digest.
func GenerateToken() (secret, hash string, err error) { return identity.GenerateToken() }
