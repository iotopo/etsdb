package httpapi

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/engine"
	"github.com/iotopo/etsdb/internal/identity"
)

// PathPrefix is the fixed, versioned prefix for the native ETSDB API,
// including its trailing slash. Register the handler at this prefix.
const PathPrefix = "/etsdb/api/v1/"

// Options bounds the resources used by a handler. Zero selects the default.
// Hosts own TLS, concurrency limits and timeouts. Identity storage and
// authorization are host-controlled unless UseBuiltinAuth is selected.
type Options struct {
	// StagingDir is the root for HTTP backup/restore files and backup metadata.
	// A non-empty path is used directly and created if missing; relative paths
	// are resolved at construction. Empty uses the user cache, then os.TempDir.
	StagingDir string
	// UseBuiltinAuth enables Store-backed identities and user management.
	// It is mutually exclusive with Principal and Authorize. Zero preserves
	// host-controlled authentication and does not expose user management routes.
	UseBuiltinAuth        bool
	MaxRequestBytes       int64         // Default: 8 MiB, including trailing whitespace.
	MaxRestoreBytes       int64         // Default: 1 GiB, for native backup uploads.
	MaxJSONResponseBytes  int64         // Default: 32 MiB; does not limit NDJSON results.
	StreamChunkRows       int           // Default: 256 rows per NDJSON rows frame.
	BackupChainRetention  time.Duration // Default: 48 hours per chain member.
	MaxBackupScratchBytes int64         // Default: 8 GiB for an incremental backup index.
	// Principal authenticates the request and resolves its caller. Return ok=false
	// to reject invalid credentials. A nil callback allows anonymous requests.
	Principal func(*http.Request) (any, bool)
	// Authorize checks the requested action against the caller and resource.
	// Returning false rejects the request with 403.
	Authorize func(*http.Request, any, Permission) bool
}

// Permission identifies an HTTP operation and, when applicable, its target.
// Actions are stable lower-case names such as "database.read", "data.write",
// and "maintenance.compact".
type Permission struct {
	Action   string
	Database string
	Table    string
}

type storeHTTPHandler struct {
	stagingDir  string
	tableCursor cipher.AEAD
	backups     backupTasks
	uploads     restoreUploads
	compactions compactionTasks
	store       *engine.Store
	opts        Options
	mux         *http.ServeMux
	identity    *identity.Manager
}

type httpEndpoint func(http.ResponseWriter, *http.Request) error

// NewHandler constructs the native HTTP API without starting a server.
// Pass a Store opened by ETSDB. The Store must outlive the handler.
// Zero limits select the defaults. A nil Principal callback leaves
// requests unauthenticated unless UseBuiltinAuth is selected.
func NewHandler(s etsdb.Store, opts Options) (http.Handler, error) {
	if opts.UseBuiltinAuth && (opts.Principal != nil || opts.Authorize != nil) {
		return nil, invalidArgumentf("UseBuiltinAuth cannot be combined with Principal or Authorize")
	}
	if opts.MaxRequestBytes < 0 || opts.MaxRestoreBytes < 0 || opts.MaxJSONResponseBytes < 0 || opts.StreamChunkRows < 0 ||
		opts.BackupChainRetention < 0 || opts.MaxBackupScratchBytes < 0 {
		return nil, invalidArgumentf("HTTP limits must not be negative")
	}
	store, ok := s.(*engine.Store)
	if !ok || store == nil {
		return nil, invalidArgumentf("a Store opened by ETSDB is required")
	}
	if opts.MaxRequestBytes == 0 {
		opts.MaxRequestBytes = 8 << 20
	}
	if opts.MaxRestoreBytes == 0 {
		opts.MaxRestoreBytes = 1 << 30
	}
	if opts.MaxJSONResponseBytes == 0 {
		opts.MaxJSONResponseBytes = 32 << 20
	}
	if opts.StreamChunkRows == 0 {
		opts.StreamChunkRows = 256
	}
	if opts.BackupChainRetention == 0 {
		opts.BackupChainRetention = 48 * time.Hour
	}
	h := &storeHTTPHandler{store: store, opts: opts, mux: http.NewServeMux()}
	if opts.UseBuiltinAuth {
		var err error
		h.identity, err = identity.Open(s)
		if err != nil {
			return nil, err
		}
		if _, err = h.identity.Required(context.Background()); err != nil && !errors.Is(err, etsdb.ErrReplicaAccess) {
			return nil, err
		}
	}
	stagingDir, err := stagingRoot(opts.StagingDir)
	if err != nil {
		return nil, err
	}
	if err := cleanStaging(stagingDir); err != nil {
		return nil, err
	}
	h.stagingDir = stagingDir
	if opts.Authorize != nil || opts.UseBuiltinAuth {
		var key [32]byte
		rand.Read(key[:])
		block, err := aes.NewCipher(key[:])
		if err != nil {
			return nil, err
		}
		h.tableCursor, err = cipher.NewGCMWithRandomNonce(block)
		if err != nil {
			return nil, err
		}
	}
	h.route("health", map[string]httpEndpoint{"GET": h.health})
	h.route("capabilities", map[string]httpEndpoint{"GET": h.capabilities})
	if opts.UseBuiltinAuth {
		h.registerIdentityRoutes()
	}
	h.route("databases", map[string]httpEndpoint{"GET": h.listDatabases, "POST": h.createDatabase})
	db := "databases/{database}"
	h.route(db, map[string]httpEndpoint{"GET": h.getDatabase, "PATCH": h.patchDatabase, "DELETE": h.dropDatabase})
	h.route(db+"/write", map[string]httpEndpoint{"POST": h.write})
	h.route(db+"/write/batch", map[string]httpEndpoint{"POST": h.writeBatch})
	h.route(db+"/query", map[string]httpEndpoint{"POST": h.query})
	h.route(db+"/count", map[string]httpEndpoint{"POST": h.count})
	h.route(db+"/delete", map[string]httpEndpoint{"POST": h.deleteSamples})
	h.route(db+"/tables", map[string]httpEndpoint{"GET": h.listTables})
	h.route(db+"/tables/{table}", map[string]httpEndpoint{"GET": h.latest, "DELETE": h.dropTable})
	h.route(db+"/tables/{table}/history", map[string]httpEndpoint{"GET": h.history})
	h.route(db+"/tables/{table}/schema", map[string]httpEndpoint{"GET": h.schema})
	h.route("stats", map[string]httpEndpoint{"GET": h.storeStats})
	h.route("monitoring", map[string]httpEndpoint{"GET": h.getMonitoring, "PUT": h.putMonitoring})
	h.route("permissions", map[string]httpEndpoint{"GET": h.permissions})
	h.route(db+"/stats", map[string]httpEndpoint{"GET": h.databaseStats})
	h.route(db+"/truncate", map[string]httpEndpoint{"POST": h.truncate})
	h.route(db+"/compact", map[string]httpEndpoint{"POST": h.compact})
	h.route(db+"/compact/{task}", map[string]httpEndpoint{"GET": h.compactStatus})
	h.route(db+"/backup", map[string]httpEndpoint{"GET": h.backup})
	h.route(db+"/backups", map[string]httpEndpoint{"GET": h.listBackups, "POST": h.startBackup})
	h.route(db+"/backups/{backup_id}", map[string]httpEndpoint{"GET": h.backupStatus})
	h.route(db+"/backups/{backup_id}/file", map[string]httpEndpoint{"GET": h.backupFile, "HEAD": h.backupFile})
	h.route(db+"/restore", map[string]httpEndpoint{"POST": h.restore})
	h.route(db+"/restore/uploads", map[string]httpEndpoint{"POST": h.startRestoreUpload})
	h.route(db+"/restore/uploads/{upload_id}", map[string]httpEndpoint{"HEAD": h.withRestoreUpload(restoreUploadStatus), "PATCH": h.withRestoreUpload(appendRestoreUpload), "DELETE": h.withRestoreUpload(h.cancelRestoreUpload)})
	h.route(db+"/restore/uploads/{upload_id}/complete", map[string]httpEndpoint{"POST": h.withRestoreUpload(h.finishRestoreUpload)})
	if err := h.recoverBackups(); err != nil {
		return nil, err
	}
	return h, nil
}

func (h *storeHTTPHandler) route(path string, methods map[string]httpEndpoint) {
	allowed := make([]string, 0, len(methods))
	for method := range methods {
		allowed = append(allowed, method)
	}
	slices.Sort(allowed)
	h.mux.HandleFunc(PathPrefix+path, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(path, "auth/") {
			w.Header().Set("Cache-Control", "no-store")
		}
		fn := methods[r.Method]
		if fn == nil {
			w.Header().Set("Allow", strings.Join(allowed, ", "))
			httpWriteAPIError(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed")
			return
		}
		permission := httpPermission(r, PathPrefix+path)
		if permission.Action != "" && !h.allowed(r, permission) {
			httpWriteError(w, errHTTPForbidden)
			return
		}
		if err := fn(w, r); err != nil {
			httpWriteError(w, err)
		}
	})
}

func (h *storeHTTPHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var principal any
	authenticated := true
	if h.identity != nil {
		var secret string
		headers := r.Header.Values("Authorization")
		if len(headers) == 1 {
			fields := strings.Fields(headers[0])
			if len(fields) == 2 && strings.EqualFold(fields[0], "Bearer") {
				secret = fields[1]
			}
		}
		subject, err := h.identity.Authenticate(r.Context(), secret)
		if err != nil {
			w.Header().Set("Cache-Control", "no-store")
			if errors.Is(err, identity.ErrUnauthorized) {
				w.Header().Set("WWW-Authenticate", "Bearer")
				httpWriteAPIError(w, 401, "unauthorized", "valid Bearer token required")
			} else {
				httpWriteAPIError(w, 503, "unavailable", "identity service unavailable")
			}
			return
		}
		if subject != nil {
			principal = subject
		}
	}
	if h.opts.Principal != nil {
		principal, authenticated = h.opts.Principal(r)
	}
	if !authenticated {
		httpWriteAuthenticationRequired(w)
		return
	}
	_, pattern := h.mux.Handler(r)
	if pattern == "" {
		httpWriteAPIError(w, http.StatusNotFound, "not_found", "endpoint not found")
		return
	}
	r = r.WithContext(context.WithValue(r.Context(), principalContextKey{}, principal))
	h.mux.ServeHTTP(w, r)
}

type principalContextKey struct{}

func requestPrincipal(r *http.Request) any { return r.Context().Value(principalContextKey{}) }

var errHTTPForbidden = errors.New("permission denied")

func (h *storeHTTPHandler) allowed(r *http.Request, p Permission) bool {
	if h.identity != nil {
		subject, _ := requestPrincipal(r).(*identity.Subject)
		if strings.HasPrefix(p.Action, "auth.") {
			return subject != nil && (p.Action == "auth.self.read" || subject.User.Allowed(p.Action, p.Database))
		}
		return subject == nil || subject.User.Allowed(p.Action, p.Database)
	}
	return h.opts.Authorize == nil || h.opts.Authorize(r, requestPrincipal(r), p)
}

func (h *storeHTTPHandler) requireTable(r *http.Request, action, table string) error {
	if !h.allowed(r, Permission{Action: action, Database: r.PathValue("database"), Table: table}) {
		return errHTTPForbidden
	}
	return nil
}

func httpPermission(r *http.Request, pattern string) Permission {
	p := Permission{Database: r.PathValue("database"), Table: r.PathValue("table")}
	switch {
	case pattern == PathPrefix+"capabilities":
	case pattern == PathPrefix+"auth/initialize":
		// Initialization atomically rejects an already initialized Store.
	case pattern == PathPrefix+"auth/me":
		p.Action = "auth.self.read"
	case strings.HasSuffix(pattern, "/tokens"), strings.HasSuffix(pattern, "/tokens/{token}"):
		p.Action = "auth.tokens.manage"
	case strings.HasPrefix(pattern, PathPrefix+"auth/users"):
		p.Action = "auth.users.manage"
		if r.Method == http.MethodGet {
			p.Action = "auth.users.read"
		}
	case pattern == PathPrefix+"permissions":
		// The result is derived from the caller's own policy.
	case pattern == PathPrefix+"stats":
		p.Action = "store.stats"
	case pattern == PathPrefix+"monitoring":
		p.Action = "monitoring.read"
		if r.Method == http.MethodPut {
			p.Action = "monitoring.configure"
		}
	case strings.HasSuffix(pattern, "/stats"):
		p.Action = "database.stats"
	case strings.HasSuffix(pattern, "/compact"), strings.HasSuffix(pattern, "/compact/{task}"):
		p.Action = "maintenance.compact"
	case strings.HasSuffix(pattern, "/backup"), strings.HasSuffix(pattern, "/backups"),
		strings.HasSuffix(pattern, "/backups/{backup_id}"), strings.HasSuffix(pattern, "/backups/{backup_id}/file"):
		p.Action = "database.backup"
	case strings.HasSuffix(pattern, "/restore"), strings.Contains(pattern, "/restore/uploads"):
		p.Action = "database.restore"
	case strings.HasSuffix(pattern, "/truncate"):
		// The handler checks the selected tables or the whole database.
	case strings.HasSuffix(pattern, "/health"):
		p.Action = "health.read"
	case pattern == PathPrefix+"databases":
		if r.Method == http.MethodPost {
			// The handler checks the requested name from the body.
		} else {
			p.Action = "database.list"
		}
	case strings.HasSuffix(pattern, "/tables/{table}/schema"), strings.HasSuffix(pattern, "/tables/{table}/history"), strings.HasSuffix(pattern, "/tables/{table}") && r.Method == http.MethodGet:
		p.Action = "data.read"
	case strings.HasSuffix(pattern, "/write"), strings.HasSuffix(pattern, "/write/batch"):
		// The handler checks each distinct table from the body.
	case strings.HasSuffix(pattern, "/query"), strings.HasSuffix(pattern, "/count"), strings.HasSuffix(pattern, "/delete"):
		// The handler checks the table from the body.
	case strings.HasSuffix(pattern, "/tables"):
		p.Action = "data.read"
	case strings.HasSuffix(pattern, "/tables/{table}") && r.Method == http.MethodDelete:
		p.Action = "data.delete"
	case strings.HasSuffix(pattern, "/databases/{database}") && r.Method == http.MethodDelete:
		p.Action = "database.drop"
	case strings.HasSuffix(pattern, "/databases/{database}") && r.Method == http.MethodPatch:
		p.Action = "database.configure"
	default:
		p.Action = "database.read"
	}
	return p
}

// database resolves each request against the stable Store, never a cached
// Database from a previous request or replication generation.
func (h *storeHTTPHandler) database(r *http.Request) (*engine.Database, error) {
	return engine.LookupDatabase(r.Context(), h.store, r.PathValue("database"))
}

func (h *storeHTTPHandler) decode(w http.ResponseWriter, r *http.Request, dst any) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.opts.MaxRequestBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			return err
		}
		if r.Context().Err() != nil {
			return r.Context().Err()
		}
		return invalidArgumentf("cannot read JSON body: %v", err)
	}
	body = bytes.TrimSpace(body)
	if len(body) == 0 || body[0] != '{' {
		return invalidArgumentf("expected a JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return invalidArgumentf("invalid JSON: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return invalidArgumentf("expected exactly one JSON object")
	}
	return nil
}

var errHTTPResultTooLarge = errors.New("JSON result exceeds response limit; use pagination or Accept: application/x-ndjson")

type httpJSONBuffer struct {
	bytes.Buffer
	max int64
}

func (b *httpJSONBuffer) Write(p []byte) (int, error) {
	if int64(len(p)) > b.max-int64(b.Len()) {
		return 0, errHTTPResultTooLarge
	}
	return b.Buffer.Write(p)
}

// Buffer's promoted WriteString bypasses Write, so explicitly bound it as well.
func (b *httpJSONBuffer) WriteString(p string) (int, error) {
	if int64(len(p)) > b.max-int64(b.Len()) {
		return 0, errHTTPResultTooLarge
	}
	return b.Buffer.WriteString(p)
}

func (h *storeHTTPHandler) json(w http.ResponseWriter, status int, value any) error {
	body, err := h.encodeJSON(value)
	if err != nil {
		return err
	}
	httpSendJSON(w, status, body)
	return nil
}

func (h *storeHTTPHandler) encodeJSON(value any) ([]byte, error) {
	b := &httpJSONBuffer{max: h.opts.MaxJSONResponseBytes}
	if err := json.NewEncoder(b).Encode(value); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func httpSendJSON(w http.ResponseWriter, status int, body []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

type httpErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func httpClassifyError(err error) (int, string) {
	var tooLarge *http.MaxBytesError
	switch {
	case errors.Is(err, identity.ErrUnauthorized):
		return http.StatusUnauthorized, "unauthorized"
	case errors.Is(err, identity.ErrForbidden):
		return http.StatusForbidden, "forbidden"
	case errors.Is(err, identity.ErrConflict), errors.Is(err, identity.ErrLastAdmin):
		return http.StatusConflict, "identity_conflict"
	case errors.Is(err, identity.ErrCorrupt):
		return http.StatusServiceUnavailable, "unavailable"
	case errors.Is(err, errHTTPForbidden):
		return http.StatusForbidden, "forbidden"
	case errors.Is(err, etsdb.ErrBackupScratchLimit):
		return http.StatusInsufficientStorage, "backup_scratch_limit"
	case errors.Is(err, etsdb.ErrInvalidBackup):
		return http.StatusBadRequest, "invalid_backup"
	case errors.Is(err, etsdb.ErrBackupInProgress), errors.Is(err, etsdb.ErrRestoreInProgress):
		return http.StatusConflict, "operation_in_progress"
	case errors.As(err, &tooLarge), errors.Is(err, etsdb.ErrWriteBatchTooLarge), errors.Is(err, badger.ErrTxnTooBig):
		return http.StatusRequestEntityTooLarge, "request_too_large"
	case errors.Is(err, errHTTPResultTooLarge):
		return http.StatusUnprocessableEntity, "result_too_large"
	case errors.Is(err, etsdb.ErrQueryLimitExceeded):
		return http.StatusUnprocessableEntity, "query_limit_exceeded"
	case errors.Is(err, etsdb.ErrSystemDatabase):
		return http.StatusForbidden, "system_database_read_only"
	case errors.Is(err, etsdb.ErrNotExist), errors.Is(err, etsdb.ErrNotFound), errors.Is(err, etsdb.ErrDatabaseDropped):
		return http.StatusNotFound, "not_found"
	case errors.Is(err, etsdb.ErrAlreadyExists):
		return http.StatusConflict, "already_exists"
	case errors.Is(err, etsdb.ErrFieldTypeConflict):
		return http.StatusConflict, "field_type_conflict"
	case errors.Is(err, etsdb.ErrExpired):
		return http.StatusUnprocessableEntity, "sample_expired"
	case errors.Is(err, etsdb.ErrClosed), errors.Is(err, etsdb.ErrReplicaAccess), errors.Is(err, etsdb.ErrStaleGeneration), errors.Is(err, etsdb.ErrDatabaseDeleting), errors.Is(err, etsdb.ErrDeleteInProgress):
		return http.StatusServiceUnavailable, "unavailable"
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout, "timeout"
	case errors.Is(err, etsdb.ErrInvalidArgument):
		return http.StatusBadRequest, "invalid_argument"
	default:
		return http.StatusInternalServerError, "internal_error"
	}
}

func httpWriteAPIError(w http.ResponseWriter, status int, code, message string) {
	body, _ := json.Marshal(struct {
		Error httpErrorDetail `json:"error"`
	}{httpErrorDetail{code, message}})
	httpSendJSON(w, status, append(body, '\n'))
}

func httpWriteAuthenticationRequired(w http.ResponseWriter) {
	w.Header().Add("WWW-Authenticate", "Bearer")
	w.Header().Add("WWW-Authenticate", `Basic realm="etsdb"`)
	httpWriteAPIError(w, http.StatusUnauthorized, "unauthorized", "authentication required")
}

func httpWriteError(w http.ResponseWriter, err error) {
	if errors.Is(err, context.Canceled) {
		return
	}
	status, code := httpClassifyError(err)
	message := err.Error()
	if status == http.StatusInternalServerError {
		message = "internal server error"
	}
	httpWriteAPIError(w, status, code, message)
}

// Keep protocol errors separate from core errors (for example Accept negotiation).
func httpBadRequest(format string, args ...any) error {
	return invalidArgument(fmt.Errorf(format, args...))
}
