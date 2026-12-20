# Built-in identity management

English | [简体中文](auth.zh-CN.md)

Embedded handlers keep host-controlled authentication by default. Set `httpapi.Options.UseBuiltinAuth: true` to select Store-backed users and roles. This option cannot be combined with `Principal` or `Authorize`; conflicting configuration returns an error. It selects the provider without initializing accounts. Existing custom callbacks continue to work when the option is false; built-in management routes are then absent.

```go
handler, err := httpapi.NewHandler(store, httpapi.Options{UseBuiltinAuth: true})
```

Embedded applications may call `auth.Open(store)` from `github.com/iotopo/etsdb/auth`, then supply a plaintext Token from their configuration to initialize the administrator:

```go
manager, err := auth.Open(store)
if err != nil {
    return err
}
user, token, err := manager.Initialize(ctx, "admin", configuredToken)
if err != nil {
    return err
}
// user and token contain metadata; configuredToken is the Bearer credential.
```

Initialize returns the user and Token metadata. It hashes the supplied Token exactly as received and persists only its SHA-256 digest. The Token must contain 1 to 4096 visible ASCII characters without whitespace; no prefix is required. The host supplies a strong random Token and manages its plaintext value; `auth.GenerateToken()` can generate one if needed. Repeated initialization returns ErrAlreadyExists without replacing credentials. HTTP and CLI initialization generate Tokens automatically. The manager does not own the Store lifecycle. Direct Go Store operations remain subject to host access control, independently of HTTP authorization.

## First-time setup

Both embedded handlers with UseBuiltinAuth enabled and standalone serve support setup directly in Studio. The host does not need to initialize credentials or print a Token first.

Connect anonymously in Studio. When capabilities reports user_management.builtin=true and authentication.required=false, choose Create administrator and enter a name. Studio posts {name} to /auth/initialize, receives201 with {user,token,secret}, displays the one-time Token, and switches the current session to Bearer authentication. Copy the Token for later sessions; it is not persisted in Studio connection settings.

```http
POST /etsdb/api/v1/auth/initialize
Content-Type: application/json

{"name":"admin"}
```

Only name is accepted; the server assigns the admin role and generates the initial Token. The initialization transaction checks persisted state, allowing only one successful concurrent setup. After setup, anonymous requests return401 and authenticated repeat setup returns409, without creating users or returning another Token. Expired or lost administrator credentials do not reopen anonymous setup; use local recover-admin instead.

Other identity management remains403 before setup. Host-controlled authentication does not expose this route. Programmatic auth.Manager.Initialize() and local CLI initialization are also available.

## Standalone operation

`etsdb serve` always selects built-in management. Uninitialized Stores allow anonymous business requests and creation of the first administrator. Other identity management requires an authenticated administrator. After initialization, persisted state requires Bearer authentication on subsequent starts.

```sh
etsdb auth init --data-dir ./data/etsdb --name admin
etsdb serve --data-dir ./data/etsdb
```

Keep the printed Token and send `Authorization: Bearer <TOKEN>`. Only a fixed SHA-256 hexadecimal digest is persisted, without an algorithm prefix. Names identify users; password login is not provided. Token secrets are returned only at creation, and listings expose neither secrets nor hashes.

```sh
etsdb auth status --data-dir ./data/etsdb
etsdb auth recover-admin --data-dir ./data/etsdb
```

Offline commands require exclusive access: stop the service first. Recovery adds a new administrator and Token while retaining existing identities. Revoke obsolete credentials afterward.

`etsdb token generate` prints only the plaintext Token on one line, without a label, for copying or use in scripts. It does not register a credential.

## Capability discovery

Paths use `/etsdb/api/v1/`. `GET /capabilities` follows the selected authentication policy and returns, for initialized built-in authentication:

```json
{"user_management":{"builtin":true},"authentication":{"provider":"builtin","required":true}}
```

For an uninitialized Store, required is false; anonymous callers can initialize the first administrator but cannot list or manage other identities. Host mode returns builtin=false and provider=custom, omitting required because custom policy is unknown.

`GET /permissions` reports actions available to the caller. Identity actions are advertised only in built-in mode and only when authorized. Studio shows user management only when builtin=true and actions includes `auth.users.read`. Editing uses the corresponding management permissions. A 404 capability response means the endpoint is unsupported; authentication and service failures are surfaced as errors.

## Identity endpoints

| Method and path | Request / response | Permission |
| --- | --- | --- |
| POST /auth/initialize | {name}; 201 {user,token,secret} | Anonymous, only before initialization |
| GET /auth/me | Current user and Token metadata | Authenticated caller |
| GET /auth/users | {users,next?}; limit defaults100, maximum200; after uses previous next | auth.users.read |
| POST /auth/users | {name,description,grants}; 201 user | auth.users.manage |
| GET /auth/users/{user} | User metadata | auth.users.read |
| PATCH /auth/users/{user} | {version,name?,description?,disabled?} | auth.users.manage |
| PUT /auth/users/{user}/grants | {version,grants}, replaces all grants | auth.users.manage |
| DELETE /auth/users/{user} | JSON body {version}; 204 | auth.users.manage |
| GET /auth/users/{user}/tokens | {tokens} | auth.tokens.manage |
| POST /auth/users/{user}/tokens | {name,expires_at?}; 201 {token,secret} | auth.tokens.manage |
| DELETE /auth/users/{user}/tokens/{token} | Revoke; 204 | auth.tokens.manage |

Path parameters are returned IDs. Expiry is optional RFC3339 and must be in the future on creation. User edits, grants and deletion require the current version. PATCH rejects grants; use PUT. New users need a separately created Token.

Missing, expired, revoked or invalid credentials and disabled users return401; insufficient permission403; missing identities404; duplicate names, stale versions and removal of the last usable administrator credential409. Unavailable or corrupt identity storage fails closed. Identity and capability responses use Cache-Control: no-store.

Changes apply to subsequent requests without restart; already running business requests may finish. Identity mutations reauthenticate their actor and check the last-admin invariant within the storage transaction. Token expiry can still leave all administrators unable to log in, requiring offline recovery.

## Roles and persistence

| Role | Scope | Access |
| --- | --- | --- |
| admin | Instance, no database | All business and identity operations |
| db_admin | Exact database name | Create/configure/drop, data read/write/delete, statistics, backup/restore, truncate/compact |
| reader | Exact database name | Database, table and schema information, query/count |
| writer | Exact database name | Database information and writes |
| operator | Exact database name | Database information, statistics, backup and compact |

A user has 1–256 grants; permissions are combined. No wildcard or table-level grants. Scoped roles can check health and list authorized databases; Store statistics and monitoring configuration require admin. Each user can hold multiple independent Tokens.

Identity metadata is protected separately from user databases, with no additional dependency. Its JSON document has an independent format version (currently 1). Initialization and later identity changes preserve Store format v9. StorageFormatVersion remains 9; backup format remains v4.

Whole-Store backup/restore and replication include identities. Single-database backup/restore does not transfer or change instance identities. Restoring an old whole-Store backup restores its authentication state and old credentials; review them after restoration. Identity operations are blocked alongside business access on replicas.

The identity document is bounded to1 MiB and retains the last1024 identity change events, without a public audit query API or business-request auditing. Changes exceeding the bound fail atomically. This version reads and decodes the document on each authentication and targets small to medium instances. OIDC and password login are not included.

The CLI listens on127.0.0.1:8381 by default. Provide remote TLS through an HTTPS reverse proxy. See the [CLI guide](../cmd/etsdb/README.md).
