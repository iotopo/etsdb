package httpapi

import (
	"net/http"
	"strconv"
	"time"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/identity"
)

func (h *storeHTTPHandler) capabilities(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Cache-Control", "no-store")
	var required *bool
	provider := "custom"
	if h.identity != nil {
		enabled, err := h.identity.Required(r.Context())
		if err != nil {
			return err
		}
		required = &enabled
		provider = "builtin"
	}
	return h.json(w, 200, struct {
		UserManagement struct {
			Builtin bool `json:"builtin"`
		} `json:"user_management"`
		Authentication struct {
			Provider string `json:"provider"`
			Required *bool  `json:"required,omitempty"`
		} `json:"authentication"`
	}{UserManagement: struct {
		Builtin bool `json:"builtin"`
	}{h.identity != nil}, Authentication: struct {
		Provider string `json:"provider"`
		Required *bool  `json:"required,omitempty"`
	}{provider, required}})
}
func (h *storeHTTPHandler) registerIdentityRoutes() {
	h.route("auth/initialize", map[string]httpEndpoint{"POST": h.identityInitialize})
	h.route("auth/me", map[string]httpEndpoint{"GET": h.identityMe})
	h.route("auth/users", map[string]httpEndpoint{"GET": h.identityUsers, "POST": h.identityCreateUser})
	h.route("auth/users/{user}", map[string]httpEndpoint{"GET": h.identityUser, "PATCH": h.identityUpdateUser, "DELETE": h.identityDeleteUser})
	h.route("auth/users/{user}/grants", map[string]httpEndpoint{"PUT": h.identityGrants})
	h.route("auth/users/{user}/tokens", map[string]httpEndpoint{"GET": h.identityTokens, "POST": h.identityCreateToken})
	h.route("auth/users/{user}/tokens/{token}", map[string]httpEndpoint{"DELETE": h.identityRevokeToken})
}
func (h *storeHTTPHandler) identityInitialize(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Name string `json:"name"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	secret, _, err := identity.GenerateToken()
	if err != nil {
		return err
	}
	user, token, err := h.identity.Initialize(r.Context(), req.Name, secret)
	if err != nil {
		return err
	}
	return h.json(w, http.StatusCreated, struct {
		User   identity.User  `json:"user"`
		Token  identity.Token `json:"token"`
		Secret string         `json:"secret"`
	}{user, token, secret})
}
func identitySubject(r *http.Request) *identity.Subject {
	p, _ := requestPrincipal(r).(*identity.Subject)
	return p
}
func (h *storeHTTPHandler) identityMe(w http.ResponseWriter, r *http.Request) error {
	w.Header().Set("Cache-Control", "no-store")
	return h.json(w, 200, identitySubject(r))
}
func (h *storeHTTPHandler) identityUsers(w http.ResponseWriter, r *http.Request) error {
	users, err := h.identity.Users(r.Context())
	if err != nil {
		return err
	}
	limit := 100
	if text := r.URL.Query().Get("limit"); text != "" {
		limit, err = strconv.Atoi(text)
		if err != nil || limit < 1 || limit > 200 {
			return httpBadRequest("limit must be 1 to 200")
		}
	}
	after := r.URL.Query().Get("after")
	page := []identity.User{}
	next := ""
	for _, u := range users {
		if u.ID <= after {
			continue
		}
		if len(page) == limit {
			next = page[len(page)-1].ID
			break
		}
		page = append(page, u)
	}
	w.Header().Set("Cache-Control", "no-store")
	return h.json(w, 200, struct {
		Users []identity.User `json:"users"`
		Next  string          `json:"next,omitempty"`
	}{page, next})
}
func (h *storeHTTPHandler) identityUser(w http.ResponseWriter, r *http.Request) error {
	users, err := h.identity.Users(r.Context())
	if err != nil {
		return err
	}
	for _, u := range users {
		if u.ID == r.PathValue("user") {
			return h.json(w, 200, u)
		}
	}
	return etsdb.ErrNotExist
}
func (h *storeHTTPHandler) identityCreateUser(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Name        string           `json:"name"`
		Description string           `json:"description"`
		Grants      []identity.Grant `json:"grants"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	user, err := h.identity.CreateUser(r.Context(), identitySubject(r), req.Name, req.Description, req.Grants)
	if err != nil {
		return err
	}
	return h.json(w, 201, user)
}
func (h *storeHTTPHandler) identityUpdateUser(w http.ResponseWriter, r *http.Request) error {
	var req identity.Update
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if req.Grants != nil {
		return httpBadRequest("use the grants endpoint to change grants")
	}
	user, err := h.identity.UpdateUser(r.Context(), identitySubject(r), r.PathValue("user"), req)
	if err != nil {
		return err
	}
	return h.json(w, 200, user)
}
func (h *storeHTTPHandler) identityGrants(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Version uint64           `json:"version"`
		Grants  []identity.Grant `json:"grants"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	user, err := h.identity.UpdateUser(r.Context(), identitySubject(r), r.PathValue("user"), identity.Update{Version: req.Version, Grants: &req.Grants})
	if err != nil {
		return err
	}
	return h.json(w, 200, user)
}
func (h *storeHTTPHandler) identityDeleteUser(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Version uint64 `json:"version"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	if err := h.identity.DeleteUser(r.Context(), identitySubject(r), r.PathValue("user"), req.Version); err != nil {
		return err
	}
	w.WriteHeader(204)
	return nil
}
func (h *storeHTTPHandler) identityTokens(w http.ResponseWriter, r *http.Request) error {
	tokens, err := h.identity.Tokens(r.Context(), r.PathValue("user"))
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	return h.json(w, 200, struct {
		Tokens []identity.Token `json:"tokens"`
	}{tokens})
}
func (h *storeHTTPHandler) identityCreateToken(w http.ResponseWriter, r *http.Request) error {
	var req struct {
		Name      string     `json:"name"`
		ExpiresAt *time.Time `json:"expires_at"`
	}
	if err := h.decode(w, r, &req); err != nil {
		return err
	}
	token, secret, err := h.identity.CreateToken(r.Context(), identitySubject(r), r.PathValue("user"), req.Name, req.ExpiresAt)
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "no-store")
	return h.json(w, 201, struct {
		Token  identity.Token `json:"token"`
		Secret string         `json:"secret"`
	}{token, secret})
}
func (h *storeHTTPHandler) identityRevokeToken(w http.ResponseWriter, r *http.Request) error {
	if err := h.identity.RevokeToken(r.Context(), identitySubject(r), r.PathValue("user"), r.PathValue("token")); err != nil {
		return err
	}
	w.WriteHeader(204)
	return nil
}
