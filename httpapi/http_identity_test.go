package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/internal/identity"
)

func TestBuiltinOptionsAndCapabilities(t *testing.T) {
	s := newHTTPTestStore(t)
	for _, opts := range []Options{
		{UseBuiltinAuth: true, Principal: func(*http.Request) (any, bool) { return nil, true }},
		{UseBuiltinAuth: true, Authorize: func(*http.Request, any, Permission) bool { return true }},
	} {
		if _, err := NewHandler(s, opts); !errors.Is(err, etsdb.ErrInvalidArgument) {
			t.Fatal(err)
		}
	}
	custom, err := NewHandler(s, Options{Authorize: func(*http.Request, any, Permission) bool { return true }})
	if err != nil {
		t.Fatal(err)
	}
	w := httpRequireStatus(t, custom, "GET", "capabilities", "", 200)
	if !strings.Contains(w.Body.String(), `"builtin":false`) {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, custom, "GET", "auth/users", "", 404)
	httpRequireStatus(t, custom, "POST", "auth/initialize", `{"name":"admin"}`, 404)
	if w := httpRequireStatus(t, custom, "GET", "permissions", "", 200); strings.Contains(w.Body.String(), "auth.users") {
		t.Fatal(w.Body.String())
	}
	builtin, err := NewHandler(s, Options{UseBuiltinAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	w = httpRequireStatus(t, builtin, "GET", "capabilities", "", 200)
	if !strings.Contains(w.Body.String(), `"builtin":true`) || !strings.Contains(w.Body.String(), `"required":false`) {
		t.Fatal(w.Body.String())
	}
	httpRequireStatus(t, builtin, "GET", "auth/users", "", 403)
	if w := httpRequireStatus(t, builtin, "GET", "permissions", "", 200); strings.Contains(w.Body.String(), "auth.users") {
		t.Fatal(w.Body.String())
	}
}

func TestBuiltinManagementContract(t *testing.T) {
	s := newHTTPTestStore(t)
	h, err := NewHandler(s, Options{UseBuiltinAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	request := func(secret, method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, PathPrefix+path, strings.NewReader(body))
		if secret != "" {
			r.Header.Set("Authorization", "Bearer "+secret)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		if w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s %s: missing no-store", method, path)
		}
		return w
	}
	w := request("", "POST", "auth/initialize", `{"name":"admin"}`, 201)
	var admin struct {
		User   identity.User
		Token  identity.Token
		Secret string
	}
	if err := json.Unmarshal(w.Body.Bytes(), &admin); err != nil {
		t.Fatal(err)
	}
	secret := admin.Secret
	for _, body := range []string{`{"name":"a","grants":[]}`, `{"name":"a","grants":[{"role":"unknown","database":"factory"}]}`, `{"name":"a","grants":[{"role":"admin","database":"factory"}]}`} {
		request(secret, "POST", "auth/users", body, 400)
	}
	users := []identity.User{admin.User}
	for _, name := range []string{"collector", "viewer"} {
		w = request(secret, "POST", "auth/users", fmt.Sprintf(`{"name":%q,"grants":[{"role":"writer","database":"factory"}]}`, name), 201)
		var user identity.User
		if err := json.Unmarshal(w.Body.Bytes(), &user); err != nil {
			t.Fatal(err)
		}
		users = append(users, user)
	}
	request(secret, "POST", "auth/users", `{"name":"collector","grants":[{"role":"admin"}]}`, 409)
	seen := map[string]bool{}
	after := ""
	for range 4 {
		w = request(secret, "GET", "auth/users?limit=1&after="+url.QueryEscape(after), "", 200)
		var page struct {
			Users []identity.User
			Next  string
		}
		if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
			t.Fatal(err)
		}
		if len(page.Users) != 1 || seen[page.Users[0].ID] {
			t.Fatal("missing or repeated paginated user")
		}
		seen[page.Users[0].ID] = true
		if page.Next == "" {
			break
		}
		if page.Next <= after {
			t.Fatal("cursor did not advance")
		}
		after = page.Next
	}
	if len(seen) != len(users) {
		t.Fatal("pagination omitted users")
	}
	for _, limit := range []string{"-1", "0", "201", "invalid"} {
		request(secret, "GET", "auth/users?limit="+limit, "", 400)
	}
	user := users[1]
	path := "auth/users/" + user.ID
	w = request(secret, "GET", path, "", 200)
	var detail identity.User
	if err := json.Unmarshal(w.Body.Bytes(), &detail); err != nil || detail.ID != user.ID {
		t.Fatal("incorrect user detail", err)
	}
	request(secret, "GET", "auth/users/missing", "", 404)
	request(secret, "GET", "auth/users/missing/tokens", "", 404)
	request(secret, "POST", path+"/tokens", `{"name":"expired","expires_at":"2000-01-01T00:00:00Z"}`, 400)
	w = request(secret, "POST", path+"/tokens", `{"name":"app"}`, 201)
	var created struct {
		Token  identity.Token
		Secret string
	}
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	request(secret, "POST", path+"/tokens", `{"name":"app"}`, 409)
	request(created.Secret, "GET", "auth/me", "", 200)
	request(created.Secret, "GET", path, "", 403)
	permissions := func(wantWrite, wantRead, wantDelete bool) {
		t.Helper()
		w := request(created.Secret, "GET", "permissions?database=factory", "", 200)
		var result struct{ Actions []string }
		if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if slices.Contains(result.Actions, "data.write") != wantWrite || slices.Contains(result.Actions, "data.read") != wantRead || slices.Contains(result.Actions, "data.delete") != wantDelete {
			t.Fatal(result.Actions)
		}
	}
	permissions(true, false, false)
	request(secret, "PATCH", path, `{"version":1,"grants":[{"role":"admin"}]}`, 400)
	request(secret, "PUT", path+"/grants", `{"version":1,"grants":[{"role":"reader","database":"factory"}]}`, 200)
	permissions(false, true, false)
	request(secret, "PUT", path+"/grants", `{"version":1,"grants":[{"role":"admin"}]}`, 409)
	request(secret, "PUT", path+"/grants", `{"version":2,"grants":[{"role":"db_admin","database":"factory"}]}`, 200)
	permissions(true, true, true)
	w = request(created.Secret, "GET", "permissions?database=other", "", 200)
	if strings.Contains(w.Body.String(), "data.") {
		t.Fatal("database grant escaped its scope")
	}
	request(secret, "PATCH", path, `{"version":3,"name":"renamed","description":"updated","disabled":true}`, 200)
	request(created.Secret, "GET", "auth/me", "", 401)
	request(secret, "PATCH", path, `{"version":4,"description":"","disabled":false}`, 200)
	request(created.Secret, "GET", "auth/me", "", 200)
	request(secret, "DELETE", path+"/tokens/missing", "", 404)
	request(secret, "DELETE", path+"/tokens/"+created.Token.ID, "", 204)
	request(created.Secret, "GET", "auth/me", "", 401)
	request(secret, "DELETE", path, `{"version":4}`, 409)
	request(secret, "DELETE", path, `{"version":5}`, 204)
	request(secret, "GET", path, "", 404)
	adminPath := "auth/users/" + admin.User.ID
	request(secret, "PATCH", adminPath, `{"version":1,"disabled":true}`, 409)
	request(secret, "PUT", adminPath+"/grants", `{"version":1,"grants":[{"role":"reader","database":"factory"}]}`, 409)
	request(secret, "DELETE", adminPath+"/tokens/"+admin.Token.ID, "", 409)
	request(secret, "DELETE", adminPath, `{"version":1}`, 409)
	request(secret, "GET", "auth/me", "", 200)
}

func TestBuiltinAnonymousInitialization(t *testing.T) {
	s := newHTTPTestStore(t)
	h, err := NewHandler(s, Options{UseBuiltinAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{}`, `{"name":""}`, `{"name":" admin "}`, `{"name":"admin","grants":[{"role":"admin"}]}`} {
		httpRequireStatus(t, h, "POST", "auth/initialize", body, 400)
	}
	httpRequireStatus(t, h, "POST", "auth/users", `{"name":"admin","grants":[{"role":"admin"}]}`, 403)
	w := httpRequireStatus(t, h, "POST", "auth/initialize", `{"name":"studio-admin"}`, 201)
	var created struct {
		User   identity.User  `json:"user"`
		Token  identity.Token `json:"token"`
		Secret string         `json:"secret"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.User.Name != "studio-admin" || !created.User.Allowed("auth.users.manage", "") || created.Token.UserID != created.User.ID || created.Secret == "" {
		t.Fatal("invalid initial administrator response")
	}
	if w.Header().Get("Cache-Control") != "no-store" || strings.Contains(w.Body.String(), identity.Hash(created.Secret)) {
		t.Fatal("incorrect credential response")
	}
	httpRequireStatus(t, h, "GET", "health", "", 401)
	httpRequireStatus(t, h, "POST", "auth/initialize", `{"name":"another"}`, 401)
	request := httptest.NewRequest("POST", PathPrefix+"auth/initialize", strings.NewReader(`{"name":"another"}`))
	request.Header.Set("Authorization", "Bearer "+created.Secret)
	w = httptest.NewRecorder()
	h.ServeHTTP(w, request)
	if w.Code != 409 || strings.Contains(w.Body.String(), "secret") {
		t.Fatal("initialized instance accepted another bootstrap", w.Code)
	}
	manager, _ := identity.Open(s)
	if subject, err := manager.Authenticate(t.Context(), created.Secret); err != nil || subject.User.ID != created.User.ID {
		t.Fatal("initial token does not authenticate", err)
	}
	users, err := manager.Users(t.Context())
	if err != nil || len(users) != 1 {
		t.Fatal("repeat initialization changed users", err)
	}
}

func TestBuiltinConcurrentInitialization(t *testing.T) {
	s := newHTTPTestStore(t)
	h, err := NewHandler(s, Options{UseBuiltinAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	results := make(chan *httptest.ResponseRecorder, 2)
	for _, name := range []string{"admin-a", "admin-b"} {
		go func() {
			<-start
			r := httptest.NewRequest("POST", PathPrefix+"auth/initialize", strings.NewReader(fmt.Sprintf(`{"name":%q}`, name)))
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			results <- w
		}()
	}
	close(start)
	success := 0
	for range 2 {
		w := <-results
		if w.Code == 201 {
			success++
		} else if w.Code != 401 && w.Code != 409 {
			t.Fatalf("unexpected initialization status %d", w.Code)
		} else if strings.Contains(w.Body.String(), "secret") {
			t.Fatal("failed initialization disclosed a credential")
		}
	}
	manager, _ := identity.Open(s)
	users, err := manager.Users(t.Context())
	if err != nil || success != 1 || len(users) != 1 {
		t.Fatal("concurrent initialization created multiple administrators", err)
	}
}
func TestBuiltinManagementHTTP(t *testing.T) {
	s := newHTTPTestStore(t)
	manager, _ := identity.Open(s)
	secret := "configured-admin-token-for-tests"
	admin, token, err := manager.Initialize(t.Context(), "admin", secret)
	if err != nil {
		t.Fatal(err)
	}
	h, err := NewHandler(s, Options{UseBuiltinAuth: true})
	if err != nil {
		t.Fatal(err)
	}
	request := func(credential, method, path, body string, status int) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, PathPrefix+path, strings.NewReader(body))
		if credential != "" {
			r.Header.Set("Authorization", "Bearer "+credential)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s %s: %d %s", method, path, w.Code, w.Body.String())
		}
		return w
	}
	request("", "GET", "capabilities", "", 401)
	w := request(secret, "GET", "capabilities", "", 200)
	if !strings.Contains(w.Body.String(), `"required":true`) {
		t.Fatal(w.Body.String())
	}
	w = request(secret, "GET", "permissions", "", 200)
	if !strings.Contains(w.Body.String(), "auth.users.manage") {
		t.Fatal(w.Body.String())
	}
	w = request(secret, "GET", "auth/me", "", 200)
	if strings.Contains(w.Body.String(), identity.Hash(secret)) || strings.Contains(w.Body.String(), secret) {
		t.Fatal("credential leaked")
	}
	w = request(secret, "POST", "auth/users", `{"name":"dashboard","description":"read only","grants":[{"role":"reader","database":"factory"}]}`, 201)
	var reader identity.User
	if err := json.Unmarshal(w.Body.Bytes(), &reader); err != nil {
		t.Fatal(err)
	}
	w = request(secret, "POST", "auth/users/"+reader.ID+"/tokens", `{"name":"studio"}`, 201)
	var created struct {
		Token  identity.Token
		Secret string
	}
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.Secret == "" || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("missing one-time credential")
	}
	request(created.Secret, "GET", "auth/users", "", 403)
	w = request(created.Secret, "GET", "permissions", "", 200)
	if strings.Contains(w.Body.String(), "auth.users.read") {
		t.Fatal(w.Body.String())
	}
	w = request(secret, "GET", "auth/users/"+reader.ID+"/tokens", "", 200)
	if strings.Contains(w.Body.String(), created.Secret) || strings.Contains(w.Body.String(), identity.Hash(created.Secret)) {
		t.Fatal("token list leaks credential")
	}
	request(secret, "PATCH", "auth/users/"+reader.ID, fmt.Sprintf(`{"version":%d,"disabled":true}`, reader.Version), 200)
	request(created.Secret, "GET", "health", "", 401)
	request(secret, "PATCH", "auth/users/"+reader.ID, fmt.Sprintf(`{"version":%d,"disabled":false}`, reader.Version), 409)
	request(secret, "DELETE", "auth/users/"+admin.ID, fmt.Sprintf(`{"version":%d}`, admin.Version), 409)
	request(secret, "DELETE", "auth/users/"+admin.ID+"/tokens/"+token.ID, "", 409)
	request(secret, "DELETE", "auth/users/"+reader.ID, fmt.Sprintf(`{"version":%d}`, reader.Version+1), 204)
	request(created.Secret, "GET", "health", "", 401)
}
