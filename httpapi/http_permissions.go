package httpapi

import "net/http"

func (h *storeHTTPHandler) permissions(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	database, table := q.Get("database"), q.Get("table")
	if table != "" && database == "" {
		return httpBadRequest("database is required when specifying a table")
	}
	var actions []string
	switch {
	case table != "":
		actions = []string{"data.read", "data.write", "data.delete", "maintenance.truncate"}
	case database != "":
		actions = []string{"database.read", "database.create", "database.configure", "database.drop", "database.stats", "database.backup", "database.restore", "data.read", "data.write", "data.delete", "maintenance.truncate", "maintenance.compact"}
	default:
		actions = []string{"health.read", "database.list", "store.stats", "monitoring.read", "monitoring.configure"}
		if h.identity != nil {
			actions = append(actions, "auth.users.read", "auth.users.manage", "auth.tokens.manage")
		}
	}
	out := make([]string, 0, len(actions))
	for _, action := range actions {
		if h.allowed(r, Permission{Action: action, Database: database, Table: table}) {
			out = append(out, action)
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	return h.json(w, http.StatusOK, struct {
		Actions []string `json:"actions"`
	}{out})
}
