package httpapi_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/iotopo/etsdb"
	"github.com/iotopo/etsdb/httpapi"
	"github.com/iotopo/etsdb/replication"
)

func TestNativeHTTPAndReplicationShareMux(t *testing.T) {
	s, err := etsdb.Create(t.TempDir(), etsdb.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	manager, err := replication.Start(t.Context(), s, replication.Options{
		InitialRole: replication.RolePrimary, NodeID: "http-test", ClusterID: "http-cluster",
		MaxPackageBytes: 8 << 20, StagingBudgetBytes: 1 << 30,
		RebuildBudgetBytes: 1 << 30, HistoryBudgetBytes: 1 << 30, AuditBudgetBytes: 1 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	mux := http.NewServeMux()
	handler, err := httpapi.NewHandler(s, httpapi.Options{})
	if err != nil {
		t.Fatal(err)
	}
	mux.Handle(httpapi.PathPrefix, handler)
	mux.Handle(replication.HTTPPathPrefix, manager.Handler())
	server := httptest.NewServer(mux)
	defer server.Close()
	for _, path := range []string{httpapi.PathPrefix + "health", replication.HTTPPathPrefix + "status"} {
		response, err := server.Client().Get(server.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		err = json.NewDecoder(response.Body).Decode(&body)
		response.Body.Close()
		if err != nil || response.StatusCode != 200 {
			t.Fatal(path, response.StatusCode, body, err)
		}
	}
	response, err := server.Client().Post(server.URL+httpapi.PathPrefix+"databases", "application/json", strings.NewReader(`{"name":"http"}`))
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	if response.StatusCode != 201 {
		t.Fatal(response.StatusCode)
	}
}
