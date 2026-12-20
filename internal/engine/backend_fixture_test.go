package engine

import (
	"context"
	"testing"
)

func singleDatabaseTestStore(t *testing.T, _ int) *Database {
	t.Helper()
	d, e := openConfiguredTestStore(&testConfig{Storage: testStorageConfig{DataDir: t.TempDir()}})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = d.owner.Close(context.Background()) })
	return d
}
