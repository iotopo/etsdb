package engine

import (
	"context"
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestTableIsolationAndRetention(t *testing.T) {
	for _, persistent := range []bool{false, true} {
		db := streamTestStore(t, persistent)
		at := time.Now().UTC()
		for _, table := range []string{"a", "b"} {
			if err := writeTestPoint(db, &point.Point{Table: table, Timestamp: at}); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.DropTable(t.Context(), "a"); err != nil {
			t.Fatal(err)
		}
		if _, err := db.Get(t.Context(), "b"); err != nil {
			t.Fatal(err)
		}
		if err := writeTestPoint(db, &point.Point{Table: "a", Timestamp: at}); err != nil {
			t.Fatal(err)
		}

	}
}
func TestQueriesRequireTable(t *testing.T) {
	db := streamTestStore(t, false)
	for _, q := range []*Query{nil, {}} {
		if _, err := db.queryFlat(q); err == nil {
			t.Fatal("query accepted missing table")
		}
		if _, err := db.queryFlatStream(context.Background(), q); err == nil {
			t.Fatal("stream accepted missing table")
		}
		if _, err := db.queryPoints(q); err == nil {
			t.Fatal("iterator accepted missing table")
		}
	}
}
