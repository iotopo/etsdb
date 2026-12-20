package engine

import (
	"testing"
	"time"

	"github.com/iotopo/etsdb/point"
)

func TestColumnCacheDatabaseIncarnations(t *testing.T) {
	c := columnCache{limit: 4096}
	old, fresh := &columnState{}, &columnState{}
	c.put(old, "same-key", []point.Value{point.NewInt(1)})
	if _, ok := c.get(fresh, "same-key"); ok {
		t.Fatal("cache crossed database incarnations")
	}
	c.put(fresh, "same-key", []point.Value{point.NewInt(2)})
	c.removeDatabase(old)
	// A reader from a retired partition must not repopulate the new namespace.
	c.put(old, "same-key", []point.Value{point.NewInt(3)})
	if v, ok := c.get(fresh, "same-key"); !ok || v[0].I != 2 {
		t.Fatal(v, ok)
	}
	c.removeDatabase(old)
	c.removeDatabase(fresh)
	if c.used != 0 || len(c.entries) != 0 || c.lru.Len() != 0 {
		t.Fatal("cache accounting leaked", c.used)
	}
}

func TestColumnCacheSurvivesPartitionHandleEviction(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, ts := range []time.Time{at, at.Add(2 * time.Hour)} {
		if e := s.Write(t.Context(), "t", nil, ts, map[string]any{"v": 1}); e != nil {
			t.Fatal(e)
		}
	}
	if e := s.Compact(t.Context()); e != nil {
		t.Fatal(e)
	}
	read := func(ts time.Time) {
		t.Helper()
		r, e := s.Query(t.Context(), &Query{Table: "t", Since: &ts, Until: new(ts.Add(time.Minute))})
		if e != nil {
			t.Fatal(e)
		}
		if _, e = r.Collect(); e != nil {
			t.Fatal(e)
		}
	}
	read(at)
	read(at.Add(2 * time.Hour))
	before := s.MaintenanceStats().Compaction.DecodedColumns
	read(at)
	if s.MaintenanceStats().Compaction.DecodedColumns != before {
		t.Fatal("eviction changed the cache namespace")
	}
}
