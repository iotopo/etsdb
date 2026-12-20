package engine

import (
	"errors"
	"math"
	"testing"
	"time"
)

func TestNativeWriteAndBatch(t *testing.T) {
	s := singleDatabaseTestStore(t, 1)
	ts := time.Now()
	tags := map[string]string{"device": "a"}
	fields := map[string]any{"n": int64(math.MaxInt64), "float": 1.0, "ok": false, "empty": ""}
	if e := s.Write(t.Context(), "t", tags, ts, fields); e != nil {
		t.Fatal(e)
	}
	tags["device"] = "b"
	fields["n"] = 0
	p, e := s.Get(t.Context(), "t", map[string]string{"device": "a"})
	if e != nil || p.Fields["n"].I != math.MaxInt64 {
		t.Fatal(p, e)
	}
	if e = s.WriteBatch(t.Context(), []Record{{Table: "new", Timestamp: ts, Fields: map[string]any{"n": 1}}, {Table: "new", Timestamp: ts, Fields: map[string]any{"n": "wrong"}}}); !errors.Is(e, ErrFieldTypeConflict) {
		t.Fatal(e)
	}
	rows, e := s.queryPoints(&Query{Table: "new"})
	if e != nil || len(rows) != 0 {
		t.Fatal(rows, e)
	}
	if e = s.Write(t.Context(), "t", nil, ts, map[string]any{"n": 2, "nullable": nil}); e != nil {
		t.Fatal(e)
	}
}
