package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func TestReclaimCancellationAfterLastScannedKey(t *testing.T) {
	s := columnTestStore(t)
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	if e := s.Write(t.Context(), "t", nil, at, map[string]any{"n": 1}); e != nil {
		t.Fatal(e)
	}
	id, _ := s.testWindowID(s.clock.encode(at))
	data, release, e := s.testLease(t.Context(), id, false)
	if e != nil {
		t.Fatal(e)
	}
	defer release()
	if e = data.db().Update(func(tx *namespaceTxn) error {
		for i := 0; i < 10; i++ {
			if e := tx.Set([]byte(fmt.Sprintf("cancel/%02d", i)), []byte("keep until commit")); e != nil {
				return e
			}
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e = data.erasePrefix(ctx, "cancel/", func(key []byte) bool {
		if string(key) == "cancel/09" {
			cancel()
		}
		return true
	})
	if !errors.Is(e, context.Canceled) {
		t.Fatal(e)
	}
	if e = data.db().View(func(tx *namespaceTxn) error {
		for i := 0; i < 10; i++ {
			if _, e := tx.Get([]byte(fmt.Sprintf("cancel/%02d", i))); e != nil {
				return e
			}
		}
		return nil
	}); e != nil {
		t.Fatal("cancelled page was committed", e)
	}
	if e = data.erasePrefix(t.Context(), "cancel/", nil); e != nil {
		t.Fatal(e)
	}
	if e = data.db().View(func(tx *namespaceTxn) error {
		if _, e := tx.Get([]byte("cancel/00")); !errors.Is(e, badger.ErrKeyNotFound) {
			return fmt.Errorf("retry did not reclaim: %v", e)
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
}
