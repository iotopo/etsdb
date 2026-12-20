package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
)

func newTestWindowPin(t *testing.T) (*badgerDB, *badgerWindowPin) {
	t.Helper()
	d, err := openBadgerDB(badgerOptions(t.TempDir(), nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Close() })
	if err := d.Update(func(tx *badger.Txn) error { return tx.Set([]byte("key"), []byte("old")) }); err != nil {
		t.Fatal(err)
	}
	var pin *badgerWindowPin
	if err := d.View(func(tx *badger.Txn) error {
		var err error
		pin, err = d.pinWindow(tx.ReadTs())
		return err
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pin.Close)
	return d, pin
}

func TestWindowPinRetainsVersionsWithoutOpenTransaction(t *testing.T) {
	d, pin := newTestWindowPin(t)
	for i := 0; i < 5; i++ {
		if err := d.Update(func(tx *badger.Txn) error { return tx.Set([]byte("key"), []byte(fmt.Sprint(i))) }); err != nil {
			t.Fatal(err)
		}
	}
	d.mu.Lock()
	retained := len(d.readers) == 0 && len(d.windowPins) == 1 && d.discard < pin.version
	d.mu.Unlock()
	if !retained {
		t.Fatal("idle pin either retained a transaction or allowed history discard")
	}
	if err := pin.view(t.Context(), func(tx *badger.Txn) error {
		i, err := tx.Get([]byte("key"))
		if err != nil {
			return err
		}
		return i.Value(func(b []byte) error {
			if string(b) != "old" {
				t.Fatal("pinned value was overwritten", string(b))
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	pin.Close()
	d.mu.Lock()
	released := len(d.windowPins) == 0 && len(d.readers) == 0 && d.discard == d.version-1
	d.mu.Unlock()
	if !released {
		t.Fatal("released pin still holds history or a transaction")
	}
	if _, err := d.pinWindow(pin.version); err == nil {
		t.Fatal("past version was acquired without an active read")
	}
}

func TestWindowPinAllowsCloseAndRejectsLaterPages(t *testing.T) {
	d, pin := newTestWindowPin(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := d.CloseContext(ctx); err != nil {
		t.Fatal("idle version pin blocked Close", err)
	}
	if err := pin.view(t.Context(), func(*badger.Txn) error { return nil }); !errors.Is(err, badger.ErrDBClosed) {
		t.Fatal("page read was admitted after Close", err)
	}
	pin.Close()
	pin.Close()
}

func TestWindowPinActivePageProtectsEngineClose(t *testing.T) {
	d, pin := newTestWindowPin(t)
	entered, proceed := make(chan struct{}), make(chan struct{})
	read, closed := make(chan error, 1), make(chan error, 1)
	go func() {
		read <- pin.view(t.Context(), func(tx *badger.Txn) error {
			close(entered)
			<-proceed
			_, err := tx.Get([]byte("key"))
			return err
		})
	}()
	<-entered
	go func() { closed <- d.CloseContext(t.Context()) }()
	select {
	case err := <-closed:
		close(proceed)
		<-read
		t.Fatal("engine closed during an active page", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(proceed)
	if err := <-read; err != nil {
		t.Fatal(err)
	}
	if err := <-closed; err != nil {
		t.Fatal(err)
	}
	pin.Close()
}
