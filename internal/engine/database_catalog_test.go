package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

type catalogErrorLogger struct {
	mu       sync.Mutex
	messages []string
}

func (l *catalogErrorLogger) Errorf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.messages = append(l.messages, fmt.Sprintf(format, args...))
}

func (*catalogErrorLogger) Warningf(string, ...interface{}) {}
func (*catalogErrorLogger) Infof(string, ...interface{})    {}
func (*catalogErrorLogger) Debugf(string, ...interface{})   {}

func (l *catalogErrorLogger) contains(fragment string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, message := range l.messages {
		if strings.Contains(message, fragment) {
			return true
		}
	}
	return false
}

func TestOpenEmptyCatalogDoesNotLogMissingSequence(t *testing.T) {
	log := &catalogErrorLogger{}
	s, err := openStore(t.TempDir(), Options{Logger: log}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if log.contains("database ID sequence key=04 is missing") {
		t.Fatal("empty catalog logged its not-yet-created database ID sequence as missing")
	}
}

func TestOpenCatalogWithRecordsAndMissingSequenceFails(t *testing.T) {
	root := t.TempDir()
	s, err := openStore(root, Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateDatabase(t.Context(), "app", DatabaseOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	raw, err := openBadgerDB(badgerOptions(root, logger.NopLogger{}).WithSyncWrites(true))
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Update(func(tx *badger.Txn) error { return tx.Delete([]byte{4}) }); err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	log := &catalogErrorLogger{}
	reopened, err := openStore(root, Options{Logger: log}, modeOpen, false)
	if reopened != nil {
		_ = reopened.Close(context.Background())
	}
	if !errors.Is(err, ErrInvalidDatabase) {
		t.Fatalf("catalog without sequence should fail with invalid metadata, got %v", err)
	}
	if !log.contains("database ID sequence key=04 is missing") {
		t.Fatal("catalog without sequence did not log the metadata error")
	}
}

func TestOpenCatalogWithMissingFormatMarkerReportsKey(t *testing.T) {
	root := t.TempDir()
	s, err := openStore(root, Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	raw, err := openBadgerDB(badgerOptions(root, logger.NopLogger{}).WithSyncWrites(true))
	if err != nil {
		t.Fatal(err)
	}
	if err := raw.Update(func(tx *badger.Txn) error { return tx.Delete([]byte{1}) }); err != nil {
		_ = raw.Close()
		t.Fatal(err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	for _, mode := range []openMode{modeOpen, modeOpenOrCreate} {
		if reopened, err := openStore(root, Options{}, mode, false); !errors.Is(err, ErrInvalidDatabase) || !strings.Contains(err.Error(), "storage format marker key=01 is missing") {
			if reopened != nil {
				_ = reopened.Close(context.Background())
			}
			t.Fatalf("mode %d expected contextual missing-format error, got %v", mode, err)
		}
	}
}
