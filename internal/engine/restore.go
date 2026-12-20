package engine

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
	"github.com/iotopo/etsdb/logger"
)

func decodeUint64(b []byte) uint64 { return binary.BigEndian.Uint64(b) }

// Restore loads a full Store backup into a private new engine, validates
// and recovers it through the normal open path, then publishes the new directory.
func Restore(ctx context.Context, backupDir, targetDir string) (info *BackupInfo, failure error) {
	info, e := InspectBackup(ctx, backupDir)
	if e != nil {
		return nil, e
	}
	if info.Database != "" {
		return nil, fmt.Errorf("%w: use Store.Restore for a database backup", ErrInvalidBackup)
	}
	target, e := newTarget(targetDir)
	if e != nil {
		return nil, e
	}
	source, e := canonicalPath(backupDir)
	if e != nil {
		return nil, e
	}
	if insidePath(source, target) || insidePath(target, source) {
		return nil, fmt.Errorf("backup and restore paths must not contain each other")
	}
	f, e := openBackupFile(backupDir, "data.bin")
	if e != nil {
		return nil, e
	}
	defer f.Close()
	// Detect corruption before handing the stream to the native decoder.
	if e = verifyBackupFile(ctx, f, info); e != nil {
		return nil, e
	}
	if _, e = f.Seek(0, io.SeekStart); e != nil {
		return nil, e
	}
	tmp, e := os.MkdirTemp(filepath.Dir(target), ".etsdb-restore-")
	if e != nil {
		return nil, e
	}
	defer os.RemoveAll(tmp)
	raw, e := badger.OpenManaged(badgerOptions(tmp, logger.NopLogger{}).WithSyncWrites(true))
	if e != nil {
		return nil, e
	}
	rawClosed := false
	defer func() {
		if !rawClosed {
			failure = errors.Join(failure, raw.Close())
		}
	}()
	hash := sha256.New()
	counted := &countingReader{r: contextReader{ctx: ctx, r: io.TeeReader(f, hash)}}
	// Load must run alone on a fresh engine, before any ETSDB transaction clock,
	// catalog or maintenance goroutine is initialized. Badger's loader sizes its
	// own batches and preserves every key's original version and metadata.
	if e = raw.Load(counted, 1); e != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.Join(ErrInvalidBackup, e)
	}
	if e = ctx.Err(); e != nil {
		return nil, e
	}
	if counted.n != info.Files[0].Size || hex.EncodeToString(hash.Sum(nil)) != info.Files[0].SHA256 || raw.MaxVersion() > info.ReadVersion {
		return nil, ErrInvalidBackup
	}
	e = raw.Close()
	rawClosed = true
	if e != nil {
		return nil, e
	}
	// Reopen only after Load/Close so the managed clock starts at MaxVersion of
	// the restored data. Normal startup also recovers interrupted column jobs.
	s, e := openStoreContextMonitoring(ctx, tmp, Options{}, modeOpen, false, false)
	if e != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.Join(ErrInvalidBackup, e)
	}
	defer func() { failure = errors.Join(failure, s.Close(context.Background())) }()
	if e = validateRestoredCatalog(ctx, s, info); e != nil {
		return nil, e
	}
	if e = s.Close(ctx); e != nil {
		return nil, e
	}
	if e = ctx.Err(); e != nil {
		return nil, e
	}
	if e = publishDirectory(tmp, target); e != nil {
		return nil, e
	}
	return info, nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, e := r.r.Read(p)
	r.n += int64(n)
	return n, e
}

func validateRestoredCatalog(ctx context.Context, s *Store, info *BackupInfo) error {
	for _, bd := range info.Databases {
		if e := ctx.Err(); e != nil {
			return e
		}
		e := s.engine.view(ctx, func(tx *badger.Txn) error {
			item, e := tx.Get(databaseMetaKey(bd.ID))
			if e != nil {
				return e
			}
			var r databaseRecord
			if e = item.Value(func(b []byte) error { return json.Unmarshal(b, &r) }); e != nil {
				return e
			}
			if r.Name != bd.Name || r.State != bd.State || !databaseOptionsEqual(r.Options, bd.Options) || !r.Floor.Equal(bd.ExpiredBefore) {
				return ErrInvalidBackup
			}
			return nil
		})
		if e != nil {
			return e
		}
	}
	return s.engine.view(ctx, func(tx *badger.Txn) error {
		var sequence uint64
		item, e := tx.Get([]byte{4})
		if e == nil {
			b, e := item.ValueCopy(nil)
			if e != nil {
				return e
			}
			if len(b) != 8 {
				return ErrInvalidBackup
			}
			sequence = decodeUint64(b)
		} else if !errors.Is(e, badger.ErrKeyNotFound) {
			return e
		}
		if sequence != info.DatabaseSequence {
			return ErrInvalidBackup
		}
		return nil
	})
}
