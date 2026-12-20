package engine

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/pb"
	"google.golang.org/protobuf/proto"
)

const pendingRestorePrefix byte = 8

func pendingRestoreKey(id uint64) []byte {
	return binary.BigEndian.AppendUint64([]byte{pendingRestorePrefix}, id)
}

// ErrRestoreDurabilityUncertain means the restored database is visible in the
// current Store, but syncing its catalog to disk failed.
var ErrRestoreDurabilityUncertain = errors.New("restored database durability is uncertain")

type databaseRestoreTask struct {
	name string
	id   atomic.Uint64
	done chan struct{}
}

func (r *databaseRestoreTask) wait(ctx context.Context) error {
	if r == nil {
		return nil
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ErrRestoreInProgress indicates that this Store is already restoring a database.
var ErrRestoreInProgress = errors.New("database restore in progress")

// RestoreOptions controls the import rate for one database restore.
type RestoreOptions struct {
	// BytesPerSecond overrides the Store's restore rate when positive.
	// Zero inherits the Store's rate unless Unlimited is set.
	BytesPerSecond int64
	// Unlimited skips the rate-limit wait between import batches.
	// It cannot be combined with a positive BytesPerSecond.
	Unlimited bool
	// AdditionalBackups lists increments after backupPath, oldest first.
	AdditionalBackups []string
	// PartSizes addresses a concatenated full backup and increments in backupPath.
	// It cannot be combined with AdditionalBackups.
	PartSizes []int64
}

// Restore creates a database with the specified name from a single-database
// backup. Other databases can read and write while records are imported in batches.
// Use zero-value options to inherit the Store's import rate.
// A catalog sync failure returns both BackupInfo and ErrRestoreDurabilityUncertain.
func (s *Store) Restore(ctx context.Context, backupPath, database string, opts RestoreOptions) (*BackupInfo, error) {
	if opts.BytesPerSecond < 0 {
		return nil, fmt.Errorf("restore BytesPerSecond must be nonnegative")
	}
	if opts.Unlimited && opts.BytesPerSecond > 0 {
		return nil, fmt.Errorf("restore Unlimited and BytesPerSecond cannot be used together")
	}
	s = s.replicationCurrent()
	rate := opts.BytesPerSecond
	if !opts.Unlimited && rate == 0 {
		rate = s.opts.RestoreBytesPerSecond
		if rate == 0 {
			rate = defaultRestoreBytesPerSecond
		}
	}
	return s.restoreDatabaseChain(ctx, backupPath, database, (*badger.DB).Sync, func(ctx context.Context, size int) error {
		return waitRestoreBatch(ctx, size, rate)
	}, opts.AdditionalBackups, opts.PartSizes)
}

func (s *Store) restoreDatabase(ctx context.Context, backupPath, database string,
	syncCatalog func(*badger.DB) error, pace func(context.Context, int) error,
) (*BackupInfo, error) {
	return s.restoreDatabaseChain(ctx, backupPath, database, syncCatalog, pace, nil, nil)
}

func (s *Store) restoreDatabaseChain(ctx context.Context, backupPath, database string,
	syncCatalog func(*badger.DB) error, pace func(context.Context, int) error, additional []string, sizes []int64,
) (*BackupInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if database == internalDatabaseName {
		return nil, ErrSystemDatabase
	}
	if err := validDatabaseName(database); err != nil {
		return nil, err
	}
	task := &databaseRestoreTask{name: database, done: make(chan struct{})}
	storeCtx, err := s.registerDatabaseRestore(task)
	if err != nil {
		return nil, err
	}
	defer func() {
		s.mu.Lock()
		s.restore = nil
		close(task.done)
		s.mu.Unlock()
		s.notify()
	}()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(storeCtx, cancel)
	defer stop()

	parts, err := databaseBackupParts(backupPath, additional, sizes)
	if err != nil {
		return nil, err
	}
	// Reject an unreadable first part before reserving a destination namespace.
	if err = parts[0].read(func(_ databaseBackupInput, _ databaseBackupTrailer) error { return nil }); err != nil {
		return nil, err
	}

	record := databaseRecord{Name: database, State: "active", Instance: newInstanceID()}
	// Persist both allocation and cleanup marker before importing entries.
	if err = s.engine.update(ctx, func(tx *badger.Txn) error {
		item, err := tx.Get([]byte{4})
		switch {
		case err == nil:
			b, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			if len(b) != 8 {
				return ErrInvalidDatabase
			}
			record.ID = decodeUint64(b)
		case !errors.Is(err, badger.ErrKeyNotFound):
			return err
		}
		if record.ID == math.MaxUint64 {
			return fmt.Errorf("database ID exhausted")
		}
		record.ID++
		if err := tx.Set([]byte{4}, binary.BigEndian.AppendUint64(nil, record.ID)); err != nil {
			return err
		}
		task.id.Store(record.ID)
		return tx.Set(pendingRestoreKey(record.ID), nil)
	}); err != nil {
		return nil, err
	}
	if err = s.engine.raw.Sync(); err != nil {
		return nil, err
	}

	var chain databaseBackupChain
	for _, part := range parts {
		err := part.read(func(source databaseBackupInput, trailer databaseBackupTrailer) error {
			info, err := s.engine.loadDatabaseBackup(ctx, source, trailer, record.ID, pace)
			if err != nil {
				return err
			}
			return chain.add(info)
		})
		if err != nil {
			return nil, err
		}
	}
	info := chain.last
	bd := info.Databases[0]
	record.Options, record.Floor = bd.Options, bd.ExpiredBefore
	d, err := s.newDatabase(record)
	if err != nil {
		return nil, err
	}
	if err = d.state.loadTables(); err != nil {
		return nil, errors.Join(ErrInvalidBackup, err)
	}

	// Serialize catalog publication with create/drop operations. Keep the
	// final disk sync outside Store.mu and the exclusive change gate.
	if err = s.publishRestoredDatabase(ctx, d); err != nil {
		return nil, err
	}
	if err = syncCatalog(s.engine.raw); err != nil {
		return info, fmt.Errorf("%w for %q: %w", ErrRestoreDurabilityUncertain, database, err)
	}
	return info, nil
}

func (s *Store) registerDatabaseRestore(task *databaseRestoreTask) (context.Context, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.closed || s.life.closed.Load():
		return nil, ErrClosed
	case s.businessBlocked.Load():
		return nil, ErrReplicaAccess
	case s.ctx.Err() != nil:
		return nil, s.ctx.Err()
	}
	if existing := s.databases[task.name]; existing != nil {
		if existing.record.State != "active" {
			return nil, ErrDatabaseDeleting
		}
		return nil, ErrAlreadyExists
	}
	if s.restore != nil {
		if s.restore.name == task.name {
			return nil, ErrAlreadyExists
		}
		return nil, ErrRestoreInProgress
	}
	s.restore = task
	return s.ctx, nil
}

func (s *Store) publishRestoredDatabase(ctx context.Context, d *Database) error {
	leave, err := s.changes.enter(ctx, true)
	if err != nil {
		return err
	}
	defer leave()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.life.closed.Load() {
		return ErrClosed
	}
	if s.businessBlocked.Load() {
		return ErrReplicaAccess
	}
	record := d.record
	if err = s.engine.update(ctx, func(tx *badger.Txn) error {
		if err := tx.Set(databaseNameKey(record.Name), binary.BigEndian.AppendUint64(nil, record.ID)); err != nil {
			return err
		}
		if err := tx.Set(databaseMetaKey(record.ID), mustJSON(record)); err != nil {
			return err
		}
		return tx.Delete(pendingRestoreKey(record.ID))
	}); err != nil {
		return err
	}
	s.databases[record.Name] = d
	return nil
}

const (
	restoreBatchKeys             = 512
	restoreBatchBytes            = 1 << 20
	defaultRestoreBytesPerSecond = 64 << 20
)

func paceRestoreBatch(ctx context.Context, size int) error {
	return waitRestoreBatch(ctx, size, defaultRestoreBytesPerSecond)
}

func waitRestoreBatch(ctx context.Context, size int, rate int64) error {
	if rate == 0 {
		return ctx.Err()
	}
	delay := time.Duration(size) * time.Second / time.Duration(rate)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (d *badgerDB) loadDatabaseBackup(ctx context.Context, source databaseBackupInput, trailer databaseBackupTrailer, id uint64,
	pace func(context.Context, int) error,
) (*BackupInfo, error) {
	prefix := namespacePrefix(id)
	var previousKey []byte
	batch := make([]*pb.KV, 0, restoreBatchKeys)
	size := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := pace(ctx, size); err != nil {
			return err
		}
		if err := d.loadRestoreBatch(ctx, batch); err != nil {
			return err
		}
		clear(batch)
		batch = batch[:0]
		size = 0
		return nil
	}
	info, err := scanDatabaseBackup(ctx, source, trailer, func(kv *pb.KV) error {
		// Native backup groups each key's versions newest first. Put only the
		// newest entry, including tombstones, in the unpublished namespace.
		if bytes.Equal(kv.Key, previousKey) {
			return nil
		}
		previousKey = append(previousKey[:0], kv.Key...)
		entrySize := len(kv.Key) + len(kv.Value) + len(kv.Meta) + len(kv.UserMeta) + 32
		if len(batch) == restoreBatchKeys || (len(batch) > 0 && size+entrySize > restoreBatchBytes) {
			if err := flush(); err != nil {
				return err
			}
		}
		copy(kv.Key, prefix)
		batch = append(batch, kv)
		size += entrySize
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err = flush(); err != nil {
		return nil, err
	}
	if err = d.raw.Sync(); err != nil {
		return nil, err
	}
	return info, nil
}

func (d *badgerDB) loadRestoreBatch(ctx context.Context, batch []*pb.KV) error {
	if err := d.writePermit(ctx); err != nil {
		return err
	}
	defer func() { <-d.writer }()
	d.mu.Lock()
	if err := d.state(); err != nil {
		d.mu.Unlock()
		return err
	}
	// Leave one transaction version for the catalog commit.
	if d.allocated >= math.MaxUint64-1 {
		d.mu.Unlock()
		return errVersionExhausted
	}
	d.allocated++
	version := d.allocated
	d.mu.Unlock()

	loader := d.raw.NewKVLoader(1)
	var err error
	for _, kv := range batch {
		kv.Version = version
		if err = loader.Set(kv); err != nil {
			break
		}
	}
	err = errors.Join(err, loader.Finish())
	// Even on error the batch may have written entries for cleanup.
	d.mu.Lock()
	d.version = version
	d.advanceDiscard()
	d.mu.Unlock()
	return err
}

func openDatabaseBackupFile(path string) (*os.File, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, ErrInvalidBackup
	}
	return os.Open(path)
}

func inspectDatabaseBackup(ctx context.Context, f *os.File) (*BackupInfo, error) {
	trailer, err := readDatabaseBackupTrailer(f)
	if err != nil {
		return nil, err
	}
	return scanDatabaseBackup(ctx, f, trailer, nil)
}

type databaseBackupTrailer struct {
	length int64
	digest [sha256.Size]byte
}

func readDatabaseBackupTrailer(f *os.File) (databaseBackupTrailer, error) {
	st, err := f.Stat()
	if err != nil {
		return databaseBackupTrailer{}, err
	}
	return readDatabaseBackupSectionTrailer(f, st.Size())
}

func readDatabaseBackupSectionTrailer(f io.ReaderAt, size int64) (databaseBackupTrailer, error) {
	var trailer databaseBackupTrailer
	trailer.length = size - int64(databaseBackupTrailerSize)
	if trailer.length <= 0 {
		return trailer, ErrInvalidBackup
	}
	var raw [databaseBackupTrailerSize]byte
	if _, err := f.ReadAt(raw[:], trailer.length); err != nil {
		return trailer, errors.Join(ErrInvalidBackup, err)
	}
	if string(raw[:len(databaseBackupMagic)]) != databaseBackupMagic ||
		binary.LittleEndian.Uint64(raw[len(databaseBackupMagic):]) != uint64(trailer.length) {
		return trailer, ErrInvalidBackup
	}
	copy(trailer.digest[:], raw[len(databaseBackupMagic)+8:])
	return trailer, nil
}

func scanDatabaseBackup(ctx context.Context, f databaseBackupInput, trailer databaseBackupTrailer, load func(*pb.KV) error) (*BackupInfo, error) {
	total := trailer.length + int64(databaseBackupTrailerSize)
	info := &BackupInfo{
		StorageVersion: storageVersion, TotalBytes: total,
		Files: []BackupFile{{Path: filepath.Base(f.Name()), Size: total, SHA256: hex.EncodeToString(trailer.digest[:])}},
	}
	var record databaseRecord
	var formatSeen, nameSeen bool
	digest := sha256.New()
	source := io.TeeReader(io.NewSectionReader(f, 0, trailer.length), digest)
	err := walkDatabaseBackup(ctx, source, trailer.length, func(kv *pb.KV) error {
		info.ReadVersion = max(info.ReadVersion, kv.Version)
		switch {
		case bytes.Equal(kv.Key, databaseBackupChainKey):
			if formatSeen || info.Chainable || kv.Version == 0 || (len(kv.Value) != 0 && len(kv.Value) != sha256.Size) {
				return ErrInvalidBackup
			}
			info.Chainable = true
			info.ParentSHA256 = hex.EncodeToString(kv.Value)
		case bytes.Equal(kv.Key, []byte{1}):
			if !formatSeen && !bytes.Equal(kv.Value, []byte{storageVersion}) {
				return ErrInvalidBackup
			}
			formatSeen = true
		case bytes.Equal(kv.Key, []byte{4}):
			if info.DatabaseSequence == 0 {
				if len(kv.Value) != 8 {
					return ErrInvalidBackup
				}
				info.DatabaseSequence = decodeUint64(kv.Value)
			}
		case kv.Key[0] == 2:
			if !nameSeen {
				if len(kv.Key) < 3 || len(kv.Value) != 8 {
					return ErrInvalidBackup
				}
				info.Database = string(kv.Key[3:])
				nameSeen = true
			}
			if !bytes.Equal(kv.Key, databaseNameKey(info.Database)) {
				return ErrInvalidBackup
			}
		case kv.Key[0] == 3:
			if record.ID == 0 {
				if err := json.Unmarshal(kv.Value, &record); err != nil ||
					record.ID == 0 || record.ID > info.DatabaseSequence || record.Name != info.Database ||
					record.State != "active" || record.System || record.Name == internalDatabaseName ||
					validDatabaseName(record.Name) != nil || record.Options.Validate() != nil ||
					record.Options.CompressionWindow <= 0 {
					return ErrInvalidBackup
				}
			}
			if !bytes.Equal(kv.Key, databaseMetaKey(record.ID)) {
				return ErrInvalidBackup
			}
		default:
			if record.ID == 0 || len(kv.Key) <= 9 || !bytes.HasPrefix(kv.Key, namespacePrefix(record.ID)) {
				return ErrInvalidBackup
			}
			if load != nil {
				return load(kv)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(digest.Sum(nil), trailer.digest[:]) ||
		!formatSeen || !nameSeen || record.ID == 0 || info.ReadVersion == 0 {
		return nil, ErrInvalidBackup
	}
	info.databaseInstance = record.Instance
	if info.Chainable && record.Instance == "" {
		return nil, ErrInvalidBackup
	}
	info.Databases = []BackupDatabase{{
		ID: record.ID, Name: record.Name, Options: record.Options,
		State: record.State, ExpiredBefore: record.Floor,
	}}
	return info, nil
}

// Badger allows values below 2 GiB and keys up to 65,000 bytes. Allow
// space for the key and protobuf metadata on top of the maximum value.
const maxDatabaseBackupKVSize = 2<<30 + 64<<10

func walkDatabaseBackup(ctx context.Context, source io.Reader, length int64, visit func(*pb.KV) error) error {
	r := bufio.NewReader(contextReader{ctx: ctx, r: source})
	bounded := length >= 0
	remaining := uint64(length)
	var limit io.LimitedReader
	frame := bufio.NewReader(&limit)
	var entry bytes.Buffer
	var header [8]byte
	for !bounded || remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if bounded && remaining < uint64(len(header)) {
			return ErrInvalidBackup
		}
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if !bounded && err == io.EOF {
				return nil
			}
			return errors.Join(ErrInvalidBackup, err)
		}
		size := binary.LittleEndian.Uint64(header[:])
		if size > math.MaxInt64 || (bounded && size > remaining-uint64(len(header))) {
			return ErrInvalidBackup
		}
		if bounded {
			remaining -= size + uint64(len(header))
		}
		limit = io.LimitedReader{R: r, N: int64(size)}
		frame.Reset(&limit)
		for limit.N > 0 || frame.Buffered() > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			// Native Badger writes KVList as repeated length-delimited field 1.
			// Decode one entry at a time since a frame can contain large values.
			tag, err := frame.ReadByte()
			if err != nil || tag != 0x0a {
				return errors.Join(ErrInvalidBackup, err)
			}
			entrySize, err := binary.ReadUvarint(frame)
			if err != nil || entrySize > uint64(limit.N)+uint64(frame.Buffered()) ||
				entrySize > maxDatabaseBackupKVSize || entrySize > uint64(math.MaxInt) {
				return errors.Join(ErrInvalidBackup, err)
			}
			entry.Reset()
			if _, err := io.CopyN(&entry, frame, int64(entrySize)); err != nil {
				return errors.Join(ErrInvalidBackup, err)
			}
			kv := new(pb.KV)
			if err := proto.Unmarshal(entry.Bytes(), kv); err != nil {
				return errors.Join(ErrInvalidBackup, err)
			}
			if len(kv.Key) == 0 || kv.StreamDone {
				return ErrInvalidBackup
			}
			if err := visit(kv); err != nil {
				return err
			}
		}
	}
	if _, err := r.ReadByte(); err != io.EOF {
		return errors.Join(ErrInvalidBackup, err)
	}
	return nil
}
