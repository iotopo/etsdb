package engine

import (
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
	"strings"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/iotopo/etsdb/logger"
)

// The suffix is independent of the Badger frame encoding. The magic includes
// the trailer format version, followed by the stream length and SHA-256.
const databaseBackupMagic = "ETSDBBK1"
const databaseBackupTrailerSize = len(databaseBackupMagic) + 8 + sha256.Size

func (cp *backupSnapshot) writeDatabaseBackupFile(ctx context.Context, target string, opts BackupOptions) (*BackupInfo, error) {
	f, err := os.CreateTemp(filepath.Dir(target), ".etsdb-backup-*")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	digest := sha256.New()
	w := io.MultiWriter(f, digest)
	if len(opts.BaseBackups) > 0 {
		err = cp.backupDatabaseIncrement(ctx, w, filepath.Dir(target), opts)
	} else {
		err = cp.backupDatabase(ctx, w)
	}
	if err != nil {
		return nil, err
	}
	body, err := f.Stat()
	if err != nil {
		return nil, err
	}
	trailer := binary.LittleEndian.AppendUint64([]byte(databaseBackupMagic), uint64(body.Size()))
	trailer = digest.Sum(trailer)
	if _, err = f.Write(trailer); err != nil {
		return nil, err
	}
	if err = f.Sync(); err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if err = f.Close(); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	if err = os.Link(f.Name(), target); err != nil {
		if errors.Is(err, os.ErrExist) {
			return nil, ErrAlreadyExists
		}
		return nil, err
	}
	if err = syncDirectory(filepath.Dir(target)); err != nil {
		return nil, err
	}
	cp.info.Completed = time.Now().UTC()
	cp.info.TotalBytes = st.Size()
	cp.info.Files = []BackupFile{{Path: filepath.Base(target), Size: st.Size(), SHA256: hex.EncodeToString(trailer[len(databaseBackupMagic)+8:])}}
	return &cp.info, nil
}

func (d *Database) backupCheckpoint(ctx context.Context, opts BackupOptions) (*backupSnapshot, error) {
	s := d.owner
	leave, err := d.changes.enter(ctx, true)
	if err != nil {
		return nil, err
	}
	defer leave()
	if err = d.check(ctx); err != nil {
		return nil, err
	}
	from, to, err := d.rawTimeBounds(opts.Since, opts.Until)
	if err != nil {
		return nil, err
	}
	if err = s.persistCutoff(ctx, d); err != nil {
		return nil, err
	}
	read, err := s.engine.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	info := BackupInfo{
		FormatVersion: backupFormat, StorageVersion: storageVersion, ReadVersion: read.version,
		Checkpoint: time.Now().UTC(), Database: d.name,
		Since: opts.Since, Until: opts.Until,
		Chainable: opts.Chainable || len(opts.BaseBackups) > 0,
	}
	var record databaseRecord
	item, err := read.tx.Get(databaseMetaKey(d.id))
	if err == nil {
		err = s.engine.backupLog.value(ctx, item, func(value []byte) error { return json.Unmarshal(value, &record) })
	}
	if err != nil {
		read.Close()
		return nil, err
	}
	sequence, err := read.tx.Get([]byte{4})
	if err == nil {
		err = s.engine.backupLog.value(ctx, sequence, func(value []byte) error {
			if len(value) != 8 || decodeUint64(value) < d.id {
				return ErrInvalidDatabase
			}
			info.DatabaseSequence = decodeUint64(value)
			return nil
		})
	}
	if err != nil {
		read.Close()
		return nil, err
	}
	info.databaseInstance = record.Instance
	info.Databases = []BackupDatabase{{
		ID: record.ID, Name: record.Name, Options: record.Options,
		State: record.State, ExpiredBefore: record.Floor,
	}}
	// Retention can already have partially erased a fully expired window.
	// Intersect the requested ticks with the persisted visibility floor.
	if !record.Floor.IsZero() {
		floor, _, err := d.rawTimeBounds(&record.Floor, nil)
		if err != nil {
			read.Close()
			return nil, err
		}
		from = max(from, floor)
	}
	return &backupSnapshot{read: read, info: info, database: &databaseBackupRange{
		id: d.id, clock: d.clock, windowTicks: d.state.windowTicks, from: from, to: to,
	}}, nil
}

type databaseBackupRange struct {
	id          uint64
	clock       timestampCodec
	windowTicks int64
	from, to    int64
}

// Badger v4.9.6 reports some read failures only through its shared logger.
// Match those reports to active backup reads by their physical key.
type backupReadLogger struct {
	logger.Logger
	mu     sync.Mutex
	active map[*backupReadScope]struct{}
}

type backupReadScope struct {
	prefix []byte
	exact  bool
	cancel context.CancelCauseFunc
}

func (l *backupReadLogger) watch(ctx context.Context, prefix []byte, exact bool) (context.Context, func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	scope := &backupReadScope{prefix: prefix, exact: exact, cancel: cancel}
	l.mu.Lock()
	if l.active == nil {
		l.active = make(map[*backupReadScope]struct{})
	}
	l.active[scope] = struct{}{}
	l.mu.Unlock()
	return ctx, func() {
		l.mu.Lock()
		delete(l.active, scope)
		l.mu.Unlock()
		cancel(nil)
	}
}

func (l *backupReadLogger) readError(args []any, errorIndex int) {
	if len(args) <= errorIndex {
		return
	}
	key, keyOK := args[0].([]byte)
	err, errOK := args[errorIndex].(error)
	if !keyOK || !errOK || err == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for scope := range l.active {
		if bytes.HasPrefix(key, scope.prefix) && (!scope.exact || len(key) == len(scope.prefix)) {
			scope.cancel(err)
		}
	}
}

func (l *backupReadLogger) Errorf(format string, args ...any) {
	switch {
	case strings.HasPrefix(format, "Unable to read: Key:"):
		l.readError(args, 4)
	case strings.HasPrefix(format, "Key [%x, %d]. Error while fetching value"):
		l.readError(args, 2)
	}
	l.Logger.Errorf(format, args...)
}

func (l *backupReadLogger) Warningf(format string, args ...any) {
	if strings.HasPrefix(format, "While reading key:") {
		l.readError(args, 1)
	}
	l.Logger.Warningf(format, args...)
}

func (l *backupReadLogger) value(ctx context.Context, item *badger.Item, fn func([]byte) error) error {
	ctx, stop := l.watch(ctx, item.Key(), true)
	defer stop()
	err := item.Value(fn)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

func (cp *backupSnapshot) backupDatabase(ctx context.Context, w io.Writer) error {
	scope := cp.database
	prefix := namespacePrefix(scope.id)
	tx := &namespaceTxn{raw: cp.read.tx, prefix: prefix}
	var selectedSeries map[string]struct{}
	if cp.info.Since != nil || cp.info.Until != nil {
		selectedSeries = make(map[string]struct{})
	}
	var first, last int64
	var found bool
	err := scope.walkWindows(ctx, tx, func(base string, start int64) error {
		if !found {
			first = start
			found = true
		}
		last = start
		if selectedSeries != nil {
			sid, _, _ := strings.Cut(base, "/")
			selectedSeries[sid] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if found {
		cp.info.CoveredSince = new(scope.clock.decode(first))
		if last <= math.MaxInt64-scope.windowTicks {
			cp.info.CoveredUntil = new(scope.clock.decode(last + scope.windowTicks))
		}
	}
	if cp.info.Chainable {
		if err := writeBackupKV(w, &pb.KV{Key: databaseBackupChainKey, Version: cp.info.ReadVersion}); err != nil {
			return err
		}
	}
	// The catalog lives outside the namespace. Concatenated native backup
	// streams are a sequence of frames accepted by one Badger Load call.
	keys := [][]byte{{1}, {4}, databaseNameKey(cp.info.Database), databaseMetaKey(scope.id)}
	for _, key := range []string{"_table_id", "_revision", "_delete_revision", "_delete_dirty"} {
		keys = append(keys, tx.key([]byte(key)))
	}
	for _, key := range keys {
		if err = cp.backupPrefix(ctx, w, key, true); err != nil {
			return err
		}
	}
	for _, family := range []string{"catalog/table/", "schema/", "x/", "dropped/"} {
		if err = cp.backupPrefix(ctx, w, tx.key([]byte(family)), false); err != nil {
			return err
		}
	}
	for _, family := range []string{"series/", "tag/", "table/", "meta/"} {
		if selectedSeries == nil {
			err = cp.backupPrefix(ctx, w, tx.key([]byte(family)), false)
		} else if len(selectedSeries) > 0 {
			physical := tx.key([]byte(family))
			err = cp.backupStream(ctx, w, physical, false, func(key []byte) bool {
				suffix := key[len(physical):]
				if slash := bytes.LastIndexByte(suffix, '/'); slash >= 0 {
					suffix = suffix[slash+1:]
				}
				_, ok := selectedSeries[string(suffix)]
				return ok
			})
		}
		if err != nil {
			return err
		}
	}
	// Badger prefetches values before invoking ChooseKey. Restrict each
	// data stream to a selected window before opening its iterator.
	if !found {
		return nil
	}
	firstTick, lastTick := orderTick(first), orderTick(last)
	previous := "-"
	return scope.walkWindows(ctx, tx, func(base string, start int64) error {
		prefix := backupTimePrefix(orderTick(start), firstTick, lastTick)
		if prefix != previous {
			if err := cp.backupPrefix(ctx, w, tx.key([]byte("time/"+prefix)), false); err != nil {
				return err
			}
			previous = prefix
		}
		var manifest windowManifest
		item, err := tx.Get(windowKey(base))
		if err == nil {
			err = cp.read.db.backupLog.value(ctx, item.Item, func(value []byte) error { return decodeMsg(value, &manifest) })
		}
		if err != nil {
			return fmt.Errorf("backup window %s: %w", base, err)
		}
		for _, key := range []string{"w/" + base, "q/" + base} {
			if err = cp.backupPrefix(ctx, w, tx.key([]byte(key)), true); err != nil {
				return err
			}
		}
		for _, key := range []string{"d/" + base + "/", "p/" + base + "/", blockPrefix(base, manifest.Gen)} {
			if err = cp.backupPrefix(ctx, w, tx.key([]byte(key)), false); err != nil {
				return err
			}
		}
		return nil
	})
}

// backupTimePrefix returns the widest prefix for this start whose entire
// key range fits within the selected time-index bounds.
func backupTimePrefix(start, first, last string) string {
	for n := 0; n < len(start); n++ {
		prefix := start[:n]
		suffix := len(start) - n
		if prefix+strings.Repeat("0", suffix) >= first && prefix+strings.Repeat("f", suffix) <= last {
			return prefix
		}
	}
	return start + "/"
}

func (cp *backupSnapshot) backupPrefix(ctx context.Context, w io.Writer, prefix []byte, exact bool) error {
	return cp.backupStream(ctx, w, prefix, exact, nil)
}

func (cp *backupSnapshot) backupStream(ctx context.Context, w io.Writer, prefix []byte, exact bool, selectKey func([]byte) bool) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	ctx, stop := cp.read.db.backupLog.watch(ctx, prefix, exact)
	defer stop()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stream := cp.read.db.raw.NewStreamAt(cp.read.version)
	stream.Prefix = prefix
	stream.NumGo = 1
	stream.MaxSize = 8 << 20
	// Stream.Backup installs the native encoder but drives the stream with a
	// background context. Use its iterator hook to leave the prefix on cancel.
	end := prefixEnd(prefix)
	stream.ChooseKey = func(item *badger.Item) bool {
		key := item.Key()
		return ctx.Err() != nil || ((!exact || bytes.Equal(key, prefix)) && (selectKey == nil || selectKey(key)))
	}
	stream.UseKeyToListWithThreadId = true
	stream.KeyToListWithThreadId = func(key []byte, it *badger.Iterator, _ int) (*pb.KVList, error) {
		if ctx.Err() != nil {
			it.Seek(end)
			return nil, nil
		}
		return stream.KeyToList(key, it)
	}
	stream.FinishThread = func(int) (*pb.KVList, error) { return &pb.KVList{}, nil }
	_, err := stream.Backup(backupStreamWriter{ctx: ctx, w: w, cancel: cancel}, 0)
	if cause := context.Cause(ctx); cause != nil {
		return cause
	}
	return err
}

type backupStreamWriter struct {
	ctx    context.Context
	w      io.Writer
	cancel context.CancelCauseFunc
}

func (w backupStreamWriter) Write(p []byte) (int, error) {
	if cause := context.Cause(w.ctx); cause != nil {
		return 0, cause
	}
	n, err := w.w.Write(p)
	if err == nil && n != len(p) {
		err = io.ErrShortWrite
	}
	if err != nil {
		w.cancel(err)
	}
	return n, context.Cause(w.ctx)
}

func (r databaseBackupRange) walkWindows(ctx context.Context, tx *namespaceTxn, visit func(base string, start int64) error) error {
	if r.from > r.to {
		return nil
	}
	prefix := []byte("time/")
	opts := badger.DefaultIteratorOptions
	opts.Prefix, opts.PrefetchValues = prefix, false
	it := tx.NewIterator(opts)
	defer it.Close()
	for it.Seek([]byte("time/" + orderTick(windowStart(r.from, r.windowTicks)))); it.ValidForPrefix(prefix); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		base, start, err := timeIndexBase(string(it.Item().Key()))
		if err != nil {
			return err
		}
		if start > r.to {
			break
		}
		if err := visit(base, start); err != nil {
			return err
		}
	}
	return nil
}
