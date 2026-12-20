package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/dgraph-io/badger/v4"
)

var (
	ErrBackupInProgress   = errors.New("backup already in progress")
	ErrInvalidBackup      = errors.New("invalid backup")
	ErrBackupScratchLimit = errors.New("backup scratch space limit exceeded")
)

const backupFormat = 4

// BackupOptions selects a database and an optional half-open sampling-time range.
// The backup includes entire windows intersecting the range.
// Nil time bounds are unbounded.
type BackupOptions struct {
	Since, Until *time.Time
	// BaseBackups lists the unbounded full backup and subsequent increments,
	// oldest first. A nonempty list produces an increment against the last file.
	BaseBackups []string
	// Chainable opts an unbounded full backup into the incremental format.
	Chainable bool
	// MaxScratchBytes limits the incremental backup index. Zero uses 8 GiB.
	MaxScratchBytes int64
}

type BackupFile struct {
	Path   string
	Size   int64
	SHA256 string
}

type BackupDatabase struct {
	ID            uint64
	Name          string
	Options       DatabaseOptions
	State         string
	ExpiredBefore time.Time
}

type BackupInfo struct {
	FormatVersion, StorageVersion int
	ReadVersion                   uint64
	Checkpoint, Completed         time.Time
	Databases                     []BackupDatabase
	DatabaseSequence              uint64
	// ParentSHA256 identifies the immediately preceding file of an increment.
	ParentSHA256     string `json:",omitempty"`
	Chainable        bool   `json:",omitempty"`
	databaseInstance string
	Files            []BackupFile
	TotalBytes       int64
	Database         string     `json:",omitempty"`
	Since            *time.Time `json:",omitempty"`
	Until            *time.Time `json:",omitempty"`
	CoveredSince     *time.Time `json:",omitempty"`
	CoveredUntil     *time.Time `json:",omitempty"`
}

// ReplicationStreamInfo identifies the interval of managed versions exported
// by replication. The interval contains changes in (From, To].
type ReplicationStreamInfo struct {
	From, To       uint64
	StorageVersion int
	Completed      time.Time
}

// ReplicationExport owns a leased source checkpoint until Close.
type ReplicationExport struct {
	Info ReplicationStreamInfo
	cp   *backupSnapshot
}

func (e *ReplicationExport) Close() {
	if e != nil && e.cp != nil {
		e.cp.Close()
		e.cp = nil
	}
}

func (e *ReplicationExport) writeTo(ctx context.Context, w io.Writer) error {
	if e == nil || e.cp == nil || w == nil {
		return fmt.Errorf("open replication export and writer are required")
	}
	if err := e.cp.backupSince(ctx, w, e.Info.From); err != nil {
		return err
	}
	e.Info.Completed = time.Now().UTC()
	return nil
}

type backupTask struct {
	cancel context.CancelFunc
	done   chan struct{}
}

type backupSnapshot struct {
	read     *badgerRead
	info     BackupInfo
	database *databaseBackupRange
}

func (cp *backupSnapshot) Close() { cp.read.Close() }

// checkpoint briefly excludes mutations, including maintenance, to persist
// retention floors and bind the catalog to one managed read version. The engine
// read lease alone protects all historical KVs, even after physical cleanup.
func (s *Store) checkpoint(ctx context.Context) (*backupSnapshot, error) {
	leave, e := s.changes.enter(ctx, true)
	if e != nil {
		return nil, e
	}
	defer leave()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	databases := make([]*Database, 0, len(s.databases))
	for _, d := range s.databases {
		databases = append(databases, d)
	}
	s.mu.Unlock()
	for _, d := range databases {
		if s.businessBlocked.Load() {
			continue
		}
		if e = s.persistCutoff(ctx, d); e != nil {
			return nil, e
		}
	}
	read, e := s.engine.snapshot(ctx)
	if e != nil {
		return nil, e
	}
	cp := &backupSnapshot{read: read, info: BackupInfo{FormatVersion: backupFormat, StorageVersion: storageVersion, ReadVersion: read.version, Checkpoint: time.Now().UTC()}}
	ok := false
	defer func() {
		if !ok {
			cp.Close()
		}
	}()
	if i, e := read.tx.Get([]byte{4}); e == nil {
		b, e := i.ValueCopy(nil)
		if e != nil {
			return nil, e
		}
		if len(b) != 8 {
			return nil, ErrInvalidDatabase
		}
		cp.info.DatabaseSequence = decodeUint64(b)
	} else if !errors.Is(e, badger.ErrKeyNotFound) {
		return nil, e
	}
	it := read.tx.NewIterator(badger.DefaultIteratorOptions)
	defer it.Close()
	for it.Seek([]byte{3}); it.ValidForPrefix([]byte{3}); it.Next() {
		var r databaseRecord
		if e := it.Item().Value(func(b []byte) error { return json.Unmarshal(b, &r) }); e != nil {
			return nil, e
		}
		cp.info.Databases = append(cp.info.Databases, BackupDatabase{ID: r.ID, Name: r.Name, Options: r.Options, State: r.State, ExpiredBefore: r.Floor})
	}
	sort.Slice(cp.info.Databases, func(i, j int) bool {
		if cp.info.Databases[i].Name != cp.info.Databases[j].Name {
			return cp.info.Databases[i].Name < cp.info.Databases[j].Name
		}
		return cp.info.Databases[i].ID < cp.info.Databases[j].ID
	})
	ok = true
	return cp, nil
}

// backup writes Badger's native backup stream at the leased managed version.
// DB.Backup uses NewStream, which cannot be used with a managed database.
func (cp *backupSnapshot) backup(ctx context.Context, w io.Writer) error {
	return cp.backupSince(ctx, w, 0)
}

func (cp *backupSnapshot) backupSince(ctx context.Context, w io.Writer, since uint64) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	stream := cp.read.db.raw.NewStreamAt(cp.read.version)
	stream.SinceTs = since
	backupSince := since
	if since > 0 {
		backupSince++
	}
	stream.NumGo = 1
	stream.MaxSize = 8 << 20
	stream.LogPrefix = "ETSDB.Backup"
	_, e := stream.Backup(contextWriter{ctx: ctx, w: w}, backupSince)
	if e != nil {
		return e
	}
	return ctx.Err()
}

// exportReplicationStream writes a native Badger stream for the changes in
// (since, To]. A checkpoint fixes To and leases its history until export ends,
// so concurrent writes after the checkpoint are excluded from this package.
// The caller must persist its acknowledged position only after the receiver
// has fully applied the stream.
func (s *Store) exportReplicationStream(ctx context.Context, since uint64, w io.Writer) (ReplicationStreamInfo, error) {
	s = s.replicationCurrent()
	export, err := PrepareReplicationExport(ctx, s, since)
	if err != nil {
		return ReplicationStreamInfo{}, err
	}
	defer export.Close()
	err = export.writeTo(ctx, w)
	if err != nil {
		return ReplicationStreamInfo{}, err
	}
	return export.Info, nil
}

// PrepareReplicationExport fixes the target version and leases it for the
// caller. The returned stream covers (since, Info.To].
func PrepareReplicationExport(ctx context.Context, s *Store, since uint64) (*ReplicationExport, error) {
	s = s.replicationCurrent()
	cp, err := s.checkpoint(ctx)
	if err != nil {
		return nil, err
	}
	if since > cp.info.ReadVersion {
		cp.Close()
		return nil, fmt.Errorf("replication position %d is ahead of source version %d", since, cp.info.ReadVersion)
	}
	if since == ^uint64(0) {
		cp.Close()
		return nil, fmt.Errorf("replication position exhausted")
	}
	return &ReplicationExport{cp: cp, Info: ReplicationStreamInfo{From: since, To: cp.info.ReadVersion, StorageVersion: storageVersion}}, nil
}

type contextWriter struct {
	ctx context.Context
	w   io.Writer
}

func (w contextWriter) Write(p []byte) (int, error) {
	if e := w.ctx.Err(); e != nil {
		return 0, e
	}
	return w.w.Write(p)
}

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	return r.r.Read(p)
}

// Backup exports this database to a native backup file.
func (d *Database) Backup(ctx context.Context, path string, opts BackupOptions) (*BackupInfo, error) {
	if d.name == internalDatabaseName {
		return nil, ErrSystemDatabase
	}
	return d.owner.writeBackup(ctx, path, d, opts)
}

// BackupStore creates a snapshot of the entire Store.
func (s *Store) BackupStore(ctx context.Context, dir string) (*BackupInfo, error) {
	return s.replicationCurrent().writeBackup(ctx, dir, nil, BackupOptions{})
}

func (s *Store) writeBackup(ctx context.Context, dir string, database *Database, opts BackupOptions) (info *BackupInfo, err error) {
	opts.Since, opts.Until = cloneTime(opts.Since), cloneTime(opts.Until)
	if (opts.Chainable || len(opts.BaseBackups) > 0) && (opts.Since != nil || opts.Until != nil) {
		return nil, fmt.Errorf("%w: chainable backups cannot use sampling-time bounds", ErrInvalidBackup)
	}
	if opts.MaxScratchBytes < 0 {
		return nil, fmt.Errorf("%w: negative backup scratch limit", ErrInvalidArgument)
	}
	start := time.Now()
	m := s.monitoring
	if m != nil {
		m.mu.Lock()
		m.backup.StartedTotal++
		m.mu.Unlock()
		defer func() {
			elapsed := time.Since(start)
			m.mu.Lock()
			defer m.mu.Unlock()
			m.backup.DurationNSTotal += uint64(elapsed)
			m.backupLatency.observe(elapsed)
			if err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					m.backup.CanceledTotal++
				} else {
					m.backup.FailedTotal++
				}
			} else {
				m.backup.CompletedTotal++
				m.backup.LastSuccess = time.Now().UTC()
				m.backup.BytesWrittenTotal += uint64(info.TotalBytes)
			}
		}()
	}

	if e := ctx.Err(); e != nil {
		return nil, e
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	if s.backup != nil {
		s.mu.Unlock()
		return nil, ErrBackupInProgress
	}
	ctx, cancel := context.WithCancel(ctx)
	task := &backupTask{cancel: cancel, done: make(chan struct{})}
	s.backup = task

	s.mu.Unlock()
	defer func() {
		cancel()
		s.mu.Lock()
		s.backup = nil
		close(task.done)
		s.mu.Unlock()

	}()
	target, e := newTarget(dir)
	if e != nil {
		return nil, e
	}
	source, e := canonicalPath(s.root)
	if e != nil {
		return nil, e
	}
	if insidePath(source, target) || insidePath(target, source) {
		return nil, fmt.Errorf("backup and store paths must not contain each other")
	}
	var cp *backupSnapshot
	if database == nil {
		cp, e = s.checkpoint(ctx)
	} else {
		cp, e = database.backupCheckpoint(ctx, opts)
	}
	if e != nil {
		return nil, e
	}
	defer cp.Close()
	if database != nil {
		return cp.writeDatabaseBackupFile(ctx, target, opts)
	}
	tmp, e := os.MkdirTemp(filepath.Dir(target), ".etsdb-backup-")
	if e != nil {
		return nil, e
	}
	defer os.RemoveAll(tmp)
	f, e := os.OpenFile(filepath.Join(tmp, "data.bin"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return nil, e
	}
	defer f.Close()
	hash := sha256.New()
	writer := io.MultiWriter(f, hash)
	e = cp.backup(ctx, writer)
	if e != nil {
		return nil, e
	}
	if e = f.Sync(); e != nil {
		return nil, e
	}
	st, e := f.Stat()
	if e != nil {
		return nil, e
	}
	if e = f.Close(); e != nil {
		return nil, e
	}
	cp.info.Completed = time.Now().UTC()
	cp.info.TotalBytes = st.Size()
	cp.info.Files = []BackupFile{{"data.bin", st.Size(), hex.EncodeToString(hash.Sum(nil))}}
	b, e := json.MarshalIndent(cp.info, "", "  ")
	if e != nil {
		return nil, e
	}
	mf, e := os.OpenFile(filepath.Join(tmp, "manifest.json"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return nil, e
	}
	_, e = mf.Write(b)
	if e == nil {
		e = mf.Sync()
	}
	e = errors.Join(e, mf.Close())
	if e != nil {
		return nil, e
	}
	if e = ctx.Err(); e != nil {
		return nil, e
	}
	if e = publishDirectory(tmp, target); e != nil {
		return nil, e
	}
	return &cp.info, nil
}

func BackupOffline(ctx context.Context, source, path, database string, o BackupOptions) (info *BackupInfo, err error) {
	if e := validDatabaseName(database); e != nil {
		return nil, e
	}
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	s, e := openStoreContext(ctx, source, Options{}, modeOpen, false)
	if e != nil {
		return nil, e
	}
	defer func() { err = errors.Join(err, s.Close(context.Background())) }()
	db, err := LookupDatabase(ctx, s, database)
	if err != nil {
		return nil, err
	}
	return db.Backup(ctx, path, o)
}
func InspectBackup(ctx context.Context, path string) (*BackupInfo, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if st.IsDir() {
		return inspectBackupDirectory(ctx, path)
	}
	f, err := openDatabaseBackupFile(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return inspectDatabaseBackup(ctx, f)
}

func inspectBackupDirectory(ctx context.Context, dir string) (*BackupInfo, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	f, e := openBackupFile(dir, "manifest.json")
	if e != nil {
		return nil, e
	}
	defer f.Close()
	var info BackupInfo
	// The catalog can grow independently of data size. Decode it without the old
	// fixed 16 MiB cap, which could reject backups generated by this same Store.
	dec := json.NewDecoder(contextReader{ctx: ctx, r: f})
	if e = dec.Decode(&info); e != nil {
		return nil, errors.Join(ErrInvalidBackup, e)
	}
	var extra any
	if e = dec.Decode(&extra); e != io.EOF {
		return nil, errors.Join(ErrInvalidBackup, e)
	}
	if e = validateManifest(&info); e != nil {
		return nil, e
	}
	return &info, nil
}
func validateManifest(i *BackupInfo) error {
	if i.FormatVersion != backupFormat || i.StorageVersion != storageVersion || i.ReadVersion == 0 || len(i.Files) != 1 || i.Files[0].Path != "data.bin" || i.Files[0].Size <= 0 || len(i.Files[0].SHA256) != 64 || i.TotalBytes != i.Files[0].Size {
		return ErrInvalidBackup
	}
	if _, e := hex.DecodeString(i.Files[0].SHA256); e != nil {
		return ErrInvalidBackup
	}
	if i.Database != "" {
		if len(i.Databases) != 1 || i.Databases[0].Name != i.Database || i.Databases[0].State != "active" ||
			i.Database == internalDatabaseName ||
			(i.Since != nil && i.Until != nil && !i.Since.Before(*i.Until)) {
			return ErrInvalidBackup
		}
	} else if i.Since != nil || i.Until != nil || i.CoveredSince != nil || i.CoveredUntil != nil {
		return ErrInvalidBackup
	}
	ids := map[uint64]bool{}
	names := map[string]bool{}
	for _, d := range i.Databases {
		if d.ID == 0 || d.ID > i.DatabaseSequence || ids[d.ID] || ((d.State == "active" || d.State == "deleting") && names[d.Name]) || validDatabaseName(d.Name) != nil || d.Options.Validate() != nil || d.Options.CompressionWindow <= 0 || (d.State != "active" && d.State != "deleted" && d.State != "deleting") {
			return ErrInvalidBackup
		}
		ids[d.ID] = true
		if d.State == "active" || d.State == "deleting" {
			names[d.Name] = true
		}
	}
	return nil
}
func openBackupFile(root, name string) (*os.File, error) {
	if name != "manifest.json" && name != "data.bin" {
		return nil, ErrInvalidBackup
	}
	p := filepath.Join(root, name)
	st, e := os.Lstat(p)
	if e != nil {
		return nil, e
	}
	if !st.Mode().IsRegular() {
		return nil, ErrInvalidBackup
	}
	return os.Open(p)
}
func verifyBackupFile(ctx context.Context, f *os.File, info *BackupInfo) error {
	h := sha256.New()
	n, e := io.CopyBuffer(h, contextReader{ctx: ctx, r: f}, make([]byte, 64<<10))
	if e != nil {
		return e
	}
	if n != info.Files[0].Size || hex.EncodeToString(h.Sum(nil)) != info.Files[0].SHA256 {
		return ErrInvalidBackup
	}
	return nil
}
func VerifyBackup(ctx context.Context, path string) error {
	st, e := os.Lstat(path)
	if e != nil {
		return e
	}
	if !st.IsDir() {
		_, e = InspectBackup(ctx, path)
		return e
	}
	info, e := inspectBackupDirectory(ctx, path)
	if e != nil {
		return e
	}
	f, e := openBackupFile(path, "data.bin")
	if e != nil {
		return e
	}
	defer f.Close()
	return verifyBackupFile(ctx, f, info)
}
