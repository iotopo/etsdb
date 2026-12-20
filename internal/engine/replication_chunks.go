package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/pb"
	"github.com/iotopo/etsdb/internal/durable"
	"google.golang.org/protobuf/proto"
)

// Chunk returns an independently loadable native frame at the export's leased
// snapshot. Cursor is an exclusive physical-key boundary, not a timeline ACK.
type chunkCursor struct {
	Key     []byte `json:"key"`
	Version uint64 `json:"version"`
	Stop    bool   `json:"stop"`
}

// Badger v4 encodes deletion and discard-earlier-versions in Item metadata.
// These are part of its v4 native KV stream format; transaction bits are
// intentionally not reproduced when exporting a committed Item.
const (
	badgerMetaDelete                 byte = 1 << 0
	badgerMetaDiscardEarlierVersions byte = 1 << 2
)

func replicationKV(item *badger.Item) (*pb.KV, *pb.KV, error) {
	var value []byte
	if !item.IsDeletedOrExpired() {
		var err error
		value, err = item.ValueCopy(nil)
		if err != nil {
			return nil, nil, err
		}
	}
	meta := byte(0)
	if item.ExpiresAt() == 0 && item.IsDeletedOrExpired() {
		meta |= badgerMetaDelete
	}
	var barrier *pb.KV
	if item.DiscardEarlierVersions() {
		meta |= badgerMetaDiscardEarlierVersions
		barrier = &pb.KV{Key: item.KeyCopy(nil), Version: item.Version() - 1, Meta: []byte{badgerMetaDelete}}
	}
	kv := &pb.KV{
		Key:       item.KeyCopy(nil),
		Value:     value,
		UserMeta:  []byte{item.UserMeta()},
		Version:   item.Version(),
		ExpiresAt: item.ExpiresAt(),
		Meta:      []byte{meta},
	}
	return kv, barrier, nil
}

func (e *ReplicationExport) Chunk(ctx context.Context, cursor []byte, limit int64) ([]byte, []byte, bool, error) {
	if e == nil || e.cp == nil || limit < 16 {
		return nil, nil, false, fmt.Errorf("invalid chunk request")
	}
	var cur chunkCursor
	if len(cursor) > 0 {
		if err := json.Unmarshal(cursor, &cur); err != nil {
			return nil, nil, false, err
		}
	}
	opts := badger.DefaultIteratorOptions
	opts.AllVersions = e.Info.From > 0
	opts.SinceTs = e.Info.From
	opts.PrefetchValues = false
	it := e.cp.read.tx.NewIterator(opts)
	defer it.Close()
	if len(cur.Key) == 0 {
		it.Rewind()
	} else {
		it.Seek(cur.Key)
		for it.Valid() && bytes.Equal(it.Item().Key(), cur.Key) && (cur.Stop || it.Item().Version() >= cur.Version) {
			it.Next()
		}
	}
	list := &pb.KVList{}
	size := int64(8)
	target := min(limit, int64(8<<20))
	next := append([]byte(nil), cursor...)
	for it.Valid() {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, err
		}
		item := it.Item()
		key := item.KeyCopy(nil)
		if e.Info.From > 0 && item.Version() <= e.Info.From {
			for it.Valid() && bytes.Equal(it.Item().Key(), key) {
				it.Next()
			}
			continue
		}
		if e.Info.From == 0 && item.IsDeletedOrExpired() {
			it.Next()
			continue
		}
		kv, barrier, err := replicationKV(item)
		if err != nil {
			return nil, nil, false, err
		}
		entries := []*pb.KV{kv}
		if barrier != nil && e.Info.From > 0 {
			entries = append(entries, barrier)
		}
		entrySize := int64(proto.Size(&pb.KVList{Kv: entries}))
		if size+entrySize > target && len(list.Kv) > 0 {
			break
		}
		if size+entrySize > limit {
			return nil, nil, false, fmt.Errorf("one stored KV exceeds transfer frame limit")
		}
		list.Kv = append(list.Kv, entries...)
		size += entrySize
		stop := e.Info.From == 0 || item.DiscardEarlierVersions() || item.IsDeletedOrExpired()
		cur = chunkCursor{Key: key, Version: item.Version(), Stop: stop}
		next, _ = json.Marshal(cur)
		it.Next()
		if stop {
			for it.Valid() && bytes.Equal(it.Item().Key(), key) {
				it.Next()
			}
		}
	}
	body, err := proto.Marshal(list)
	if err != nil {
		return nil, nil, false, err
	}
	frame := binary.LittleEndian.AppendUint64(nil, uint64(len(body)))
	return append(frame, body...), next, !it.Valid(), nil
}

// ReplicationBuild imports into a private generation. No catalog or timeline
// position is exposed until all chunks are durable and Finish validates it.
type ReplicationBuild struct {
	raw  *badger.DB
	path string
	opts Options
}

func OpenReplicationBuild(path string, opts Options) (*ReplicationBuild, error) {
	if err := opts.Validate(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(path, 0700); err != nil {
		return nil, err
	}
	raw, err := badger.OpenManaged(opts.badgerOptions(path, opts.Logger).WithSyncWrites(true))
	if err != nil {
		return nil, err
	}
	return &ReplicationBuild{raw: raw, path: path, opts: opts}, nil
}
func (b *ReplicationBuild) Load(ctx context.Context, data []byte, target uint64) error {
	if err := b.raw.Load(contextReader{ctx: ctx, r: bytes.NewReader(data)}, 1); err != nil {
		return err
	}
	if b.raw.MaxVersion() > target {
		return fmt.Errorf("chunk exceeds snapshot position")
	}
	if err := b.raw.Sync(); err != nil {
		return err
	}
	return ctx.Err()
}
func (b *ReplicationBuild) Close() error {
	if b.raw == nil {
		return nil
	}
	err := b.raw.Close()
	b.raw = nil
	return err
}
func (b *ReplicationBuild) Finish(ctx context.Context, target, floor uint64) (*Store, error) {
	if err := b.Close(); err != nil {
		return nil, err
	}
	if floor > 0 {
		pin := binary.BigEndian.AppendUint64(nil, floor)
		if err := durable.Write(filepath.Join(b.path, "replication.floor"), pin); err != nil {
			return nil, err
		}
	}
	db, err := OpenForReplication(b.path, b.opts)
	if err != nil {
		return nil, err
	}
	db.engine.mu.Lock()
	if db.engine.version < target {
		db.engine.version = target
	}
	if db.engine.allocated < target {
		db.engine.allocated = target
	}
	db.engine.mu.Unlock()
	if err = ctx.Err(); err != nil {
		_ = db.Close(context.Background())
		return nil, err
	}
	return db, nil
}
