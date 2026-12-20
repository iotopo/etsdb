package engine

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/pb"
	"google.golang.org/protobuf/proto"
)

func TestIncrementChunksMatchNativeStreamVersionsAndDeletionBarriers(t *testing.T) {
	s, err := openStore(t.TempDir(), Options{}, modeCreate, false)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	ctx := t.Context()
	put := func(fn func(*badger.Txn) error) {
		t.Helper()
		if err := s.engine.update(ctx, fn); err != nil {
			t.Fatal(err)
		}
	}
	put(func(tx *badger.Txn) error {
		for _, key := range []string{"revision", "deleted", "discard", "unchanged"} {
			if err := tx.Set([]byte(key), []byte("before")); err != nil {
				return err
			}
		}
		return nil
	})
	since := ReplicationPosition(s)
	if err = SetReplicationHistoryFloor(ctx, s, since); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		put(func(tx *badger.Txn) error {
			return tx.Set([]byte("revision"), bytes.Repeat([]byte{byte('a' + i)}, 160))
		})
	}
	put(func(tx *badger.Txn) error { return tx.Delete([]byte("deleted")) })
	put(func(tx *badger.Txn) error {
		return tx.SetEntry(badger.NewEntry([]byte("discard"), []byte("after")).WithDiscard())
	})
	export, err := PrepareReplicationExport(ctx, s, since)
	if err != nil {
		t.Fatal(err)
	}
	defer export.Close()
	// Later versions cannot leak into either export at the fixed target.
	put(func(tx *badger.Txn) error { return tx.Set([]byte("revision"), []byte("after-snapshot")) })
	var oracle bytes.Buffer
	if err = export.cp.backupSince(ctx, &oracle, since); err != nil {
		t.Fatal(err)
	}
	decode := func(data []byte) map[string]*pb.KV {
		t.Helper()
		out := map[string]*pb.KV{}
		r := bytes.NewReader(data)
		for r.Len() > 0 {
			var size uint64
			if err := binary.Read(r, binary.LittleEndian, &size); err != nil {
				t.Fatal(err)
			}
			body := make([]byte, size)
			if _, err := io.ReadFull(r, body); err != nil {
				t.Fatal(err)
			}
			var list pb.KVList
			if err := proto.Unmarshal(body, &list); err != nil {
				t.Fatal(err)
			}
			for _, kv := range list.Kv {
				kv.StreamId = 0
				id := fmt.Sprintf("%x/%d", kv.Key, kv.Version)
				if out[id] != nil {
					t.Fatalf("duplicate key/version %s", id)
				}
				out[id] = kv
			}
		}
		return out
	}
	var chunks bytes.Buffer
	var cursor []byte
	frames := 0
	for {
		data, next, done, err := export.Chunk(ctx, cursor, 256)
		if err != nil {
			t.Fatal(err)
		}
		chunks.Write(data)
		frames++
		if done {
			break
		}
		if bytes.Equal(next, cursor) || frames > 50 {
			t.Fatal("chunk cursor made no progress")
		}
		cursor = next
	}
	if frames < 4 {
		t.Fatalf("did not split versions across frames: %d", frames)
	}
	want, got := decode(oracle.Bytes()), decode(chunks.Bytes())
	if len(got) != len(want) {
		t.Fatalf("chunk entries=%d native=%d", len(got), len(want))
	}
	counts := map[string]int{}
	for id, kv := range want {
		if !proto.Equal(kv, got[id]) {
			t.Fatalf("chunk/native mismatch at %s: got=%v want=%v", id, got[id], kv)
		}
		counts[string(kv.Key)]++
	}
	if counts["revision"] != 4 || counts["deleted"] != 1 || counts["discard"] != 2 || counts["unchanged"] != 0 {
		t.Fatalf("incorrect revision/deletion/barrier coverage: %v", counts)
	}
}
