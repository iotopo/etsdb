package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/dgraph-io/badger/v4/pb"
	"google.golang.org/protobuf/proto"
)

var databaseBackupChainKey = []byte{9}

const badgerBackupDelete = 1 // Delete flag in Badger's native backup format.

type databaseBackupInput interface {
	io.ReaderAt
	Name() string
}

type databaseBackupPart struct {
	path         string
	offset, size int64
}

type namedBackupSection struct {
	*io.SectionReader
	path string
}

func (s namedBackupSection) Name() string { return s.path }

func databaseBackupParts(path string, additional []string, sizes []int64) ([]databaseBackupPart, error) {
	if len(sizes) == 0 {
		parts := []databaseBackupPart{{path: path}}
		for _, p := range additional {
			parts = append(parts, databaseBackupPart{path: p})
		}
		return parts, nil
	}
	if len(additional) != 0 {
		return nil, fmt.Errorf("%w: cannot combine additional files and part sizes", ErrInvalidBackup)
	}
	f, err := openDatabaseBackupFile(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	parts := make([]databaseBackupPart, 0, len(sizes))
	var offset int64
	for _, size := range sizes {
		if size <= int64(databaseBackupTrailerSize) || size > st.Size()-offset {
			return nil, ErrInvalidBackup
		}
		parts = append(parts, databaseBackupPart{path: path, offset: offset, size: size})
		offset += size
	}
	if offset != st.Size() {
		return nil, ErrInvalidBackup
	}
	return parts, nil
}

func (p databaseBackupPart) read(visit func(databaseBackupInput, databaseBackupTrailer) error) error {
	f, err := openDatabaseBackupFile(p.path)
	if err != nil {
		return err
	}
	defer f.Close()
	var input databaseBackupInput = f
	var trailer databaseBackupTrailer
	if p.size == 0 {
		trailer, err = readDatabaseBackupTrailer(f)
	} else {
		input = namedBackupSection{io.NewSectionReader(f, p.offset, p.size), p.path}
		trailer, err = readDatabaseBackupSectionTrailer(input, p.size)
	}
	if err != nil {
		return err
	}
	return visit(input, trailer)
}

type databaseBackupChain struct {
	last *BackupInfo
}

func (c *databaseBackupChain) add(info *BackupInfo) error {
	if c.last == nil {
		if info.ParentSHA256 != "" {
			return fmt.Errorf("%w: first file must be a full database backup", ErrInvalidBackup)
		}
	} else if !c.last.Chainable || info.ParentSHA256 != c.last.Files[0].SHA256 ||
		info.databaseInstance != c.last.databaseInstance || info.Database != c.last.Database ||
		info.Databases[0].ID != c.last.Databases[0].ID || info.ReadVersion < c.last.ReadVersion {
		return fmt.Errorf("%w: database backup chain does not match its predecessor", ErrInvalidBackup)
	}
	c.last = info
	return nil
}

func writeBackupKV(w io.Writer, kv *pb.KV) error {
	body, err := proto.Marshal(&pb.KVList{Kv: []*pb.KV{kv}})
	if err != nil {
		return err
	}
	var header [8]byte
	binary.LittleEndian.PutUint64(header[:], uint64(len(body)))
	if _, err = w.Write(header[:]); err != nil {
		return err
	}
	_, err = w.Write(body)
	return err
}

// Index only the latest live value of each logical backup key. Older versions
// can disappear from Badger, so compute the delta against the supplied files.
func (cp *backupSnapshot) backupDatabaseIncrement(ctx context.Context, w io.Writer, dir string, opts BackupOptions) error {
	base := opts.BaseBackups
	parts, err := databaseBackupParts(base[0], base[1:], nil)
	if err != nil {
		return err
	}
	keys, err := newBackupKeyIndex(dir, opts.MaxScratchBytes)
	if err != nil {
		return err
	}
	defer keys.close()
	var chain databaseBackupChain
	for _, part := range parts {
		var previous []byte
		err := part.read(func(input databaseBackupInput, trailer databaseBackupTrailer) error {
			info, err := scanDatabaseBackup(ctx, input, trailer, func(kv *pb.KV) error {
				if bytes.Equal(kv.Key, previous) {
					return nil
				}
				previous = append(previous[:0], kv.Key...)
				if len(kv.Meta) != 0 && kv.Meta[0]&badgerBackupDelete != 0 {
					_, _, err := keys.take(kv.Key)
					return err
				}
				digest, err := backupValueDigest(kv)
				if err != nil {
					return err
				}
				return keys.put(kv.Key, digest)
			})
			if err != nil {
				return err
			}
			return chain.add(info)
		})
		if err != nil {
			return err
		}
	}
	last := chain.last
	if !last.Chainable || last.databaseInstance != cp.info.databaseInstance ||
		last.Database != cp.info.Database || last.Databases[0].ID != cp.database.id ||
		last.ReadVersion > cp.info.ReadVersion {
		return fmt.Errorf("%w: base backup does not match the source database checkpoint", ErrInvalidBackup)
	}

	parent, err := hex.DecodeString(last.Files[0].SHA256)
	if err != nil {
		return err
	}
	cp.info.ParentSHA256 = last.Files[0].SHA256
	reader, writer := io.Pipe()
	defer reader.Close()
	done := make(chan error, 1)
	go func() {
		err := cp.backupDatabase(ctx, writer)
		_ = writer.CloseWithError(err)
		done <- err
	}()
	var previous []byte
	prefix := namespacePrefix(cp.database.id)
	err = walkDatabaseBackup(ctx, reader, -1, func(kv *pb.KV) error {
		if bytes.Equal(kv.Key, previous) {
			return nil
		}
		previous = append(previous[:0], kv.Key...)
		if bytes.Equal(kv.Key, databaseBackupChainKey) {
			kv.Value = parent
		}
		if bytes.HasPrefix(kv.Key, prefix) {
			old, existed, err := keys.take(kv.Key)
			if err != nil {
				return err
			}
			if len(kv.Meta) != 0 && kv.Meta[0]&badgerBackupDelete != 0 {
				if !existed {
					return nil
				}
			} else {
				digest, err := backupValueDigest(kv)
				if err != nil {
					return err
				}
				if existed && digest == old {
					return nil
				}
			}
		}
		return writeBackupKV(w, kv)
	})
	// Unblock the exporter on a failed scan, and join it before closing the snapshot.
	_ = reader.CloseWithError(err)
	exportErr := <-done
	// A read error may wrap the producer's original error as ErrInvalidBackup.
	if exportErr != nil && (err == nil || errors.Is(err, exportErr)) {
		return exportErr
	}
	if err != nil {
		return err
	}
	return keys.remaining(ctx, func(key []byte) error {
		return writeBackupKV(w, &pb.KV{Key: key, Version: cp.info.ReadVersion, Meta: []byte{badgerBackupDelete}})
	})
}

func backupValueDigest(kv *pb.KV) ([sha256.Size]byte, error) {
	// MVCC versions and stream IDs do not affect the restored value.
	version, stream := kv.Version, kv.StreamId
	kv.Version, kv.StreamId = 0, 0
	body, err := proto.Marshal(kv)
	kv.Version, kv.StreamId = version, stream
	return sha256.Sum256(body), err
}
