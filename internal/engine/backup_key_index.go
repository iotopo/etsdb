package engine

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"os"
)

const (
	defaultBackupScratchBytes = 8 << 30
	backupIndexBuckets        = 1 << 20
	// Each record stores the next record offset, key length, live flag,
	// and value fingerprint, followed by the key. Offset zero is reserved.
	backupIndexHeaderSize = 8 + 4 + 1 + sha256.Size
	backupIndexLiveOffset = 12
)

type backupKeyIndex struct {
	file       *os.File
	heads      []int64
	end, limit int64
	keyBuf     []byte
}

func newBackupKeyIndex(dir string, limit int64) (*backupKeyIndex, error) {
	if limit == 0 {
		limit = defaultBackupScratchBytes
	}
	file, err := os.CreateTemp(dir, ".etsdb-key-index-*")
	if err != nil {
		return nil, err
	}
	buckets := int(min(int64(backupIndexBuckets), max(int64(1), limit/64)))
	return &backupKeyIndex{file: file, heads: make([]int64, buckets), end: 1, limit: limit}, nil
}

func (i *backupKeyIndex) close() {
	_ = i.file.Close()
	_ = os.Remove(i.file.Name())
}

func (i *backupKeyIndex) find(key []byte) (int, int64, [backupIndexHeaderSize]byte, error) {
	hash := sha256.Sum256(key)
	bucket := int(binary.LittleEndian.Uint64(hash[:]) % uint64(len(i.heads)))
	var h [backupIndexHeaderSize]byte
	for at := i.heads[bucket]; at != 0; at = int64(binary.LittleEndian.Uint64(h[:8])) {
		if _, err := i.file.ReadAt(h[:], at); err != nil {
			return 0, 0, h, err
		}
		if int(binary.LittleEndian.Uint32(h[8:12])) != len(key) {
			continue
		}
		i.keyBuf = i.readBuffer(len(key))
		if _, err := i.file.ReadAt(i.keyBuf, at+backupIndexHeaderSize); err != nil {
			return 0, 0, h, err
		}
		if bytes.Equal(i.keyBuf, key) {
			return bucket, at, h, nil
		}
	}
	return bucket, 0, [backupIndexHeaderSize]byte{}, nil
}

func (i *backupKeyIndex) readBuffer(size int) []byte {
	if cap(i.keyBuf) < size {
		return make([]byte, size)
	}
	return i.keyBuf[:size]
}

func (i *backupKeyIndex) put(key []byte, digest [sha256.Size]byte) error {
	bucket, at, header, err := i.find(key)
	if err != nil {
		return err
	}
	header[backupIndexLiveOffset] = 1
	copy(header[backupIndexLiveOffset+1:], digest[:])
	if at != 0 {
		_, err = i.file.WriteAt(header[backupIndexLiveOffset:], at+backupIndexLiveOffset)
		return err
	}
	size := int64(backupIndexHeaderSize + len(key))
	if size > i.limit-i.end {
		return ErrBackupScratchLimit
	}
	binary.LittleEndian.PutUint64(header[:8], uint64(i.heads[bucket]))
	binary.LittleEndian.PutUint32(header[8:12], uint32(len(key)))
	if _, err := i.file.WriteAt(header[:], i.end); err != nil {
		return err
	}
	if _, err := i.file.WriteAt(key, i.end+backupIndexHeaderSize); err != nil {
		return err
	}
	i.heads[bucket] = i.end
	i.end += size
	return nil
}

func (i *backupKeyIndex) take(key []byte) ([sha256.Size]byte, bool, error) {
	var digest [sha256.Size]byte
	_, at, header, err := i.find(key)
	if err != nil || at == 0 || header[backupIndexLiveOffset] == 0 {
		return digest, false, err
	}
	copy(digest[:], header[backupIndexLiveOffset+1:])
	_, err = i.file.WriteAt([]byte{0}, at+backupIndexLiveOffset)
	return digest, true, err
}

func (i *backupKeyIndex) remaining(ctx context.Context, visit func([]byte) error) error {
	if i.end == 1 {
		return nil
	}
	src := bufio.NewReaderSize(io.NewSectionReader(i.file, 1, i.end-1), 64<<10)
	var header [backupIndexHeaderSize]byte
	for at := int64(1); at < i.end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := io.ReadFull(src, header[:]); err != nil {
			return err
		}
		size := int(binary.LittleEndian.Uint32(header[8:12]))
		i.keyBuf = i.readBuffer(size)
		if _, err := io.ReadFull(src, i.keyBuf); err != nil {
			return err
		}
		if header[backupIndexLiveOffset] != 0 {
			if err := visit(i.keyBuf); err != nil {
				return err
			}
		}
		at += int64(backupIndexHeaderSize + size)
	}
	return nil
}
