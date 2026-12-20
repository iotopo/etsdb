// Package durable publishes metadata records without modifying the previous record before commit.
package durable

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"time"
)

type CommitError struct{ Err error }

func (e *CommitError) Error() string {
	return "metadata publication durability is uncertain: " + e.Err.Error()
}
func (e *CommitError) Unwrap() error { return e.Err }
func Write(path string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(path), ".publish-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	for attempt := 0; ; attempt++ {
		err = replace(f.Name(), path)
		if err == nil {
			break
		}
		if !transient(err) || attempt >= 99 {
			return err
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err = syncParent(filepath.Dir(path)); err != nil {
		return &CommitError{err}
	}
	return nil
}
func JSON(path string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return Write(path, b)
}
func Remove(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncParent(filepath.Dir(path))
}

func Read(path string) ([]byte, error) {
	for attempt := 0; ; attempt++ {
		b, err := os.ReadFile(path)
		if err == nil || !transient(err) || attempt >= 99 {
			return b, err
		}
		time.Sleep(10 * time.Millisecond)
	}
}
