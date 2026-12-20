package etsdb

import (
	"context"

	"github.com/iotopo/etsdb/internal/engine"
)

type (
	BackupDatabase = engine.BackupDatabase
	BackupFile     = engine.BackupFile
	BackupInfo     = engine.BackupInfo
	BackupOptions  = engine.BackupOptions
	BackupStats    = engine.BackupStats
	RestoreOptions = engine.RestoreOptions
)

func BackupOffline(ctx context.Context, source, path, database string, opts BackupOptions) (*BackupInfo, error) {
	return engine.BackupOffline(ctx, source, path, database, opts)
}

func InspectBackup(ctx context.Context, path string) (*BackupInfo, error) {
	return engine.InspectBackup(ctx, path)
}

func VerifyBackup(ctx context.Context, path string) error { return engine.VerifyBackup(ctx, path) }

// Restore loads a full Store backup into a private new engine, validates
// and recovers it through the normal open path, then publishes the new directory.
func Restore(ctx context.Context, backupDir, targetDir string) (*BackupInfo, error) {
	return engine.Restore(ctx, backupDir, targetDir)
}
