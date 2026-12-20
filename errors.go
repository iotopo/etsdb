package etsdb

import (
	"github.com/iotopo/etsdb/internal/engine"
)

var (
	ErrAlreadyExists              = engine.ErrAlreadyExists
	ErrBackupInProgress           = engine.ErrBackupInProgress
	ErrClosed                     = engine.ErrClosed
	ErrConfigMismatch             = engine.ErrConfigMismatch
	ErrDatabaseDeleting           = engine.ErrDatabaseDeleting
	ErrDatabaseDropped            = engine.ErrDatabaseDropped
	ErrDeleteInProgress           = engine.ErrDeleteInProgress
	ErrExpired                    = engine.ErrExpired
	ErrFieldTypeConflict          = engine.ErrFieldTypeConflict
	ErrInvalidArgument            = engine.ErrInvalidArgument
	ErrBackupScratchLimit         = engine.ErrBackupScratchLimit
	ErrInvalidBackup              = engine.ErrInvalidBackup
	ErrInvalidDatabase            = engine.ErrInvalidDatabase
	ErrManagedState               = engine.ErrManagedState
	ErrNotExist                   = engine.ErrNotExist
	ErrNotFound                   = engine.ErrNotFound
	ErrQueryLimitExceeded         = engine.ErrQueryLimitExceeded
	ErrReplicaAccess              = engine.ErrReplicaAccess
	ErrReplicationApplyIncomplete = engine.ErrReplicationApplyIncomplete
	ErrRestoreDurabilityUncertain = engine.ErrRestoreDurabilityUncertain
	ErrRestoreInProgress          = engine.ErrRestoreInProgress
	ErrStaleGeneration            = engine.ErrStaleGeneration
	ErrSystemDatabase             = engine.ErrSystemDatabase
	ErrSystemDatabaseConflict     = engine.ErrSystemDatabaseConflict
	ErrWriteBatchTooLarge         = engine.ErrWriteBatchTooLarge
)
