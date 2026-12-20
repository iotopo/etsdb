// Package etsdb provides the public API for an embedded time-series database
// backed by Badger. A Store owns the storage engine and logical Database
// handles. Core implementation details live in internal/engine. Optional HTTP
// and replication adapters live in the httpapi and replication subpackages.
package etsdb
