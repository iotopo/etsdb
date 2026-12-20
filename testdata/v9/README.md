# Frozen v9 compatibility fixture

`backup/` was produced by the actual pre-Truncate code at commit
`94af04a3c93aad24a89d4bb466fd3f92a08c3579`, using Go 1.26.0 and `generate.go`.
It is a native backup with storage version 9 and backup format 4. The fixture is
21,204 bytes of native backup data; its checksum and metadata are in the manifest.
It was not produced by changing a current store's version byte.

The `compat` database uses millisecond precision and contains:

- `metrics`: compressed rows, later packed deltas, a complete-row overwrite,
  a point tombstone, and two tag series; seven samples remain visible.
- `empty`: an active table with its integer schema retained after deleting its
  sole sample.
- `dropped`: a retained table-instance tombstone and its old recovery evidence.

Compatibility tests load the frozen native KVs directly into Badger before the
new program opens the existing directory, and independently restore the backup
through the public API. They then exercise range truncation, historical writes,
compaction, and a new backup/restore roundtrip while retaining format version 9.
The earlier `x/<revision>` tombstone layout is also covered separately.

To regenerate, extract the recorded commit into an isolated directory, copy
`generate.go` to `cmd/v9fixture/main.go` there, and run:

```sh
go run ./cmd/v9fixture <new-store-directory> <new-backup-directory>
```

The generator rejects builds that already have Truncate. Keep this fixture
frozen when changing current storage code; generated IDs and checkpoint times
are intentionally not byte-for-byte reproducible.
