# Backups, Encryption, and PITR

For small databases a nightly hot backup copied off-host (e.g. to S3 or another volume) is usually enough. Once data grows or you want to recover to a timestamp before a bad migration, turn on WAL archiving and chain incremental backups on top of a base hot backup. Pruning old backup directories and archived WAL files is up to your own retention job.

Destination paths for backups and restores have to be empty directories or not exist yet, with an existing parent directory. Restore calls return an open `*ceriumsql.Catalog` that you should close when done.

## At-rest encryption

Pass a 32-byte key in `OpenOptions.EncryptionKey`, generated with `crypto/rand` and kept outside the data directory (CeriumSQL never writes raw key bytes to disk). WAL files and new SST runs are encrypted in 64 KiB AES-256-GCM chunks, and opening an encrypted directory without the right key fails with `ceriumsql.ErrInvalidEncryptionKey`.

Live encryption and backup encryption are independent layers. Taking a backup copies the live files as they sit on disk, and passing a backup key wraps those copies a second time. If both are enabled, restoring needs both keys.

## Hot and incremental backups

Hot backups hard-link a consistent snapshot while queries keep running, including catalog metadata, roles, grants, and RLS policies:

```go
if err := db.CreateHotBackup(ctx, "/backups/base"); err != nil {
	return err
}
```

For backup-layer encryption, call `db.CreateHotBackupWithOptions(ctx, dir, ceriumsql.BackupOptions{EncryptionKey: backupKey})` instead.

Incremental backups copy only files added since the parent backup and track inherited files in `backup.manifest`. Keep the base backup and every intermediate directory until you cut a new base, because losing a middle hop breaks the chain. All encrypted hops in one chain have to share the same `backupKey`.

```go
_, err := db.CreateIncrementalBackup(ctx, "/backups/base", ceriumsql.IncrementalBackupOptions{
	Destination:   "/backups/inc-1",
	EncryptionKey: backupKey,
})
```

To restore a single hot backup or an incremental chain into a fresh directory:

```go
openOpts := ceriumsql.OpenOptions{
	Directory:     restoreDir,
	Clock:         localclock.New(),
	EncryptionKey: liveKey, // nil if the source DB wasn't encrypted
}

// Single backup (use RestoreEncryptedCheckpoint if backupKey was set)
restored, err := ceriumsql.RestoreCheckpoint(ctx, "/backups/base", openOpts)

// Incremental chain
restored, err = ceriumsql.RestoreIncremental(ctx, []string{
	"/backups/base",
	"/backups/inc-1",
	"/backups/inc-2",
}, ceriumsql.IncrementalRestoreOptions{
	Open:          openOpts,
	EncryptionKey: backupKey,
})
```

## WAL archiving

Enable WAL archiving before taking your base backup so there is no gap between the snapshot and the first archived segment. You can configure `WALArchiveDir` and `WALArchiveKey` in `OpenOptions` or turn it on later:

```go
err := db.EnableWALArchive(ctx, "/backups/wal", archiveKey)
```

Unretired local WAL segments are copied right away, and new commits are archived before their local files can be pruned. If `WALArchiveKey` is empty, an encrypted database archives with its live key and an unencrypted one writes plaintext WAL files.

A few caveats if you archive to shared storage:

- Archive writes never overwrite an existing WAL file or its metadata sidecar (`os.ErrExist` on a race). On Linux without hard links it falls back to `renameat2` (`RENAME_NOREPLACE`). Put shared archives on a filesystem that supports hard links or atomic no-replace renames, otherwise publication fails instead of overwriting.
- If an archived WAL file disappears while its metadata sidecar is still on disk, retries only recreate it when the local WAL reproduces the exact size and SHA-256 recorded in the sidecar. That works for plaintext archives and archives using the live encryption key, not when a separate `WALArchiveKey` is set because each archived file gets a fresh random salt. In that case repair fails with `storage.ErrCorruptStorage` without modifying the sidecar, and you'll have to pull the missing file from backup.

## Point-in-Time Recovery (PITR)

`RestorePITR` replays contiguous archived WAL on top of a base backup up to `targetTS` (a `clock.Instant` from the source database's clock, such as a timestamp your app logged earlier):

```go
restored, result, err := ceriumsql.RestorePITR(ctx, "/backups/base", "/backups/wal", targetTS, ceriumsql.PITRRestoreOptions{
	Open:          openOpts,
	EncryptionKey: backupKey,
	WALArchiveKey: archiveKey,
})
if err != nil {
	return err
}
defer restored.Close()

log.Printf("recovered through commit %d (log pos %d)",
	result.RecoveredCommitTS, result.RecoveredLogPosition)
```

For an incremental chain, call `RestorePITRFromChain` with the directory slice instead of `"/backups/base"`. Pass `WALArchiveKey` explicitly when it differs from `EncryptionKey`, and if the source DB raised `Compaction.WALBytes`, pass the same limit in `openOpts` or restore will reject larger WAL segments.

PITR rejects targets earlier than the base snapshot, gaps in the WAL sequence, and corrupt segments. Check `result` after restore to see the actual last commit recovered.
