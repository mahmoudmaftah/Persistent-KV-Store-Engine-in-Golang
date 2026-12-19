# Persistent key-value store in Go

An embedded key-value engine built on a log-structured merge tree, with no dependencies outside the standard library.

- **Durable writes with group commit:** concurrent writers share one disk sync.
- **Snapshots:** readers see a frozen, consistent state and never block writers.
- **Transactions:** optimistic, with snapshot isolation. If two transactions write the same key, the first to commit wins.
- **Atomic batches:** after a crash, a batch is either entirely there or entirely absent.
- **Checksums** on the log, the manifest and every block read from disk.

```go
db, err := engine.Open("data", nil)

err = db.Put([]byte("k"), []byte("v"))
value, err := db.Get([]byte("k"))

tx := db.Begin()
balance, err := tx.Get([]byte("alice"))
tx.Put([]byte("alice"), update(balance))
err = tx.Commit() // engine.ErrConflict if alice changed in the meantime
```

## How it works

```
write ──> log (one sync per group) ──> memtable ──flush──> L0 files ──compaction──> L1 files
read  ──> memtable ──> L0, newest first ──> L1 (at most one file)
```

| Part | Design |
|---|---|
| Commit | A single committer takes every waiting write, appends them to the log together and syncs once. Writes that arrive during the sync form the next group. |
| Versions | Every write gets a sequence number, and older versions stay until no snapshot can see them. |
| Memtable | Skip list with one writer and lock-free readers. |
| Files | Sorted 4 KiB blocks, an index held in memory and a Bloom filter, so a lookup usually reads one block, or none if the key is absent. |
| Compaction | Merges all L0 files with the L1 files they overlap, dropping versions and deletion markers nobody needs. Writers wait if it falls behind. |
| Recovery | The manifest is replaced atomically, then the log is replayed up to the first incomplete frame. |

## Results

Durable writes of 100-byte values. Each figure is the median of 15 one-second rounds, and the two settings take turns because the speed of the disk drifts.

| Writers | One sync per write | Group commit | Speedup | Writes per sync |
|---:|---:|---:|---:|---:|
| 1 | 872/s | 853/s | 1.0× | 1 |
| 8 | 843/s | 3,272/s | 3.9× | 4 |
| 64 | 826/s | 24,790/s | 29.5× | 32 |
| 256 | 817/s | 88,539/s | 106× | 135 |

Point reads over 1,000,000 keys, with the files in the operating system's cache:

| Readers | Key | Reads/s | p99 | Blocks read per lookup |
|---:|---|---:|---:|---:|
| 1 | present | 256,719 | 9.7 µs | 1.03 |
| 1 | absent | 1,229,049 | 2.4 µs | 0.008 |
| 8 | present | 1,098,050 | 28 µs | 0.98 |
| 8 | absent | 4,633,673 | 4.7 µs | 0.008 |

Measured on an Intel Core i7-13700HX with Go 1.22 on Linux (WSL 2, so syncs go through a virtual disk). Reproduce with `go run ./cmd/bench`.

## Testing

`go test ./...` runs, among others:

- **Crashes:** a process is killed at random moments while it writes, flushes and compacts. Every acknowledged batch must be there afterwards, complete. A run with 500 kills lost nothing (`KV_CRASHES=500 go test -run TestCrashRecovery -timeout 20m ./engine`).
- **Torn logs:** the log is cut at every possible byte, and recovery must return exactly the complete batches.
- **Damaged files:** random bits are flipped in a data file, and a read must fail rather than return a wrong value.
- **Comparison with a map:** random operations, with snapshots held across flushes and compactions, and reopening in between.
- **Transfers:** parallel transactions move money between accounts while readers check that the total never changes.

Killing a process does not empty the operating system's cache, so the crash test does not simulate a power failure. The torn-log test covers part of that case.

## HTTP server

```bash
go run ./cmd/kvserver -dir data -addr localhost:8080
curl -X PUT --data "maftah" localhost:8080/kv/name
curl localhost:8080/kv/name
curl -X DELETE localhost:8080/kv/name
```

The server has no authentication, so keep it on a trusted network.

## Limits

- Two levels only. With far more data than memory, compaction would rewrite a lot; more levels would fix that.
- There is no block cache beyond the operating system's, and no compression.
- Snapshot isolation allows write skew between transactions that write different keys.
- Only one process may open a directory at a time, and this is not enforced.

The project began in 2023 as a simpler engine, which is still in the git history. The current engine was written in December 2026.
