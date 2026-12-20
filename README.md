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

The design and the experiments are described in a [short report](report/report.pdf).

## How it works

```
write ──> log (one sync per group) ──> memtable ──flush──> L0 ──compaction──> L1 ──> ... ──> L6
read  ──> memtable ──> L0, newest first ──> at most one file in each deeper level
```

| Part | Design |
|---|---|
| Commit | The first waiting writer becomes the leader: it appends everyone's writes to the log, syncs once, then hands over. It waits for writers that were active a moment ago, for at most a tenth of a sync. |
| Log | Files are filled in advance and reused, so a commit overwrites existing bytes and the file system has no new file size to record. Checksums include the log's number, so old records are never mistaken for new ones. |
| Versions | Every write gets a sequence number, and older versions stay until no snapshot can see them. |
| Memtable | Skip list with one writer and lock-free readers. |
| Files | Sorted 4 KiB blocks, an index held in memory and a Bloom filter, so a lookup usually reads one block, or none if the key is absent. Small levels get more filter bits per key, after [Monkey](https://doi.org/10.1145/3035918.3064054). |
| Compaction | Each level holds up to 10 times more than the one above. A level that is too large pushes down the file that overlaps the least data below. Versions and deletion markers nobody needs are dropped. Writers wait if it falls behind. |
| Recovery | The manifest is replaced atomically, then the log is replayed up to the first incomplete record. A missing sequence number anywhere else is reported as corruption. |

## Results

### YCSB

[YCSB](https://github.com/brianfrankcooper/YCSB) workloads with 1,000,000 rows of 1 KB and 64 clients, every write durable. Operations per second:

| Workload | This engine | [Pebble](https://github.com/cockroachdb/pebble) | [Badger](https://github.com/dgraph-io/badger) | [bbolt](https://github.com/etcd-io/bbolt) |
|---|---:|---:|---:|---:|
| A: 50% reads, 50% updates | **27,512** | 14,304 | 592 | 7,035 |
| B: 95% reads, 5% updates | **214,589** | 169,790 | 5,605 | 69,776 |
| C: reads only | **912,747** | 701,126 | 370,434 | 661,430 |
| D: reads of recent rows, 5% inserts | **208,712** | 185,590 | 4,008 | 63,780 |
| E: scans of up to 100 rows, 5% inserts | 38,892 | 42,293 | 4,682 | **47,958** |
| F: 50% reads, 50% read-modify-write | **26,029** | 16,173 | 598 | 6,930 |

Without syncing, and with 16 clients, this engine leads in A, B, C and F, and Pebble leads in D (by 2%) and E (by 23%).

### Durable writes

100-byte values, random keys, writes per second:

| Writers | This engine | Pebble | Badger | bbolt |
|---:|---:|---:|---:|---:|
| 1 | **1,850** | 752 | 1,325 | 872 |
| 8 | **13,093** | 3,159 | 1,612 | 603 |
| 64 | **26,125** | 7,645 | 502 | 3,376 |
| 256 | **86,203** | 45,278 | 485 | 11,249 |

What sharing syncs brings, in a separate run:

| Writers | One sync per write | Group commit | Speedup | Writes per sync |
|---:|---:|---:|---:|---:|
| 1 | 518/s | 515/s | 1.0× | 1 |
| 8 | 451/s | 3,431/s | 7.6× | 8 |
| 64 | 437/s | 25,550/s | 57× | 64 |
| 256 | 437/s | 85,977/s | 195× | 251 |

### Loading and lookups

| | This engine | Pebble | Badger | bbolt |
|---|---:|---:|---:|---:|
| Load 1M keys in random order, keys/s | 589,465 | **729,704** | 350,893 | 124,133 |
| Load 10M keys, keys/s | 163,148 | 146,097 | **387,273** | 69,966 |
| Bytes written per byte loaded, 10M keys | 10.6 | 8.8 | **6.2** | 31.0 |
| Lookups/s, key present, 1 reader | 209,725 | 240,050 | 174,762 | **506,406** |
| Lookups/s, key present, 8 readers | 1,129,999 | **1,237,048** | 442,448 | 928,461 |
| Lookups/s, key absent, 8 readers | **3,637,432** | 1,137,382 | 577,461 | 893,194 |

### How to read these numbers

- Measured on one laptop: Intel Core i7-13700HX, Go 1.22, Linux under WSL 2, where syncs go through a virtual disk. The cost of a sync decides most of the write results, so they can differ on other disks.
- The speed of the disk drifts, so the engines take turns in short rounds, and each figure is the median over the rounds.
- Compression is off everywhere. Pebble gets the same filter size (10 bits per key), and Pebble and Badger get a block cache as large as the data or larger. Everything else is left at its default.
- The data fits in memory. The other engines are built for far larger databases and offer many more features.

Reproduce with `go run ./cmd/bench` and, in the `compare` directory, `go run .`.

## Testing

`go test ./...` runs, among others:

- **Crashes:** a process is killed at random moments while it writes, flushes and compacts. Every acknowledged batch must be there afterwards, complete. A run with 500 kills lost nothing (`KV_CRASHES=500 go test -run TestCrashRecovery -timeout 20m ./engine`).
- **Torn logs:** the log is cut at every possible byte, and recovery must return exactly the complete batches. Records left over in a reused log must be ignored, and a lost log must be detected.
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

- Deleted data in the deepest level stays on disk until compaction reaches it.
- Compaction and flushing use one thread each.
- There is no block cache beyond the operating system's, and no compression.
- Snapshot isolation allows write skew between transactions that write different keys.
- Only one process may open a directory at a time, and this is not enforced.

The project began in 2023 as a simpler engine, which is still in the git history. The current engine was written in December 2026.
