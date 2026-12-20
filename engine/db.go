package engine

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Options struct {
	// MemtableBytes is the size at which the memtable is flushed (default 4 MiB).
	MemtableBytes int64
	// L0Trigger is the number of L0 files that starts a compaction (default 4).
	L0Trigger int
	// TableBytes is the target size of the files below L0 (default 4 MiB).
	TableBytes uint64
	// BaseLevelBytes is the size at which L1 starts to move into L2 (default
	// 64 MiB). Each level below may hold 10 times more than the one above.
	BaseLevelBytes int64
	// NoSync acknowledges writes before they reach the disk. A process crash
	// loses nothing; a power failure can lose recent writes.
	NoSync bool
	// NoGroupCommit gives every write its own fsync. It exists to measure
	// what group commit saves.
	NoGroupCommit bool
}

// Stats are cumulative counters.
type Stats struct {
	Commits, Syncs, Flushes, Compactions atomic.Int64
	BloomSkips, BlockReads               atomic.Int64
}

const (
	maxGroup      = 512
	maxGroupBytes = 4 << 20
	stallFactor   = 3 // writes wait when L0 reaches stallFactor*L0Trigger files
)

type writeRequest struct {
	batch   *Batch
	txn     bool   // fail if a written key changed after snapSeq
	snapSeq uint64 // snapshot the transaction read from
	done    chan outcome
}

// outcome ends a wait in submit: the write is finished, or its goroutine must
// take over as the leader.
type outcome struct {
	err  error
	lead bool
}

// DB is safe for concurrent use.
type DB struct {
	dir   string
	opts  Options
	stats Stats

	// mu guards the fields below. A memtable is only replaced with mu held, so
	// a reader holding it gets memtables, files and visible that agree.
	mu        sync.RWMutex
	cond      *sync.Cond
	mem, imm  *memtable
	immLogNum uint64   // once imm is flushed, logs below this are obsolete
	oldLogs   []uint64 // full logs, oldest first
	spareLog  uint64   // an obsolete log to reuse, or 0
	version   *version
	snapshots map[*Snapshot]struct{}
	fatal     error
	closed    bool

	visible  atomic.Uint64 // newest committed sequence number
	nextFile atomic.Uint64

	manifestMu sync.Mutex
	logNum     uint64
	flushedSeq uint64

	// queueMu guards the writes waiting to be committed. At most one writer is
	// the leader, which commits for all the others.
	queueMu sync.Mutex
	queue   []*writeRequest
	leading bool
	closing bool
	idle    *sync.Cond    // signaled when there is no leader
	awaited int           // if positive, the leader waits for this many writes
	arrived chan struct{} // tells the leader that they are there

	// Owned by the leader.
	log      *wal
	lastSync time.Duration
	expected int // writers active at the end of the last sync

	workers   sync.WaitGroup
}

// Open opens or creates a database, replaying the log if it was not closed
// cleanly. Only one process may have a directory open at a time.
func Open(dir string, opts *Options) (*DB, error) {
	db := &DB{
		dir:       dir,
		arrived:   make(chan struct{}, 1),
		snapshots: map[*Snapshot]struct{}{},
	}
	if opts != nil {
		db.opts = *opts
	}
	if db.opts.MemtableBytes <= 0 {
		db.opts.MemtableBytes = 4 << 20
	}
	if db.opts.L0Trigger <= 0 {
		db.opts.L0Trigger = 4
	}
	if db.opts.TableBytes == 0 {
		db.opts.TableBytes = 4 << 20
	}
	if db.opts.BaseLevelBytes <= 0 {
		db.opts.BaseLevelBytes = 64 << 20
	}
	db.cond = sync.NewCond(&db.mu)
	db.idle = sync.NewCond(&db.queueMu)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if err := db.recover(); err != nil {
		if db.version != nil {
			db.version.unref()
		}
		return nil, err
	}
	db.workers.Add(2)
	go db.flushLoop()
	go db.compactLoop()
	return db, nil
}

func (db *DB) openTables(nums []uint64) ([]*table, error) {
	var ts []*table
	for _, n := range nums {
		t, err := openTable(tablePath(db.dir, n), n, &db.stats)
		if err != nil {
			closeTables(ts)
			return nil, err
		}
		ts = append(ts, t)
	}
	return ts, nil
}

func closeTables(ts []*table) {
	for _, t := range ts {
		t.file.Close()
	}
}

func (db *DB) recover() error {
	m, err := readManifest(db.dir)
	if err != nil {
		return err
	}
	db.nextFile.Store(m.NextFile)
	db.logNum, db.flushedSeq = m.LogNum, m.LastSeq
	var files levels
	for i, nums := range m.Levels {
		if files[i], err = db.openTables(nums); err != nil {
			for _, opened := range files {
				closeTables(opened)
			}
			return err
		}
	}
	db.version = newVersion(files)

	logs, err := db.cleanDir(m)
	if err != nil {
		return err
	}
	db.mem = newMemtable()
	seq := m.LastSeq
	for _, n := range logs {
		err := replayWAL(logPath(db.dir, n), n, func(first uint64, ops []op) error {
			// Only the end of the last log may be missing.
			if first != seq+1 {
				return fmt.Errorf("%w: log %d starts at write %d, but the last one found before it is %d", ErrCorrupt, n, first, seq)
			}
			db.apply(first, ops)
			seq += uint64(len(ops))
			return nil
		})
		if err != nil {
			return err
		}
	}
	db.visible.Store(seq)

	// Persist what was replayed, then switch to a fresh log.
	var added []*table
	it := db.mem.iterator()
	if it.first(); it.valid() {
		if added, err = db.writeTables(it, &versionFilter{boundaries: []uint64{seq}}, 0, bloomBits(db.version.levelsBelow(0))); err != nil {
			return err
		}
	}
	num := db.newFileNum()
	if db.log, err = createWAL(logPath(db.dir, num), num, db.logFill()); err != nil {
		closeTables(added)
		return err
	}
	db.mem = newMemtable()
	err = db.install(func(l *levels) { l[0] = append(added, l[0]...) }, num, seq, nil)
	if err != nil {
		db.log.close()
		return err
	}
	for _, n := range logs {
		if err := os.Remove(logPath(db.dir, n)); err != nil {
			return err
		}
	}
	return nil
}

// logFill is the size a log gets in advance.
func (db *DB) logFill() int64 {
	if db.opts.NoSync {
		return 0
	}
	return db.opts.MemtableBytes
}

// cleanDir deletes files left behind by a crash and returns the logs to replay.
func (db *DB) cleanDir(m *manifest) ([]uint64, error) {
	files, err := os.ReadDir(db.dir)
	if err != nil {
		return nil, err
	}
	live := slices.Concat(m.Levels[:]...)
	var logs []uint64
	for _, f := range files {
		path := filepath.Join(db.dir, f.Name())
		ext := filepath.Ext(path)
		if f.Name() == "MANIFEST.tmp" {
			if err := os.Remove(path); err != nil {
				return nil, err
			}
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSuffix(f.Name(), ext), 10, 64)
		if err != nil || ext != ".sst" && ext != ".wal" {
			continue
		}
		if n >= db.nextFile.Load() {
			db.nextFile.Store(n + 1)
		}
		switch {
		case ext == ".wal" && n >= m.LogNum:
			logs = append(logs, n)
		case ext == ".wal", !slices.Contains(live, n):
			if err := os.Remove(path); err != nil {
				return nil, err
			}
		}
	}
	slices.Sort(logs)
	return logs, nil
}

func (db *DB) newFileNum() uint64 { return db.nextFile.Add(1) - 1 }

func (db *DB) apply(first uint64, ops []op) {
	for i, o := range ops {
		db.mem.add(entry{key: o.key, seq: first + uint64(i), kind: o.kind, value: o.value})
	}
}

func (db *DB) Put(key, value []byte) error {
	b := new(Batch)
	b.Put(key, value)
	return db.Write(b)
}

func (db *DB) Delete(key []byte) error {
	b := new(Batch)
	b.Delete(key)
	return db.Write(b)
}

// Write applies a batch atomically and returns once it is durable.
func (db *DB) Write(b *Batch) error { return db.submit(&writeRequest{batch: b}) }

func (db *DB) submit(r *writeRequest) error {
	if r.batch.Len() == 0 {
		return nil
	}
	if err := r.batch.validate(); err != nil {
		return err
	}
	r.done = make(chan outcome, 1)
	db.queueMu.Lock()
	if db.closing {
		db.queueMu.Unlock()
		return ErrClosed
	}
	db.queue = append(db.queue, r)
	if db.awaited > 0 && len(db.queue) >= db.awaited {
		db.awaited = 0
		db.arrived <- struct{}{}
	}
	lead := !db.leading
	db.leading = true
	db.queueMu.Unlock()
	if !lead {
		if o := <-r.done; !o.lead {
			return o.err
		}
	}

	// This write is the first in the queue, so it belongs to the group.
	db.commitGroup(db.gather())
	db.queueMu.Lock()
	if len(db.queue) > 0 {
		db.queue[0].done <- outcome{lead: true}
	} else {
		db.leading = false
		db.idle.Broadcast()
	}
	db.queueMu.Unlock()
	return (<-r.done).err
}

// gather takes the writes that share the next fsync. The writers released by
// the last one are often about to write again. Starting without them would
// split the writers into two halves that take turns, so the leader waits for
// as many writes as were pending before, but for no more than a tenth of an
// fsync. A lone writer never waits.
func (db *DB) gather() []*writeRequest {
	db.queueMu.Lock()
	defer db.queueMu.Unlock()
	if len(db.queue) < db.expected && !db.opts.NoGroupCommit {
		db.awaited = db.expected
		db.queueMu.Unlock()
		timer := time.NewTimer(db.lastSync / 10)
		select {
		case <-db.arrived:
		case <-timer.C:
		}
		timer.Stop()
		db.queueMu.Lock()
		if db.awaited == 0 { // the writes may have arrived after the timeout
			select {
			case <-db.arrived:
			default:
			}
		}
		db.awaited = 0
	}
	n, size := 1, db.queue[0].batch.size()
	for !db.opts.NoGroupCommit && n < min(len(db.queue), maxGroup) && size < maxGroupBytes {
		size += db.queue[n].batch.size()
		n++
	}
	group := slices.Clone(db.queue[:n])
	db.queue = slices.Delete(db.queue, 0, n)
	return group
}

func reply(group []*writeRequest, err error) {
	for _, r := range group {
		r.done <- outcome{err: err}
	}
}

func (db *DB) commitGroup(group []*writeRequest) {
	if err := db.makeRoom(); err != nil {
		reply(group, err)
		return
	}

	next := db.visible.Load() + 1
	var accepted []*writeRequest
	var firsts []uint64
	written := map[string]struct{}{}
	hasTxn := slices.ContainsFunc(group, func(r *writeRequest) bool { return r.txn })
	for _, r := range group {
		if r.txn {
			if err := db.checkConflicts(r, written); err != nil {
				r.done <- outcome{err: err}
				continue
			}
		}
		if hasTxn {
			for _, o := range r.batch.ops {
				written[string(o.key)] = struct{}{}
			}
		}
		db.log.add(next, r.batch.ops)
		accepted, firsts = append(accepted, r), append(firsts, next)
		next += uint64(r.batch.Len())
	}
	if len(accepted) == 0 {
		return
	}
	start := time.Now()
	if err := db.log.commit(!db.opts.NoSync); err != nil {
		// After a failed write or fsync the state of the log is unknown, so
		// no later write may be acknowledged.
		err = fmt.Errorf("engine: log write failed: %w", err)
		db.setFatal(err)
		reply(accepted, err)
		return
	}
	if !db.opts.NoSync {
		db.stats.Syncs.Add(1)
		db.lastSync = time.Since(start)
		db.queueMu.Lock()
		db.expected = min(len(group)+len(db.queue), maxGroup)
		db.queueMu.Unlock()
	}
	db.stats.Commits.Add(int64(len(accepted)))
	for i, r := range accepted {
		db.apply(firsts[i], r.batch.ops)
	}
	db.visible.Store(next - 1)
	reply(accepted, nil)
}

// checkConflicts implements first-committer-wins: a transaction aborts if any
// key it writes has changed since its snapshot.
func (db *DB) checkConflicts(r *writeRequest, written map[string]struct{}) error {
	for _, o := range r.batch.ops {
		if _, ok := written[string(o.key)]; ok {
			return ErrConflict
		}
		e, ok, err := db.lookup(o.key, maxSeq)
		if err != nil {
			return err
		}
		if ok && e.seq > r.snapSeq {
			return ErrConflict
		}
	}
	return nil
}

// makeRoom rotates a full memtable, waiting if flushes or compactions lag.
func (db *DB) makeRoom() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.fatal == nil && db.mem.bytes.Load() < db.opts.MemtableBytes {
		return nil
	}
	for db.fatal == nil && !db.closed && (db.imm != nil || len(db.version.levels[0]) >= stallFactor*db.opts.L0Trigger) {
		db.cond.Wait()
	}
	if db.fatal != nil {
		return db.fatal
	}
	if db.closed {
		return ErrClosed
	}
	next, err := db.rotateLog()
	if err != nil {
		db.fatal = fmt.Errorf("engine: log rotation failed: %w", err)
		db.cond.Broadcast()
		return db.fatal
	}
	db.log = next
	db.imm, db.mem, db.immLogNum = db.mem, newMemtable(), next.num
	db.cond.Broadcast()
	return nil
}

func (db *DB) rotateLog() (*wal, error) {
	// The old log must be durable before a newer one can hold data.
	if db.opts.NoSync {
		if err := db.log.file.Sync(); err != nil {
			return nil, err
		}
	}
	num := db.newFileNum()
	var next *wal
	var err error
	if db.spareLog != 0 {
		next, err = reuseWAL(logPath(db.dir, db.spareLog), logPath(db.dir, num), num)
		db.spareLog = 0
	} else {
		next, err = createWAL(logPath(db.dir, num), num, db.logFill())
	}
	if err != nil {
		return nil, err
	}
	if err := syncDir(db.dir); err != nil {
		next.close()
		return nil, err
	}
	db.log.close()
	db.oldLogs = append(db.oldLogs, db.log.num)
	return next, nil
}

func (db *DB) setFatal(err error) {
	db.mu.Lock()
	if db.fatal == nil {
		db.fatal = err
	}
	db.cond.Broadcast()
	db.mu.Unlock()
}

type readState struct {
	mem, imm *memtable
	version  *version
	seq      uint64
}

func (db *DB) acquire() (readState, error) {
	db.mu.RLock()
	defer db.mu.RUnlock()
	if db.closed {
		return readState{}, ErrClosed
	}
	s := readState{db.mem, db.imm, db.version, db.visible.Load()}
	s.version.refs.Add(1)
	return s, nil
}

// lookup finds the newest version of key at or below seq; maxSeq means the
// latest committed state.
func (db *DB) lookup(key []byte, seq uint64) (entry, bool, error) {
	s, err := db.acquire()
	if err != nil {
		return entry{}, false, err
	}
	defer s.version.unref()
	seq = min(seq, s.seq)
	if e, ok := s.mem.get(key, seq); ok {
		return e, true, nil
	}
	if s.imm != nil {
		if e, ok := s.imm.get(key, seq); ok {
			return e, true, nil
		}
	}
	return s.version.get(key, seq)
}

func (db *DB) get(key []byte, seq uint64) ([]byte, error) {
	e, ok, err := db.lookup(key, seq)
	if err != nil {
		return nil, err
	}
	if !ok || e.kind == kindDelete {
		return nil, ErrNotFound
	}
	return append([]byte{}, e.value...), nil
}

// Get returns the latest committed value, or ErrNotFound.
func (db *DB) Get(key []byte) ([]byte, error) { return db.get(key, maxSeq) }

// Scan calls fn for each live key in [start, end) in order, all from one
// consistent state, until fn returns false. A nil end means no upper bound.
// The slices passed to fn must not be modified or kept.
func (db *DB) Scan(start, end []byte, fn func(key, value []byte) bool) error {
	return db.scan(start, end, maxSeq, fn)
}

func (db *DB) scan(start, end []byte, seq uint64, fn func(key, value []byte) bool) error {
	s, err := db.acquire()
	if err != nil {
		return err
	}
	defer s.version.unref()
	seq = min(seq, s.seq)
	its := []iterator{s.mem.iterator()}
	if s.imm != nil {
		its = append(its, s.imm.iterator())
	}
	for _, t := range s.version.levels[0] {
		if end != nil && bytes.Compare(t.smallest, end) >= 0 || bytes.Compare(t.largest, start) < 0 {
			continue
		}
		its = append(its, t.iterator())
	}
	for _, files := range s.version.levels[1:] {
		if len(files) > 0 {
			its = append(its, &levelIterator{files: files})
		}
	}
	m := &mergeIterator{its: its}
	var last []byte
	seen := false
	for m.seek(start, maxSeq); m.valid(); m.next() {
		e := m.entry()
		if end != nil && bytes.Compare(e.key, end) >= 0 {
			break
		}
		if e.seq > seq || seen && bytes.Equal(e.key, last) {
			continue
		}
		last, seen = append(last[:0], e.key...), true
		if e.kind == kindPut && !fn(e.key, e.value) {
			break
		}
	}
	return m.err()
}

// Snapshot is a frozen view of the database. Release it when done, so that
// compaction can discard the versions it was holding.
type Snapshot struct {
	db  *DB
	seq uint64
}

func (db *DB) Snapshot() *Snapshot {
	db.mu.Lock()
	defer db.mu.Unlock()
	s := &Snapshot{db: db, seq: db.visible.Load()}
	db.snapshots[s] = struct{}{}
	return s
}

func (s *Snapshot) Get(key []byte) ([]byte, error) { return s.db.get(key, s.seq) }

func (s *Snapshot) Scan(start, end []byte, fn func(key, value []byte) bool) error {
	return s.db.scan(start, end, s.seq, fn)
}

func (s *Snapshot) Release() {
	s.db.mu.Lock()
	delete(s.db.snapshots, s)
	s.db.mu.Unlock()
}

func (db *DB) Stats() *Stats { return &db.stats }

// Close waits for background work. Unflushed writes stay in the log and are
// replayed by the next Open.
func (db *DB) Close() error {
	db.mu.Lock()
	if db.closed {
		db.mu.Unlock()
		return ErrClosed
	}
	db.closed = true
	db.cond.Broadcast()
	db.mu.Unlock()
	db.queueMu.Lock()
	db.closing = true
	for db.leading {
		db.idle.Wait()
	}
	db.queueMu.Unlock()
	db.workers.Wait()

	err := errors.Join(db.fatal, db.log.file.Sync(), db.log.close())
	db.version.unref()
	return err
}
