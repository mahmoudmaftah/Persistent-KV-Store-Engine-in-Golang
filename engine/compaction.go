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
)

// boundaries lists the sequence numbers readers may use, newest first.
func (db *DB) boundaries() []uint64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	b := []uint64{db.visible.Load()}
	for s := range db.snapshots {
		b = append(b, s.seq)
	}
	slices.Sort(b)
	b = slices.Compact(b)
	slices.Reverse(b)
	return b
}

// install publishes a new set of files: manifest first, then memory. onSwap
// runs under the lock, together with the switch to the new version.
func (db *DB) install(edit func(*version) (l0, l1 []*table), logNum, lastSeq uint64, onSwap func()) error {
	db.manifestMu.Lock()
	defer db.manifestMu.Unlock()
	old := db.version // only install replaces it, and installs are serialized
	l0, l1 := edit(old)
	next := newVersion(l0, l1)
	m := &manifest{
		NextFile: db.nextFile.Load(),
		LogNum:   max(logNum, db.logNum),
		LastSeq:  max(lastSeq, db.flushedSeq),
	}
	for _, t := range l0 {
		m.L0 = append(m.L0, t.num)
	}
	for _, t := range l1 {
		m.L1 = append(m.L1, t.num)
	}
	if err := writeManifest(db.dir, m); err != nil {
		next.unref()
		return err
	}
	db.logNum, db.flushedSeq = m.LogNum, m.LastSeq
	for _, t := range old.tables() {
		if !slices.Contains(l0, t) && !slices.Contains(l1, t) {
			t.obsolete.Store(true)
		}
	}
	db.mu.Lock()
	db.version = next
	if onSwap != nil {
		onSwap()
	}
	db.cond.Broadcast()
	db.mu.Unlock()
	old.unref()
	return nil
}

// writeTables writes the versions kept by the filter, starting a new file when
// one reaches maxBytes (0 means a single file). A key never spans two files.
func (db *DB) writeTables(it iterator, filter *versionFilter, maxBytes uint64) (out []*table, err error) {
	var w *tableWriter
	var num uint64
	defer func() {
		if err != nil {
			if w != nil {
				w.file.Close()
			}
			closeTables(out)
			out = nil
		}
	}()
	finish := func() error {
		if err := w.finish(); err != nil {
			return err
		}
		w = nil
		t, err := openTable(tablePath(db.dir, num), num, &db.stats)
		if err == nil {
			out = append(out, t)
		}
		return err
	}
	for ; it.valid(); it.next() {
		e := it.entry()
		if !filter.keep(e) {
			continue
		}
		if w != nil && maxBytes > 0 && w.size() >= maxBytes && !bytes.Equal(e.key, w.last.key) {
			if err := finish(); err != nil {
				return out, err
			}
		}
		if w == nil {
			num = db.newFileNum()
			if w, err = newTableWriter(tablePath(db.dir, num)); err != nil {
				return out, err
			}
		}
		if err := w.add(e); err != nil {
			return out, err
		}
	}
	if err := it.err(); err != nil {
		return out, err
	}
	if w != nil {
		if err := finish(); err != nil {
			return out, err
		}
	}
	return out, syncDir(db.dir)
}

func (db *DB) flushLoop() {
	defer db.workers.Done()
	for {
		db.mu.Lock()
		for db.imm == nil && !db.closed && db.fatal == nil {
			db.cond.Wait()
		}
		if db.imm == nil || db.fatal != nil {
			db.mu.Unlock()
			return
		}
		imm, logNum := db.imm, db.immLogNum
		db.mu.Unlock()
		if err := db.flush(imm, logNum); err != nil {
			db.setFatal(fmt.Errorf("engine: flush failed: %w", err))
			return
		}
	}
}

func (db *DB) flush(imm *memtable, logNum uint64) error {
	bounds := db.boundaries()
	lastSeq := uint64(0)
	it := imm.iterator()
	for it.first(); it.valid(); it.next() {
		lastSeq = max(lastSeq, it.entry().seq)
	}
	it.first()
	added, err := db.writeTables(it, &versionFilter{boundaries: bounds}, 0)
	if err != nil {
		return err
	}
	err = db.install(func(v *version) ([]*table, []*table) {
		return append(added, v.l0...), v.l1
	}, logNum, lastSeq, func() { db.imm = nil })
	if err != nil {
		return err
	}
	db.stats.Flushes.Add(1)
	return db.removeOldLogs(logNum)
}

func (db *DB) removeOldLogs(below uint64) error {
	files, err := os.ReadDir(db.dir)
	if err != nil {
		return err
	}
	for _, f := range files {
		name, isLog := strings.CutSuffix(f.Name(), ".wal")
		n, err := strconv.ParseUint(name, 10, 64)
		if !isLog || err != nil || n >= below {
			continue
		}
		if err := os.Remove(filepath.Join(db.dir, f.Name())); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (db *DB) compactLoop() {
	defer db.workers.Done()
	for {
		db.mu.Lock()
		for len(db.version.l0) < db.opts.L0Trigger && !db.closed && db.fatal == nil {
			db.cond.Wait()
		}
		if db.closed || db.fatal != nil {
			db.mu.Unlock()
			return
		}
		v := db.version
		v.refs.Add(1)
		db.mu.Unlock()
		err := db.compact(v)
		v.unref()
		if err != nil {
			db.setFatal(fmt.Errorf("engine: compaction failed: %w", err))
			return
		}
	}
}

// compact merges all of v's L0 files with the L1 files they overlap. Nothing
// older lies below L1, so tombstones no reader needs disappear here.
func (db *DB) compact(v *version) error {
	lo, hi := v.l0[0].smallest, v.l0[0].largest
	for _, t := range v.l0 {
		if bytes.Compare(t.smallest, lo) < 0 {
			lo = t.smallest
		}
		if bytes.Compare(t.largest, hi) > 0 {
			hi = t.largest
		}
	}
	inputs := slices.Clone(v.l0)
	for _, t := range v.l1 {
		if bytes.Compare(t.largest, lo) >= 0 && bytes.Compare(t.smallest, hi) <= 0 {
			inputs = append(inputs, t)
		}
	}
	m := &mergeIterator{}
	for _, t := range inputs {
		m.its = append(m.its, t.iterator())
	}
	filter := &versionFilter{boundaries: db.boundaries(), dropTombstones: true}
	m.first()
	added, err := db.writeTables(m, filter, db.opts.TableBytes)
	if err != nil {
		return err
	}
	isInput := func(t *table) bool { return slices.Contains(inputs, t) }
	err = db.install(func(cur *version) (l0, l1 []*table) {
		l0 = slices.DeleteFunc(slices.Clone(cur.l0), isInput)
		l1 = slices.DeleteFunc(slices.Clone(cur.l1), isInput)
		l1 = append(l1, added...)
		slices.SortFunc(l1, func(a, b *table) int { return bytes.Compare(a.smallest, b.smallest) })
		return l0, l1
	}, 0, 0, nil)
	if err == nil {
		db.stats.Compactions.Add(1)
	}
	return err
}
