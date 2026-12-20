package engine

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"slices"
)

const levelRatio = 10 // size of a level relative to the one above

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
func (db *DB) install(edit func(*levels), logNum, lastSeq uint64, onSwap func()) error {
	db.manifestMu.Lock()
	defer db.manifestMu.Unlock()
	old := db.version // only install replaces it, and installs are serialized
	files := old.levels
	edit(&files)
	next := newVersion(files)
	m := &manifest{
		Format:   manifestFormat,
		NextFile: db.nextFile.Load(),
		LogNum:   max(logNum, db.logNum),
		LastSeq:  max(lastSeq, db.flushedSeq),
	}
	live := map[*table]bool{}
	for i, ts := range files {
		for _, t := range ts {
			m.Levels[i] = append(m.Levels[i], t.num)
			live[t] = true
		}
	}
	if err := writeManifest(db.dir, m); err != nil {
		next.unref()
		return err
	}
	db.logNum, db.flushedSeq = m.LogNum, m.LastSeq
	for _, t := range old.tables() {
		if !live[t] {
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
func (db *DB) writeTables(it iterator, filter *versionFilter, maxBytes uint64, bits int) (out []*table, err error) {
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
			if w, err = newTableWriter(tablePath(db.dir, num), bits); err != nil {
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
	db.mu.RLock()
	bits := bloomBits(db.version.levelsBelow(0))
	db.mu.RUnlock()
	added, err := db.writeTables(it, &versionFilter{boundaries: bounds}, 0, bits)
	if err != nil {
		return err
	}
	err = db.install(func(l *levels) { l[0] = append(added, l[0]...) }, logNum, lastSeq, func() { db.imm = nil })
	if err != nil {
		return err
	}
	db.stats.Flushes.Add(1)
	return db.removeOldLogs(logNum)
}

// removeOldLogs deletes the logs below a number, except one kept for reuse.
func (db *DB) removeOldLogs(below uint64) error {
	db.mu.Lock()
	var obsolete []uint64
	for len(db.oldLogs) > 0 && db.oldLogs[0] < below {
		if db.spareLog == 0 && !db.opts.NoSync {
			db.spareLog = db.oldLogs[0]
		} else {
			obsolete = append(obsolete, db.oldLogs[0])
		}
		db.oldLogs = db.oldLogs[1:]
	}
	db.mu.Unlock()
	for _, n := range obsolete {
		if err := os.Remove(logPath(db.dir, n)); err != nil {
			return err
		}
	}
	return nil
}

func (db *DB) compactLoop() {
	defer db.workers.Done()
	for {
		db.mu.Lock()
		level := db.pickLevel(db.version)
		for level < 0 && !db.closed && db.fatal == nil {
			db.cond.Wait()
			level = db.pickLevel(db.version)
		}
		if db.closed || db.fatal != nil {
			db.mu.Unlock()
			return
		}
		v := db.version
		v.refs.Add(1)
		db.mu.Unlock()
		err := db.compact(v, level)
		v.unref()
		if err != nil {
			db.setFatal(fmt.Errorf("engine: compaction failed: %w", err))
			return
		}
	}
}

// levelTarget is the size above which a level is compacted into the next one.
func (db *DB) levelTarget(level int) float64 {
	return float64(db.opts.BaseLevelBytes) * math.Pow(levelRatio, float64(level-1))
}

// pickLevel returns the level that exceeds its target the most, or -1.
func (db *DB) pickLevel(v *version) int {
	best, bestScore := -1, 1.0
	for i, files := range v.levels[:numLevels-1] {
		score := float64(len(files)) / float64(db.opts.L0Trigger)
		if i > 0 {
			score = float64(totalSize(files)) / db.levelTarget(i)
		}
		if score >= bestScore && len(files) > 0 {
			best, bestScore = i, score
		}
	}
	return best
}

// pickFile returns the file that costs the least to push down: the one with
// the fewest bytes to rewrite in the next level per byte moved.
func pickFile(files, next []*table) *table {
	var best *table
	bestCost := math.Inf(1)
	for _, t := range files {
		cost := float64(totalSize(overlapping(next, t.smallest, t.largest))) / float64(t.size)
		if cost < bestCost {
			best, bestCost = t, cost
		}
	}
	return best
}

// compact merges files of one level with the files they overlap in the next.
// L0 files overlap each other, so all of them move together. Elsewhere one
// file is enough.
func (db *DB) compact(v *version, level int) error {
	upper, next := v.levels[level], v.levels[level+1]
	if level > 0 {
		upper = []*table{pickFile(upper, next)}
	}
	lo, hi := upper[0].smallest, upper[0].largest
	for _, t := range upper {
		if bytes.Compare(t.smallest, lo) < 0 {
			lo = t.smallest
		}
		if bytes.Compare(t.largest, hi) > 0 {
			hi = t.largest
		}
	}
	lower := overlapping(next, lo, hi)

	added := upper
	if level == 0 || len(lower) > 0 {
		m := &mergeIterator{}
		for _, t := range upper {
			m.its = append(m.its, t.iterator())
		}
		m.its = append(m.its, &levelIterator{files: lower})
		filter := &versionFilter{boundaries: db.boundaries(), isOldest: func(key []byte) bool {
			for _, files := range v.levels[level+2:] {
				if len(overlapping(files, key, key)) > 0 {
					return false
				}
			}
			return true
		}}
		m.first()
		var err error
		if added, err = db.writeTables(m, filter, db.opts.TableBytes, bloomBits(v.levelsBelow(level+1))); err != nil {
			return err
		}
	} // otherwise the file moves down as it is

	isInput := func(t *table) bool { return slices.Contains(upper, t) || slices.Contains(lower, t) }
	err := db.install(func(l *levels) {
		l[level] = slices.DeleteFunc(slices.Clone(l[level]), isInput)
		l[level+1] = append(slices.DeleteFunc(slices.Clone(l[level+1]), isInput), added...)
		slices.SortFunc(l[level+1], func(a, b *table) int { return bytes.Compare(a.smallest, b.smallest) })
	}, 0, 0, nil)
	if err == nil {
		db.stats.Compactions.Add(1)
	}
	return err
}
