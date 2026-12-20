package engine

import "bytes"

type iterator interface {
	seek(key []byte, seq uint64)
	first()
	valid() bool
	next()
	entry() entry
	err() error
}

// levelIterator walks the files of one sorted level one after the other.
type levelIterator struct {
	files []*table
	i     int
	cur   *tableIterator
}

func (l *levelIterator) open(i int) bool {
	l.i, l.cur = i, nil
	if i < len(l.files) {
		l.cur = l.files[i].iterator()
	}
	return l.cur != nil
}

func (l *levelIterator) first() {
	if l.open(0) {
		l.cur.first()
	}
}

func (l *levelIterator) seek(key []byte, seq uint64) {
	if l.open(findFile(l.files, key)) {
		l.cur.seek(key, seq)
		l.skipEnd()
	}
}

func (l *levelIterator) next() {
	l.cur.next()
	l.skipEnd()
}

func (l *levelIterator) skipEnd() {
	for !l.cur.valid() && l.cur.err() == nil && l.i+1 < len(l.files) {
		l.open(l.i + 1)
		l.cur.first()
	}
}

func (l *levelIterator) valid() bool  { return l.cur != nil && l.cur.valid() }
func (l *levelIterator) entry() entry { return l.cur.entry() }
func (l *levelIterator) err() error {
	if l.cur == nil {
		return nil
	}
	return l.cur.err()
}

// mergeIterator yields the union of its inputs in (key, newest first) order.
// There is one input per memtable, L0 file and level, so a linear scan for the
// minimum is enough.
type mergeIterator struct {
	its  []iterator
	cur  iterator
	fail error
}

func (m *mergeIterator) pick() {
	m.cur = nil
	var best entry
	for _, it := range m.its {
		if !it.valid() {
			if err := it.err(); err != nil {
				m.fail = err
			}
			continue
		}
		if e := it.entry(); m.cur == nil || compare(e.key, e.seq, best.key, best.seq) < 0 {
			m.cur, best = it, e
		}
	}
}

func (m *mergeIterator) seek(key []byte, seq uint64) {
	for _, it := range m.its {
		it.seek(key, seq)
	}
	m.pick()
}

func (m *mergeIterator) first() {
	for _, it := range m.its {
		it.first()
	}
	m.pick()
}

func (m *mergeIterator) valid() bool  { return m.cur != nil && m.fail == nil }
func (m *mergeIterator) next()        { m.cur.next(); m.pick() }
func (m *mergeIterator) entry() entry { return m.cur.entry() }

func (m *mergeIterator) err() error   { return m.fail }

// versionFilter decides which versions a flush or compaction must keep. Each
// boundary is a sequence number some reader may use; a version is needed only
// if it is the newest one at or below some boundary.
type versionFilter struct {
	boundaries []uint64 // descending
	// isOldest reports that no older version of a key exists outside the
	// merge, so a tombstone has nothing left to hide. nil means never.
	isOldest func(key []byte) bool

	key     []byte
	started bool
	lastSeq uint64
}

func (f *versionFilter) keep(e entry) bool {
	if !f.started || !bytes.Equal(e.key, f.key) {
		f.key = append(f.key[:0], e.key...)
		f.started = true
		f.lastSeq = maxSeq
	}
	newer := f.lastSeq
	f.lastSeq = e.seq
	if e.seq > f.boundaries[0] {
		return true
	}
	needed := false
	for _, b := range f.boundaries {
		if e.seq <= b && (newer > b || newer == maxSeq) {
			needed = true
			break
		}
	}
	if !needed {
		return false
	}
	oldest := f.boundaries[len(f.boundaries)-1]
	return !(e.kind == kindDelete && e.seq <= oldest && f.isOldest != nil && f.isOldest(e.key))
}
