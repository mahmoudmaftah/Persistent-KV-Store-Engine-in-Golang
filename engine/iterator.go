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

// mergeIterator yields the union of its inputs in (key, newest first) order.
// The number of inputs is small, so a linear scan for the minimum is enough.
type mergeIterator struct {
	its []iterator
	cur iterator
}

func (m *mergeIterator) pick() {
	m.cur = nil
	var best entry
	for _, it := range m.its {
		if !it.valid() {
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

func (m *mergeIterator) valid() bool  { return m.cur != nil && m.err() == nil }
func (m *mergeIterator) next()        { m.cur.next(); m.pick() }
func (m *mergeIterator) entry() entry { return m.cur.entry() }

func (m *mergeIterator) err() error {
	for _, it := range m.its {
		if err := it.err(); err != nil {
			return err
		}
	}
	return nil
}

// versionFilter decides which versions a flush or compaction must keep. Each
// boundary is a sequence number some reader may use; a version is needed only
// if it is the newest one at or below some boundary.
type versionFilter struct {
	boundaries     []uint64 // descending
	dropTombstones bool     // set when nothing older can exist below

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
	return !(e.kind == kindDelete && f.dropTombstones && e.seq <= oldest)
}
