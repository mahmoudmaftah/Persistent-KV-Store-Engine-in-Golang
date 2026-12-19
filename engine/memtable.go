package engine

import (
	"math/rand/v2"
	"sync/atomic"
)

const maxHeight = 12

type node struct {
	entry
	next []atomic.Pointer[node]
}

// memtable is a skip list with one writer and any number of lock-free readers:
// a node is fully built before it is published with an atomic store.
type memtable struct {
	head   *node
	height atomic.Int32
	bytes  atomic.Int64
}

func newMemtable() *memtable {
	m := &memtable{head: &node{next: make([]atomic.Pointer[node], maxHeight)}}
	m.height.Store(1)
	return m
}

// findGE returns the first node at or after (key, seq), filling prev with the
// rightmost node before it on each level when prev is not nil.
func (m *memtable) findGE(key []byte, seq uint64, prev *[maxHeight]*node) *node {
	x := m.head
	for level := int(m.height.Load()) - 1; ; level-- {
		next := x.next[level].Load()
		for next != nil && compare(next.key, next.seq, key, seq) < 0 {
			x = next
			next = x.next[level].Load()
		}
		if prev != nil {
			prev[level] = x
		}
		if level == 0 {
			return next
		}
	}
}

func (m *memtable) add(e entry) {
	var prev [maxHeight]*node
	m.findGE(e.key, e.seq, &prev)
	h := 1
	for h < maxHeight && rand.Uint32()&3 == 0 {
		h++
	}
	if cur := int(m.height.Load()); h > cur {
		for i := cur; i < h; i++ {
			prev[i] = m.head
		}
		m.height.Store(int32(h))
	}
	n := &node{entry: e, next: make([]atomic.Pointer[node], h)}
	for i := range h {
		n.next[i].Store(prev[i].next[i].Load())
		prev[i].next[i].Store(n)
	}
	m.bytes.Add(int64(len(e.key) + len(e.value) + 64))
}

// get returns the newest version of key visible at seq.
func (m *memtable) get(key []byte, seq uint64) (entry, bool) {
	n := m.findGE(key, seq, nil)
	if n == nil || string(n.key) != string(key) {
		return entry{}, false
	}
	return n.entry, true
}

type memIterator struct {
	m *memtable
	n *node
}

func (m *memtable) iterator() *memIterator { return &memIterator{m: m} }

func (it *memIterator) seek(key []byte, seq uint64) { it.n = it.m.findGE(key, seq, nil) }
func (it *memIterator) first()                      { it.n = it.m.head.next[0].Load() }
func (it *memIterator) valid() bool                 { return it.n != nil }
func (it *memIterator) next()                       { it.n = it.n.next[0].Load() }
func (it *memIterator) entry() entry                { return it.n.entry }
func (it *memIterator) err() error                  { return nil }
