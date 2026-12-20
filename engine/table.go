package engine

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"os"
	"sort"
	"sync/atomic"
)

// File layout: data blocks, index, Bloom filter, footer. Every part carries
// its crc32c. The index keeps the last entry of each block, so a lookup reads
// at most one block, or two when the versions of a key straddle a boundary.
const (
	blockSize  = 4 << 10
	footerSize = 48
	tableMagic = 0x4b565354424c3032
)

type blockHandle struct {
	lastKey     []byte
	lastSeq     uint64
	off, length uint64
}

type tableWriter struct {
	file   *os.File
	bits   int // Bloom filter bits per key
	off    uint64
	block  []byte
	index  []blockHandle
	hashes []uint64
	last   entry
	count  uint64
	out    []byte
}

func newTableWriter(path string, bits int) (*tableWriter, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &tableWriter{file: f, bits: bits}, nil
}

func (w *tableWriter) add(e entry) error {
	if w.count == 0 || !bytes.Equal(w.last.key, e.key) {
		w.hashes = append(w.hashes, bloomHash(e.key))
	}
	w.block = binary.AppendUvarint(w.block, uint64(len(e.key)))
	w.block = binary.AppendUvarint(w.block, uint64(len(e.value)))
	w.block = binary.AppendUvarint(w.block, e.seq)
	w.block = append(w.block, byte(e.kind))
	w.block = append(w.block, e.key...)
	w.block = append(w.block, e.value...)
	w.last = entry{key: append(w.last.key[:0], e.key...), seq: e.seq}
	w.count++
	if len(w.block) >= blockSize {
		return w.finishBlock()
	}
	return nil
}

func (w *tableWriter) finishBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	off, length := w.off, uint64(len(w.block))
	if err := w.writeSection(w.block); err != nil {
		return err
	}
	w.index = append(w.index, blockHandle{bytes.Clone(w.last.key), w.last.seq, off, length})
	w.block = w.block[:0]
	return nil
}

func (w *tableWriter) writeSection(b []byte) error {
	w.out = append(w.out[:0], b...)
	w.out = binary.LittleEndian.AppendUint32(w.out, checksum(b))
	n, err := w.file.Write(w.out)
	w.off += uint64(n)
	return err
}

func (w *tableWriter) size() uint64 { return w.off + uint64(len(w.block)) }

func (w *tableWriter) finish() error {
	if err := w.finishBlock(); err != nil {
		return err
	}
	var idx []byte
	for _, h := range w.index {
		idx = binary.AppendUvarint(idx, uint64(len(h.lastKey)))
		idx = append(idx, h.lastKey...)
		idx = binary.AppendUvarint(idx, h.lastSeq)
		idx = binary.AppendUvarint(idx, h.off)
		idx = binary.AppendUvarint(idx, h.length)
	}
	filter := buildBloom(w.hashes, w.bits)
	var footer []byte
	for _, section := range [][]byte{idx, filter} {
		footer = binary.LittleEndian.AppendUint64(footer, w.off)
		footer = binary.LittleEndian.AppendUint64(footer, uint64(len(section)))
		if err := w.writeSection(section); err != nil {
			return err
		}
	}
	footer = binary.LittleEndian.AppendUint64(footer, tableMagic)
	footer = binary.LittleEndian.AppendUint32(footer, checksum(footer))
	footer = append(footer, make([]byte, footerSize-len(footer))...)
	if _, err := w.file.Write(footer); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	return w.file.Close()
}

// table is an immutable sorted file. It is closed, and deleted if obsolete,
// when the last version that lists it is released.
type table struct {
	num      uint64
	path     string
	file     *os.File
	index    []blockHandle
	filter   []byte
	smallest []byte
	largest  []byte
	size     int64
	refs     atomic.Int32
	obsolete atomic.Bool
	stats    *Stats
}

func openTable(path string, num uint64, stats *Stats) (_ *table, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			f.Close()
		}
	}()
	corrupt := func(what string) error { return fmt.Errorf("%w: %s: %s", ErrCorrupt, path, what) }
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() < footerSize {
		return nil, corrupt("file too short")
	}
	footer := make([]byte, footerSize)
	if _, err := f.ReadAt(footer, info.Size()-footerSize); err != nil {
		return nil, err
	}
	le := binary.LittleEndian
	if le.Uint64(footer[32:]) != tableMagic || le.Uint32(footer[40:]) != checksum(footer[:40]) {
		return nil, corrupt("bad footer")
	}
	t := &table{num: num, path: path, file: f, size: info.Size(), stats: stats}
	idx, err := t.readSection(le.Uint64(footer), le.Uint64(footer[8:]))
	if err != nil {
		return nil, err
	}
	if t.filter, err = t.readSection(le.Uint64(footer[16:]), le.Uint64(footer[24:])); err != nil {
		return nil, err
	}
	r := reader{buf: idx}
	for len(r.buf) > 0 {
		h := blockHandle{lastKey: r.bytes(r.uvarint()), lastSeq: r.uvarint(), off: r.uvarint(), length: r.uvarint()}
		if r.bad {
			return nil, corrupt("bad index")
		}
		t.index = append(t.index, h)
	}
	if len(t.index) == 0 {
		return nil, corrupt("empty table")
	}
	it := t.iterator()
	it.first()
	if !it.valid() {
		return nil, it.err()
	}
	t.smallest = append([]byte(nil), it.entry().key...)
	t.largest = t.index[len(t.index)-1].lastKey
	return t, nil
}

func (t *table) readSection(off, n uint64) ([]byte, error) {
	if n > uint64(t.size) || off > uint64(t.size)-n {
		return nil, fmt.Errorf("%w: %s: section out of range", ErrCorrupt, t.path)
	}
	b := make([]byte, n+4)
	if _, err := t.file.ReadAt(b, int64(off)); err != nil {
		return nil, err
	}
	if checksum(b[:n]) != binary.LittleEndian.Uint32(b[n:]) {
		return nil, fmt.Errorf("%w: %s: checksum mismatch at offset %d", ErrCorrupt, t.path, off)
	}
	return b[:n:n], nil
}

// get returns the newest version of key visible at seq.
func (t *table) get(key []byte, hash, seq uint64) (entry, bool, error) {
	if bytes.Compare(key, t.smallest) < 0 || bytes.Compare(key, t.largest) > 0 {
		return entry{}, false, nil
	}
	if !bloomMayContain(t.filter, hash) {
		t.stats.BloomSkips.Add(1)
		return entry{}, false, nil
	}
	it := t.iterator()
	it.seek(key, seq)
	if !it.valid() || !bytes.Equal(it.entry().key, key) {
		return entry{}, false, it.err()
	}
	return it.entry(), true, nil
}

func (t *table) unref() {
	if t.refs.Add(-1) == 0 {
		t.file.Close()
		if t.obsolete.Load() {
			os.Remove(t.path)
		}
	}
}

type tableIterator struct {
	t     *table
	block int
	r     reader
	cur   entry
	ok    bool
	fail  error
}

func (t *table) iterator() *tableIterator { return &tableIterator{t: t} }

func (it *tableIterator) load(block int) bool {
	it.block, it.ok = block, false
	if block >= len(it.t.index) {
		return false
	}
	h := it.t.index[block]
	b, err := it.t.readSection(h.off, h.length)
	it.t.stats.BlockReads.Add(1)
	if err != nil {
		it.fail = err
		return false
	}
	it.r = reader{buf: b}
	return true
}

func (it *tableIterator) decode() {
	klen, vlen := it.r.uvarint(), it.r.uvarint()
	seq, k := it.r.uvarint(), kind(it.r.byte())
	it.cur = entry{key: it.r.bytes(klen), seq: seq, kind: k, value: it.r.bytes(vlen)}
	it.ok = !it.r.bad
	if it.r.bad {
		it.fail = fmt.Errorf("%w: %s: malformed block", ErrCorrupt, it.t.path)
	}
}

func (it *tableIterator) first() {
	if it.load(0) {
		it.decode()
	}
}

func (it *tableIterator) seek(key []byte, seq uint64) {
	i := sort.Search(len(it.t.index), func(i int) bool {
		return compare(it.t.index[i].lastKey, it.t.index[i].lastSeq, key, seq) >= 0
	})
	if !it.load(i) {
		return
	}
	it.decode()
	for it.ok && compare(it.cur.key, it.cur.seq, key, seq) < 0 {
		it.next()
	}
}

func (it *tableIterator) next() {
	if len(it.r.buf) == 0 && !it.load(it.block+1) {
		return
	}
	it.decode()
}

func (it *tableIterator) valid() bool  { return it.ok }
func (it *tableIterator) entry() entry { return it.cur }
func (it *tableIterator) err() error   { return it.fail }
