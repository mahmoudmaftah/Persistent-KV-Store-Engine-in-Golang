package engine

import (
	"encoding/binary"
	"fmt"
)

type op struct {
	kind       kind
	key, value []byte
}

// Batch is a set of writes applied atomically: after a crash, either all of
// them are visible or none is.
type Batch struct{ ops []op }

func (b *Batch) Put(key, value []byte) {
	b.ops = append(b.ops, op{kindPut, append([]byte(nil), key...), append([]byte(nil), value...)})
}

func (b *Batch) Delete(key []byte) {
	b.ops = append(b.ops, op{kindDelete, append([]byte(nil), key...), nil})
}

func (b *Batch) Len() int { return len(b.ops) }

func (b *Batch) size() int {
	n := 0
	for _, o := range b.ops {
		n += len(o.key) + len(o.value) + 16
	}
	return n
}

func (b *Batch) validate() error {
	for _, o := range b.ops {
		if len(o.key) > maxKeySize || len(o.value) > maxValueSize {
			return ErrTooLarge
		}
	}
	return nil
}

// encodeBatch appends the batch payload: first sequence number, count, ops.
func encodeBatch(dst []byte, firstSeq uint64, ops []op) []byte {
	dst = binary.AppendUvarint(dst, firstSeq)
	dst = binary.AppendUvarint(dst, uint64(len(ops)))
	for _, o := range ops {
		dst = append(dst, byte(o.kind))
		dst = binary.AppendUvarint(dst, uint64(len(o.key)))
		dst = binary.AppendUvarint(dst, uint64(len(o.value)))
		dst = append(dst, o.key...)
		dst = append(dst, o.value...)
	}
	return dst
}

func decodeBatch(p []byte) (firstSeq uint64, ops []op, err error) {
	r := reader{buf: p}
	firstSeq = r.uvarint()
	for n := r.uvarint(); n > 0 && !r.bad; n-- {
		k := kind(r.byte())
		klen, vlen := r.uvarint(), r.uvarint()
		ops = append(ops, op{k, r.bytes(klen), r.bytes(vlen)})
	}
	if r.bad || len(r.buf) != 0 {
		return 0, nil, fmt.Errorf("%w: malformed batch", ErrCorrupt)
	}
	return firstSeq, ops, nil
}

// reader decodes a buffer, recording rather than panicking on short input.
type reader struct {
	buf []byte
	bad bool
}

func (r *reader) uvarint() uint64 {
	v, n := binary.Uvarint(r.buf)
	if n <= 0 {
		r.bad = true
		return 0
	}
	r.buf = r.buf[n:]
	return v
}

func (r *reader) byte() byte {
	if len(r.buf) == 0 {
		r.bad = true
		return 0
	}
	b := r.buf[0]
	r.buf = r.buf[1:]
	return b
}

func (r *reader) bytes(n uint64) []byte {
	if uint64(len(r.buf)) < n {
		r.bad = true
		return nil
	}
	b := r.buf[:n:n]
	r.buf = r.buf[n:]
	return b
}
