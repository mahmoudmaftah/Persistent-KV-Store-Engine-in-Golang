// Package engine is an embedded key-value store built on a log-structured
// merge tree, with group commit, snapshot reads and optimistic transactions.
package engine

import (
	"bytes"
	"errors"
	"hash/crc32"
)

var (
	ErrNotFound = errors.New("engine: key not found")
	ErrClosed   = errors.New("engine: database is closed")
	ErrCorrupt  = errors.New("engine: corrupt data")
	ErrConflict = errors.New("engine: transaction conflict")
	ErrTooLarge = errors.New("engine: key or value too large")
)

const (
	maxKeySize   = 64 << 10
	maxValueSize = 64 << 20
	maxSeq       = ^uint64(0)
)

type kind uint8

const (
	kindDelete kind = iota
	kindPut
)

// entry is one version of a key. Versions are ordered by key ascending, then
// by sequence number descending, so the newest version of a key comes first.
type entry struct {
	key   []byte
	seq   uint64
	kind  kind
	value []byte
}

func compare(aKey []byte, aSeq uint64, bKey []byte, bSeq uint64) int {
	if c := bytes.Compare(aKey, bKey); c != 0 {
		return c
	}
	switch {
	case aSeq > bSeq:
		return -1
	case aSeq < bSeq:
		return 1
	}
	return 0
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func checksum(b []byte) uint32 { return crc32.Checksum(b, castagnoli) }
