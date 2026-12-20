package engine

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
)

// The log is a sequence of frames: checksum, length, payload. One frame holds
// one batch, so a torn frame loses a whole batch and never part of one.
//
// Appending to a file changes its size, which the file system must make
// durable too. Overwriting existing bytes costs one flush instead of two or
// more, so logs are filled with zeros in advance and reused once obsolete. A
// reused log still holds frames from its past. The checksum covers the number
// of the log, so they are never taken for new ones.
const frameHeader = 8

func frameChecksum(num uint64, payload []byte) uint32 {
	var b [8]byte
	binary.LittleEndian.PutUint64(b[:], num)
	return crc32.Update(checksum(payload), castagnoli, b[:])
}

type wal struct {
	num  uint64
	file *os.File
	buf  []byte
	size int64 // bytes in use
}

// createWAL creates a log filled with the given number of zeros.
func createWAL(path string, num uint64, fill int64) (*wal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	if fill > 0 {
		zeros := make([]byte, 64<<10)
		for left := fill; left > 0 && err == nil; left -= int64(len(zeros)) {
			_, err = f.Write(zeros[:min(left, int64(len(zeros)))])
		}
		if err == nil {
			err = f.Sync()
		}
		if err == nil {
			_, err = f.Seek(0, io.SeekStart)
		}
		if err != nil {
			f.Close()
			return nil, err
		}
	}
	return &wal{num: num, file: f}, nil
}

// reuseWAL turns an obsolete log into a new one.
func reuseWAL(old, path string, num uint64) (*wal, error) {
	if err := os.Rename(old, path); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &wal{num: num, file: f}, nil
}

// add buffers a batch; nothing is durable until commit returns.
func (w *wal) add(firstSeq uint64, ops []op) {
	start := len(w.buf)
	w.buf = append(w.buf, make([]byte, frameHeader)...)
	w.buf = encodeBatch(w.buf, firstSeq, ops)
	payload := w.buf[start+frameHeader:]
	binary.LittleEndian.PutUint32(w.buf[start:], frameChecksum(w.num, payload))
	binary.LittleEndian.PutUint32(w.buf[start+4:], uint32(len(payload)))
}

// commit writes every buffered batch with one write and, if sync is set, one
// flush to disk: this is what makes group commit cheap.
func (w *wal) commit(sync bool) error {
	n, err := w.file.Write(w.buf)
	w.size += int64(n)
	w.buf = w.buf[:0]
	if err != nil || !sync {
		return err
	}
	return syncData(w.file)
}

func (w *wal) close() error { return w.file.Close() }

// replayWAL calls fn for each intact batch and stops at the first frame that
// is incomplete or not from this log.
func replayWAL(path string, num uint64, fn func(firstSeq uint64, ops []op) error) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	for len(data) > 0 {
		if len(data) < frameHeader {
			return nil
		}
		sum := binary.LittleEndian.Uint32(data)
		n := uint64(binary.LittleEndian.Uint32(data[4:]))
		if n > uint64(len(data)-frameHeader) {
			return nil
		}
		payload := data[frameHeader : frameHeader+n]
		if n == 0 || frameChecksum(num, payload) != sum {
			return nil
		}
		seq, ops, err := decodeBatch(payload)
		if err != nil {
			return err
		}
		if err := fn(seq, ops); err != nil {
			return err
		}
		data = data[frameHeader+n:]
	}
	return nil
}
