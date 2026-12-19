package engine

import (
	"encoding/binary"
	"os"
)

// The log is a sequence of frames: crc32c(payload), length, payload. One frame
// holds one batch, so a torn frame loses a whole batch and never part of one.
const frameHeader = 8

type wal struct {
	num  uint64
	file *os.File
	buf  []byte
}

func createWAL(path string, num uint64) (*wal, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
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
	binary.LittleEndian.PutUint32(w.buf[start:], checksum(payload))
	binary.LittleEndian.PutUint32(w.buf[start+4:], uint32(len(payload)))
}

// commit writes every buffered batch with one write and, if sync is set, one
// fsync: this is what makes group commit cheap.
func (w *wal) commit(sync bool) error {
	_, err := w.file.Write(w.buf)
	w.buf = w.buf[:0]
	if err != nil || !sync {
		return err
	}
	return w.file.Sync()
}

func (w *wal) close() error { return w.file.Close() }

// replayWAL calls fn for each intact batch. It reports whether it stopped
// before the end of the file, which is expected for the last segment after a
// crash and is corruption anywhere else.
func replayWAL(path string, fn func(firstSeq uint64, ops []op)) (torn bool, err error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	for len(data) > 0 {
		if len(data) < frameHeader {
			return true, nil
		}
		sum := binary.LittleEndian.Uint32(data)
		n := uint64(binary.LittleEndian.Uint32(data[4:]))
		if n > uint64(len(data)-frameHeader) {
			return true, nil
		}
		payload := data[frameHeader : frameHeader+n]
		if checksum(payload) != sum || n == 0 {
			return true, nil
		}
		seq, ops, err := decodeBatch(payload)
		if err != nil {
			return false, err
		}
		fn(seq, ops)
		data = data[frameHeader+n:]
	}
	return false, nil
}
