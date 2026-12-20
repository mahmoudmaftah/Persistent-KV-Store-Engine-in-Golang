package engine

import (
	"os"
	"syscall"
)

// syncData makes the contents of a file durable. Unlike fsync it skips metadata
// such as the modification time, so overwriting a file costs a single flush.
func syncData(f *os.File) error {
	for {
		if err := syscall.Fdatasync(int(f.Fd())); err != syscall.EINTR {
			return err
		}
	}
}
