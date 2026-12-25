//go:build linux

package spill

import (
	"os"
	"syscall"
)

const (
	fallocFLKeepSize  uint32 = 0x01
	fallocFLPunchHole uint32 = 0x02
)

// punchHole deallocates blocks in [offset, offset+length) on Linux filesystems
// that support fallocate(FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE).
func punchHole(f *os.File, offset, length int64) error {
	if length <= 0 {
		return nil
	}
	return syscall.Fallocate(int(f.Fd()), fallocFLKeepSize|fallocFLPunchHole, offset, length)
}
