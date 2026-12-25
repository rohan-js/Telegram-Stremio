//go:build !linux

package spill

import "os"

// punchHole is a no-op stub on non-Linux platforms; it returns
// ErrHolePunchUnsupported so callers can clear bitmap metadata uniformly.
func punchHole(_ *os.File, _, _ int64) error {
	return ErrHolePunchUnsupported
}
