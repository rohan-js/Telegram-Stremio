//go:build !linux

package mtproto

import (
	"net"
	"time"
)

// MarkedDialer is a non-Linux stub that returns a plain net.Dialer.
// SO_MARK socket routing for kernel wg-warp (0x5741) is Linux-only.
func MarkedDialer(_ int) *net.Dialer {
	return &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
	}
}
