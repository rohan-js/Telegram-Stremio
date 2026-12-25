//go:build linux

package mtproto

import (
	"net"
	"syscall"
	"time"
)

// MarkedDialer returns a net.Dialer whose sockets are tagged with SO_MARK=fwmark
// so Linux policy routing sends MTProto traffic out over kernel wg-warp (0x5741).
func MarkedDialer(fwmark int) *net.Dialer {
	return &net.Dialer{
		Timeout:   15 * time.Second,
		KeepAlive: 30 * time.Second,
		Control: func(_, _ string, c syscall.RawConn) error {
			if fwmark == 0 {
				return nil
			}
			var sockErr error
			if err := c.Control(func(fd uintptr) {
				sockErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_MARK, fwmark)
			}); err != nil {
				return err
			}
			return sockErr
		},
	}
}
