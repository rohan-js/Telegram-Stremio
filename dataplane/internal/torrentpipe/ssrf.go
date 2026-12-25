package torrentpipe

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"syscall"
	"time"
)

var (
	// ErrBlockedTarget is returned when a tracker/webseed URL or socket address
	// resolves to a loopback, private, link-local, CGNAT, relay-link, or ULA range.
	ErrBlockedTarget = errors.New("torrentpipe: target address is blocked by SSRF policy")

	// ErrInvalidURL is returned when a tracker or webseed URL is malformed or uses
	// a disallowed scheme.
	ErrInvalidURL = errors.New("torrentpipe: invalid tracker or webseed URL")

	// ErrTooManyRedirects is returned when an HTTP tracker/webseed exceeds the
	// configured redirect limit.
	ErrTooManyRedirects = errors.New("torrentpipe: too many redirects")
)

var blockedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),       // unspecified / "this network"
	netip.MustParsePrefix("10.0.0.0/8"),      // RFC 1918
	netip.MustParsePrefix("10.77.0.0/30"),    // Box A <-> Box B internal WireGuard relay link
	netip.MustParsePrefix("100.64.0.0/10"),   // RFC 6598 CGNAT
	netip.MustParsePrefix("127.0.0.0/8"),     // IPv4 loopback
	netip.MustParsePrefix("169.254.0.0/16"),  // IPv4 link-local (incl. cloud metadata)
	netip.MustParsePrefix("172.16.0.0/12"),   // RFC 1918
	netip.MustParsePrefix("192.168.0.0/16"),  // RFC 1918
	netip.MustParsePrefix("::/128"),          // IPv6 unspecified
	netip.MustParsePrefix("::1/128"),         // IPv6 loopback
	netip.MustParsePrefix("fc00::/7"),        // IPv6 unique local address (ULA)
	netip.MustParsePrefix("fe80::/10"),       // IPv6 link-local
}

// IsBlockedAddr reports whether addr falls inside any disallowed SSRF range.
// IPv4-mapped IPv6 addresses (e.g. ::ffff:127.0.0.1) are unmapped before checks.
func IsBlockedAddr(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	a := addr.Unmap()
	if a.IsLoopback() || a.IsUnspecified() || a.IsMulticast() || a.IsLinkLocalUnicast() || a.IsLinkLocalMulticast() {
		return true
	}
	for _, p := range blockedPrefixes {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// IsBlockedIP reports whether ip falls inside any disallowed SSRF range.
func IsBlockedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return true
	}
	return IsBlockedAddr(addr)
}

// ValidateTrackerURL validates a tracker or webseed URL and rejects disallowed
// schemes and literal blocked hosts. For hostnames, SafeDialer still enforces
// IP checks at connect time to defend against DNS rebinding.
func ValidateTrackerURL(rawURL string) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidURL, err)
	}
	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "http", "https", "udp":
	default:
		return fmt.Errorf("%w: disallowed scheme %q", ErrInvalidURL, u.Scheme)
	}
	host := u.Hostname()
	if host == "" {
		return fmt.Errorf("%w: empty host", ErrInvalidURL)
	}
	if strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".localhost") {
		return fmt.Errorf("%w: host %q", ErrBlockedTarget, host)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if IsBlockedAddr(addr) {
			return fmt.Errorf("%w: %s", ErrBlockedTarget, addr)
		}
	}
	return nil
}

// SafeDialer returns a net.Dialer that blocks connections to any SSRF-restricted
// IP address at socket dial time (after DNS resolution), mitigating DNS rebinding.
func SafeDialer(base *net.Dialer) *net.Dialer {
	var d net.Dialer
	if base != nil {
		d = *base
	} else {
		d = net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}
	}
	prevControl := d.Control
	d.Control = func(network, address string, c syscall.RawConn) error {
		ap, err := netip.ParseAddrPort(address)
		if err != nil {
			return fmt.Errorf("%w: invalid address %q", ErrBlockedTarget, address)
		}
		if IsBlockedAddr(ap.Addr()) {
			return fmt.Errorf("%w: %s", ErrBlockedTarget, ap.Addr())
		}
		if prevControl != nil {
			return prevControl(network, address, c)
		}
		return nil
	}
	return &d
}

// SafeHTTPClient returns an http.Client suitable for tracker scrapes and webseed
// fetches that enforces SSRF checks both at dial time and on every redirect hop.
func SafeHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 15 * time.Second
	}
	dialer := SafeDialer(&net.Dialer{
		Timeout:   timeout,
		KeepAlive: 30 * time.Second,
	})
	transport := &http.Transport{
		Proxy:               nil, // never route through ambient HTTP_PROXY into internal nets
		DialContext:         func(ctx context.Context, network, addr string) (net.Conn, error) {
			return dialer.DialContext(ctx, network, addr)
		},
		MaxIdleConns:          16,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= 5 {
				return ErrTooManyRedirects
			}
			return ValidateTrackerURL(req.URL.String())
		},
	}
}
