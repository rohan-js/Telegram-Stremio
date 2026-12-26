//! Dial-time SSRF blocker and redirect validator for `tgstream`.
//!
//! Validates outbound HTTP(S) target URLs, resolves hostnames, and rejects any
//! destination where **any** resolved IP falls inside private, loopback,
//! link-local (including cloud IMDS `169.254.169.254`), CGNAT, internal tunnel
//! (`10.77.0.0/30`), unspecified, multicast, or broadcast ranges — including
//! IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`).

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs};
use std::sync::LazyLock;

use ipnet::{Ipv4Net, Ipv6Net};
use thiserror::Error;
use url::{Host, Url};

/// Maximum number of HTTP redirects permitted during outbound fetches.
pub const MAX_REDIRECTS: usize = 5;

/// Errors returned by SSRF validation and resolution helpers.
#[derive(Debug, Error)]
pub enum SsrfError {
    #[error("invalid URL: {0}")]
    InvalidUrl(#[from] url::ParseError),

    #[error("disallowed URL scheme `{scheme}`; only http and https are permitted")]
    DisallowedScheme { scheme: String },

    #[error("URL is missing a host")]
    MissingHost,

    #[error("URL is missing a valid port")]
    MissingPort,

    #[error("DNS resolution failed for `{host}`: {source}")]
    ResolutionFailed {
        host: String,
        #[source]
        source: std::io::Error,
    },

    #[error("DNS resolution returned no addresses for `{host}`")]
    NoAddresses { host: String },

    #[error("blocked IP address `{ip}` resolved for host `{host}`")]
    BlockedIp { host: String, ip: IpAddr },

    #[error("redirect hop {hop} exceeds maximum allowed ({max})")]
    TooManyRedirects { hop: usize, max: usize },
}

static BLOCKED_V4_NETS: LazyLock<Vec<Ipv4Net>> = LazyLock::new(|| {
    [
        "0.0.0.0/8",        // "This network" / unspecified (RFC 1122)
        "10.0.0.0/8",       // Private-Use (RFC 1918)
        "10.77.0.0/30",     // Internal WireGuard / tunnel subnet (explicitly listed)
        "100.64.0.0/10",    // Shared Address Space / CGNAT (RFC 6598)
        "127.0.0.0/8",      // Loopback (RFC 1122)
        "169.254.0.0/16",   // Link-Local, incl. cloud IMDS 169.254.169.254 (RFC 3927)
        "172.16.0.0/12",    // Private-Use (RFC 1918)
        "192.168.0.0/16",   // Private-Use (RFC 1918)
        "224.0.0.0/4",      // Multicast (RFC 5771)
        "240.0.0.0/4",      // Reserved for future use (RFC 1112)
        "255.255.255.255/32", // Limited Broadcast (RFC 919)
    ]
    .into_iter()
    .map(|cidr| cidr.parse::<Ipv4Net>().expect("valid IPv4 CIDR"))
    .collect()
});

static BLOCKED_V6_NETS: LazyLock<Vec<Ipv6Net>> = LazyLock::new(|| {
    [
        "::/128",    // Unspecified (RFC 4291)
        "::1/128",   // Loopback (RFC 4291)
        "fc00::/7",  // Unique Local Address (RFC 4193)
        "fe80::/10", // Link-Local Unicast (RFC 4291)
        "ff00::/8",  // Multicast (RFC 4291)
    ]
    .into_iter()
    .map(|cidr| cidr.parse::<Ipv6Net>().expect("valid IPv6 CIDR"))
    .collect()
});

fn is_blocked_v4(ip: Ipv4Addr) -> bool {
    if ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_multicast()
        || ip.is_broadcast()
    {
        return true;
    }
    BLOCKED_V4_NETS.iter().any(|net| net.contains(&ip))
}

fn is_blocked_v6(ip: Ipv6Addr) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_blocked_v4(v4);
    }
    if ip.is_unspecified() || ip.is_loopback() || ip.is_multicast() {
        return true;
    }
    BLOCKED_V6_NETS.iter().any(|net| net.contains(&ip))
}

/// Returns `true` if `ip` is in a blocked range and must never be dialed.
///
/// IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) are unwrapped via
/// [`Ipv6Addr::to_ipv4_mapped`] and evaluated against the IPv4 blocklist.
#[must_use]
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4),
        IpAddr::V6(v6) => is_blocked_v6(v6),
    }
}

/// Validates that `url_str` uses `http` or `https`, resolves its host to socket
/// addresses, and returns the resolved addresses only if **every** address is
/// permitted by [`is_blocked_ip`].
pub fn validate_and_resolve(url_str: &str) -> Result<Vec<SocketAddr>, SsrfError> {
    let parsed = Url::parse(url_str)?;

    let scheme = parsed.scheme();
    if scheme != "http" && scheme != "https" {
        return Err(SsrfError::DisallowedScheme {
            scheme: scheme.to_owned(),
        });
    }

    let port = parsed.port_or_known_default().ok_or(SsrfError::MissingPort)?;
    let host = parsed.host().ok_or(SsrfError::MissingHost)?;
    let host_str = parsed.host_str().ok_or(SsrfError::MissingHost)?;

    let addrs: Vec<SocketAddr> = match host {
        Host::Ipv4(v4) => vec![SocketAddr::new(IpAddr::V4(v4), port)],
        Host::Ipv6(v6) => vec![SocketAddr::new(IpAddr::V6(v6), port)],
        Host::Domain(domain) => (domain, port)
            .to_socket_addrs()
            .map_err(|source| SsrfError::ResolutionFailed {
                host: host_str.to_owned(),
                source,
            })?
            .collect(),
    };

    if addrs.is_empty() {
        return Err(SsrfError::NoAddresses {
            host: host_str.to_owned(),
        });
    }

    for addr in &addrs {
        if is_blocked_ip(addr.ip()) {
            return Err(SsrfError::BlockedIp {
                host: host_str.to_owned(),
                ip: addr.ip(),
            });
        }
    }

    Ok(addrs)
}

/// Checks whether following a redirect to `url_str` at 1-based redirect count
/// `hop` is allowed.
///
/// Rejects when `hop > MAX_REDIRECTS`, otherwise validates and resolves
/// `url_str` via [`validate_and_resolve`].
pub fn is_redirect_allowed(url_str: &str, hop: usize) -> Result<Vec<SocketAddr>, SsrfError> {
    if hop > MAX_REDIRECTS {
        return Err(SsrfError::TooManyRedirects {
            hop,
            max: MAX_REDIRECTS,
        });
    }
    validate_and_resolve(url_str)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_ip(s: &str) -> IpAddr {
        s.parse().expect("valid IP literal")
    }

    #[test]
    fn blocks_private_and_special_ipv4() {
        let blocked = [
            "0.0.0.0",
            "0.1.2.3",
            "10.0.0.1",
            "10.77.0.1",
            "10.77.0.2",
            "10.255.255.254",
            "100.64.0.1",
            "100.127.255.254",
            "127.0.0.1",
            "127.255.255.254",
            "169.254.0.1",
            "169.254.169.254",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.0.1",
            "192.168.1.100",
            "224.0.0.1",
            "239.255.255.255",
            "240.0.0.1",
            "255.255.255.255",
        ];
        for ip in blocked {
            assert!(is_blocked_ip(parse_ip(ip)), "expected {ip} to be blocked");
        }
    }

    #[test]
    fn blocks_private_and_special_ipv6() {
        let blocked = [
            "::",
            "::1",
            "fc00::1",
            "fd12:3456:789a::1",
            "fe80::1",
            "febf:ffff:ffff:ffff::1",
            "ff02::1",
        ];
        for ip in blocked {
            assert!(is_blocked_ip(parse_ip(ip)), "expected {ip} to be blocked");
        }
    }

    #[test]
    fn handles_ipv4_mapped_ipv6() {
        let blocked_mapped = [
            "::ffff:0.0.0.0",
            "::ffff:10.77.0.2",
            "::ffff:100.64.0.1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::ffff:172.16.0.1",
            "::ffff:192.168.1.1",
        ];
        for ip in blocked_mapped {
            assert!(
                is_blocked_ip(parse_ip(ip)),
                "expected mapped IPv6 {ip} to be blocked"
            );
        }

        let allowed_mapped = ["::ffff:1.1.1.1", "::ffff:8.8.8.8", "::ffff:93.184.216.34"];
        for ip in allowed_mapped {
            assert!(
                !is_blocked_ip(parse_ip(ip)),
                "expected mapped public IPv6 {ip} to be allowed"
            );
        }
    }

    #[test]
    fn allows_public_ips() {
        let allowed = [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "100.63.255.255",
            "100.128.0.1",
            "172.15.255.255",
            "172.32.0.1",
            "149.154.167.50",
            "2606:2800:220:1:248:1893:25c8:1946",
            "2001:4860:4860::8888",
        ];
        for ip in allowed {
            assert!(!is_blocked_ip(parse_ip(ip)), "expected {ip} to be allowed");
        }
    }

    #[test]
    fn rejects_disallowed_schemes() {
        for url in [
            "file:///etc/passwd",
            "ftp://example.com/a",
            "gopher://1.1.1.1:70/",
            "javascript:alert(1)",
        ] {
            let err = validate_and_resolve(url).expect_err("scheme must be rejected");
            assert!(matches!(err, SsrfError::DisallowedScheme { .. }), "got {err:?}");
        }
    }

    #[test]
    fn validates_ip_literal_urls() {
        let err = validate_and_resolve("http://169.254.169.254/latest/meta-data/")
            .expect_err("IMDS must be blocked");
        assert!(matches!(err, SsrfError::BlockedIp { .. }));

        let err = validate_and_resolve("http://10.77.0.2:8080/health")
            .expect_err("10.77.0.2 must be blocked");
        assert!(matches!(err, SsrfError::BlockedIp { .. }));

        let err = validate_and_resolve("http://[::ffff:127.0.0.1]:8000/")
            .expect_err("IPv4-mapped loopback must be blocked");
        assert!(matches!(err, SsrfError::BlockedIp { .. }));

        let addrs = validate_and_resolve("https://1.1.1.1/cdn-cgi/trace")
            .expect("public IP literal should pass");
        assert_eq!(addrs, vec!["1.1.1.1:443".parse().unwrap()]);
    }

    #[test]
    fn enforces_redirect_hop_limit() {
        let addrs = is_redirect_allowed("https://1.1.1.1/", MAX_REDIRECTS)
            .expect("hop == MAX_REDIRECTS should be allowed");
        assert_eq!(addrs.len(), 1);

        let err = is_redirect_allowed("https://1.1.1.1/", MAX_REDIRECTS + 1)
            .expect_err("hop > MAX_REDIRECTS must be rejected");
        assert!(matches!(
            err,
            SsrfError::TooManyRedirects {
                hop: 6,
                max: MAX_REDIRECTS
            }
        ));

        let err = is_redirect_allowed("http://169.254.169.254/", 1)
            .expect_err("redirect to IMDS must be rejected");
        assert!(matches!(err, SsrfError::BlockedIp { .. }));
    }
}
