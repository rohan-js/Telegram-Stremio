//! Peer IP/port SSRF and bogon filter (`#756`-style defense).
//!
//! Blocks loopback, RFC 1918 private, link-local / cloud IMDS (`169.254.169.254`),
//! CGNAT (`100.64.0.0/10`), multicast, unspecified, broadcast, documentation ranges,
//! zero ports, and IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`).
//! Reuses [`ssrf_net::is_blocked_ip`] as the final authoritative blocklist check.

#![allow(dead_code)]

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::LazyLock;

use ipnet::{Ipv4Net, Ipv6Net};
use thiserror::Error;

/// Reason a peer address was rejected by [`PeerFilter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PeerRejectReason {
    #[error("peer port must be non-zero")]
    ZeroPort,
    #[error("unspecified address is blocked")]
    Unspecified,
    #[error("loopback address is blocked")]
    Loopback,
    #[error("private address is blocked")]
    Private,
    #[error("link-local / metadata address is blocked")]
    LinkLocal,
    #[error("CGNAT shared address space (100.64.0.0/10) is blocked")]
    Cgnat,
    #[error("multicast address is blocked")]
    Multicast,
    #[error("broadcast address is blocked")]
    Broadcast,
    #[error("documentation address range is blocked")]
    Documentation,
    #[error("reserved or blocked address range")]
    Reserved,
}

static CGNAT_V4: LazyLock<Ipv4Net> =
    LazyLock::new(|| "100.64.0.0/10".parse().expect("valid CGNAT CIDR"));

static DOC_V4_NETS: LazyLock<Vec<Ipv4Net>> = LazyLock::new(|| {
    ["192.0.2.0/24", "198.51.100.0/24", "203.0.113.0/24"]
        .into_iter()
        .map(|cidr| cidr.parse::<Ipv4Net>().expect("valid IPv4 doc CIDR"))
        .collect()
});

static ULA_V6: LazyLock<Ipv6Net> =
    LazyLock::new(|| "fc00::/7".parse().expect("valid IPv6 ULA CIDR"));

static LINK_LOCAL_V6: LazyLock<Ipv6Net> =
    LazyLock::new(|| "fe80::/10".parse().expect("valid IPv6 link-local CIDR"));

static DOC_V6: LazyLock<Ipv6Net> =
    LazyLock::new(|| "2001:db8::/32".parse().expect("valid IPv6 doc CIDR"));

/// Stateless BitTorrent peer address filter preventing SSRF and bogon dialing.
#[derive(Debug, Default, Clone, Copy)]
pub struct PeerFilter;

impl PeerFilter {
    /// Returns `Ok(())` if `(ip, port)` is a safe public peer endpoint,
    /// or `Err(PeerRejectReason)` explaining why it was rejected.
    pub fn is_allowed(ip: IpAddr, port: u16) -> Result<(), PeerRejectReason> {
        if port == 0 {
            return Err(PeerRejectReason::ZeroPort);
        }
        match ip {
            IpAddr::V4(v4) => check_v4(v4),
            IpAddr::V6(v6) => check_v6(v6),
        }
    }

    /// Convenience wrapper for validating a [`SocketAddr`].
    pub fn is_socket_addr_allowed(addr: SocketAddr) -> Result<(), PeerRejectReason> {
        Self::is_allowed(addr.ip(), addr.port())
    }
}

fn check_v4(ip: Ipv4Addr) -> Result<(), PeerRejectReason> {
    if ip.is_unspecified() || ip.octets()[0] == 0 {
        return Err(PeerRejectReason::Unspecified);
    }
    if ip.is_loopback() {
        return Err(PeerRejectReason::Loopback);
    }
    if ip.is_private() {
        return Err(PeerRejectReason::Private);
    }
    if ip.is_link_local() {
        return Err(PeerRejectReason::LinkLocal);
    }
    if CGNAT_V4.contains(&ip) {
        return Err(PeerRejectReason::Cgnat);
    }
    if ip.is_multicast() {
        return Err(PeerRejectReason::Multicast);
    }
    if ip.is_broadcast() {
        return Err(PeerRejectReason::Broadcast);
    }
    if DOC_V4_NETS.iter().any(|net| net.contains(&ip)) {
        return Err(PeerRejectReason::Documentation);
    }
    // Final check delegates to the workspace `ssrf-net` crate so any additional
    // ranges added there (e.g. reserved / internal tunnels) stay blocked here.
    if ssrf_net::is_blocked_ip(IpAddr::V4(ip)) {
        return Err(PeerRejectReason::Reserved);
    }
    Ok(())
}

fn check_v6(ip: Ipv6Addr) -> Result<(), PeerRejectReason> {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return check_v4(v4);
    }
    if ip.is_unspecified() {
        return Err(PeerRejectReason::Unspecified);
    }
    if ip.is_loopback() {
        return Err(PeerRejectReason::Loopback);
    }
    if ULA_V6.contains(&ip) {
        return Err(PeerRejectReason::Private);
    }
    if LINK_LOCAL_V6.contains(&ip) {
        return Err(PeerRejectReason::LinkLocal);
    }
    if ip.is_multicast() {
        return Err(PeerRejectReason::Multicast);
    }
    if DOC_V6.contains(&ip) {
        return Err(PeerRejectReason::Documentation);
    }
    if ssrf_net::is_blocked_ip(IpAddr::V6(ip)) {
        return Err(PeerRejectReason::Reserved);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().expect("valid IP literal")
    }

    #[test]
    fn blocks_zero_port() {
        assert_eq!(
            PeerFilter::is_allowed(ip("1.1.1.1"), 0),
            Err(PeerRejectReason::ZeroPort)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("2001:4860:4860::8888"), 0),
            Err(PeerRejectReason::ZeroPort)
        );
    }

    #[test]
    fn blocks_loopback_private_link_local_and_cgnat() {
        assert_eq!(
            PeerFilter::is_allowed(ip("127.0.0.1"), 6881),
            Err(PeerRejectReason::Loopback)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("::1"), 6881),
            Err(PeerRejectReason::Loopback)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("169.254.169.254"), 80),
            Err(PeerRejectReason::LinkLocal)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("fe80::1"), 6881),
            Err(PeerRejectReason::LinkLocal)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("10.77.0.2"), 9077),
            Err(PeerRejectReason::Private)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("172.16.0.1"), 6881),
            Err(PeerRejectReason::Private)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("192.168.1.1"), 6881),
            Err(PeerRejectReason::Private)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("fc00::1"), 6881),
            Err(PeerRejectReason::Private)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("100.64.0.1"), 6881),
            Err(PeerRejectReason::Cgnat)
        );
    }

    #[test]
    fn blocks_special_ranges_and_documentation() {
        assert_eq!(
            PeerFilter::is_allowed(ip("0.0.0.0"), 6881),
            Err(PeerRejectReason::Unspecified)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("::"), 6881),
            Err(PeerRejectReason::Unspecified)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("224.0.0.1"), 6881),
            Err(PeerRejectReason::Multicast)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("ff02::1"), 6881),
            Err(PeerRejectReason::Multicast)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("255.255.255.255"), 6881),
            Err(PeerRejectReason::Broadcast)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("192.0.2.1"), 6881),
            Err(PeerRejectReason::Documentation)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("198.51.100.1"), 6881),
            Err(PeerRejectReason::Documentation)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("203.0.113.1"), 6881),
            Err(PeerRejectReason::Documentation)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("2001:db8::1"), 6881),
            Err(PeerRejectReason::Documentation)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("240.0.0.1"), 6881),
            Err(PeerRejectReason::Reserved)
        );
    }

    #[test]
    fn unwraps_ipv4_mapped_ipv6() {
        assert_eq!(
            PeerFilter::is_allowed(ip("::ffff:127.0.0.1"), 6881),
            Err(PeerRejectReason::Loopback)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("::ffff:169.254.169.254"), 80),
            Err(PeerRejectReason::LinkLocal)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("::ffff:10.77.0.2"), 9077),
            Err(PeerRejectReason::Private)
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("::ffff:100.64.0.1"), 6881),
            Err(PeerRejectReason::Cgnat)
        );
        assert_eq!(PeerFilter::is_allowed(ip("::ffff:1.1.1.1"), 6881), Ok(()));
    }

    #[test]
    fn allows_public_ipv4_and_ipv6() {
        assert_eq!(PeerFilter::is_allowed(ip("1.1.1.1"), 6881), Ok(()));
        assert_eq!(PeerFilter::is_allowed(ip("8.8.8.8"), 51413), Ok(()));
        assert_eq!(
            PeerFilter::is_allowed(ip("2606:2800:220:1:248:1893:25c8:1946"), 6881),
            Ok(())
        );
        assert_eq!(
            PeerFilter::is_allowed(ip("2001:4860:4860::8888"), 443),
            Ok(())
        );
    }
}
