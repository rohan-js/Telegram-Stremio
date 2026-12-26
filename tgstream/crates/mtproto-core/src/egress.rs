//! Socket egress policy (`fwmark 0x5741` WARP / `0x0` Direct), `SO_RESERVE_MEM`,
//! and adaptive EWMA+MAD lane scoring with hedge budget gating.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use socket2::{Domain, Protocol, Socket, Type};

use crate::pool::EgressLane;

/// Direct egress firewall mark.
pub const MARK_DIRECT: u32 = 0x0;

/// WARP egress firewall mark reusing live Box A `wg-warp` routing table.
pub const MARK_WARP: u32 = 0x5741;

/// Linux `SO_RESERVE_MEM` socket option number.
pub const SO_RESERVE_MEM: i32 = 73;

/// Best-effort per-socket memory reservation (2 MiB).
pub const RESERVE_MEM_BYTES: i32 = 2 * 1024 * 1024;

/// Open a non-blocking TCP socket configured for the specified egress lane.
///
/// On Linux:
/// - Applies `SO_MARK` (`MARK_WARP = 0x5741` for `EgressLane::Warp`, `MARK_DIRECT = 0x0` otherwise)
/// - Applies best-effort `SO_RESERVE_MEM` (2 MiB)
pub fn open_lane_tcp_socket(lane: EgressLane, remote: SocketAddr) -> io::Result<Socket> {
    let domain = if remote.is_ipv4() {
        Domain::IPV4
    } else {
        Domain::IPV6
    };
    let socket = Socket::new(domain, Type::STREAM, Some(Protocol::TCP))?;
    socket.set_tcp_nodelay(true)?;
    socket.set_nonblocking(true)?;

    #[cfg(target_os = "linux")]
    {
        let mark = match lane {
            EgressLane::Warp => MARK_WARP,
            EgressLane::Direct | EgressLane::Relay => MARK_DIRECT,
        };
        if let Err(err) = socket.set_mark(mark) {
            tracing::warn!(lane = lane.label(), mark, %err, "failed to set SO_MARK on lane socket");
        }
        apply_reserve_mem_linux(&socket, RESERVE_MEM_BYTES);
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = lane;
    }

    match socket.connect(&remote.into()) {
        Ok(()) => {}
        Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
        #[cfg(unix)]
        Err(ref e) if e.raw_os_error() == Some(libc::EINPROGRESS) => {}
        Err(e) => return Err(e),
    }

    Ok(socket)
}

#[cfg(target_os = "linux")]
fn apply_reserve_mem_linux(socket: &Socket, bytes: i32) {
    use std::os::unix::io::AsRawFd;
    let fd = socket.as_raw_fd();
    // SAFETY: `fd` is an open socket owned by `socket`, and `bytes` is a valid i32 pointer.
    let rc = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            SO_RESERVE_MEM,
            (&bytes as *const i32).cast::<libc::c_void>(),
            core::mem::size_of::<i32>() as libc::socklen_t,
        )
    };
    if rc != 0 {
        let err = io::Error::last_os_error();
        tracing::debug!(bytes, %err, "SO_RESERVE_MEM unavailable or denied; continuing");
    }
}

/// Per-`(lane, dc_id)` EWMA + MAD telemetry state.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LaneStats {
    pub mu_ms: f64,
    pub mad_ms: f64,
    pub loss_ewma: f64,
    pub throughput_mbps: f64,
    pub samples: u64,
}

impl Default for LaneStats {
    fn default() -> Self {
        Self {
            mu_ms: 0.0,
            mad_ms: 0.0,
            loss_ewma: 0.0,
            throughput_mbps: 0.0,
            samples: 0,
        }
    }
}

impl LaneStats {
    /// Robust dispersion estimate `sigma ≈ 1.4826 * MAD`.
    #[inline]
    pub fn sigma_ms(&self) -> f64 {
        1.4826 * self.mad_ms
    }
}

/// EWMA + MAD lane scorer with adaptive hedge delay and rolling 10% hedge budget.
#[derive(Debug)]
pub struct LaneScorer {
    stats: HashMap<(EgressLane, u8), LaneStats>,
    hedge_history: VecDeque<bool>,
    budget_window: usize,
}

impl Default for LaneScorer {
    fn default() -> Self {
        Self::new(100)
    }
}

impl LaneScorer {
    pub const EWMA_ALPHA: f64 = 0.15;
    pub const HEDGE_MIN_MS: u64 = 120;
    pub const HEDGE_MAX_MS: u64 = 1500;
    pub const HEDGE_BUDGET_RATIO: f64 = 0.10;
    pub const HEADROOM_HEDGE_GATE: f64 = 0.80;

    pub fn new(budget_window: usize) -> Self {
        Self {
            stats: HashMap::new(),
            hedge_history: VecDeque::with_capacity(budget_window.max(10)),
            budget_window: budget_window.max(10),
        }
    }

    /// Record a completed request sample for `(lane, dc_id)`.
    pub fn record_sample(
        &mut self,
        lane: EgressLane,
        dc_id: u8,
        latency_ms: f64,
        throughput_mbps: f64,
        failed: bool,
    ) {
        let s = self.stats.entry((lane, dc_id)).or_default();
        let loss = if failed { 1.0 } else { 0.0 };
        if s.samples == 0 {
            s.mu_ms = latency_ms.max(0.0);
            s.mad_ms = 0.0;
            s.loss_ewma = loss;
            s.throughput_mbps = throughput_mbps.max(0.0);
        } else {
            let a = Self::EWMA_ALPHA;
            let abs_err = (latency_ms - s.mu_ms).abs();
            s.mu_ms = (1.0 - a) * s.mu_ms + a * latency_ms.max(0.0);
            s.mad_ms = (1.0 - a) * s.mad_ms + a * abs_err;
            s.loss_ewma = (1.0 - a) * s.loss_ewma + a * loss;
            s.throughput_mbps = (1.0 - a) * s.throughput_mbps + a * throughput_mbps.max(0.0);
        }
        s.samples += 1;
    }

    pub fn get(&self, lane: EgressLane, dc_id: u8) -> Option<&LaneStats> {
        self.stats.get(&(lane, dc_id))
    }

    /// Compute lane quality score `S(l, d)` (higher is better).
    ///
    /// Balances throughput positively against latency, jitter (`MAD`), and loss.
    pub fn score(&self, lane: EgressLane, dc_id: u8) -> f64 {
        let Some(s) = self.stats.get(&(lane, dc_id)) else {
            // Neutral prior so unprobed lanes remain eligible for exploration.
            return 1.0;
        };
        let latency_penalty = 1.0 + (s.mu_ms + s.mad_ms) / 100.0;
        let reliability = (1.0 - s.loss_ewma).clamp(0.01, 1.0);
        (1.0 + s.throughput_mbps) * reliability / latency_penalty
    }

    /// Adaptive hedge delay: `clamp(mu + 2.5 * sigma, 120ms, 1500ms)`.
    pub fn hedge_delay(&self, lane: EgressLane, dc_id: u8) -> Duration {
        let Some(s) = self.stats.get(&(lane, dc_id)) else {
            return Duration::from_millis(Self::HEDGE_MIN_MS);
        };
        let raw_ms = s.mu_ms + 2.5 * s.sigma_ms();
        let clamped = raw_ms.clamp(Self::HEDGE_MIN_MS as f64, Self::HEDGE_MAX_MS as f64);
        Duration::from_millis(clamped.round() as u64)
    }

    /// Record whether a request dispatched a hedged replica.
    pub fn record_request(&mut self, was_hedged: bool) {
        if self.hedge_history.len() == self.budget_window {
            self.hedge_history.pop_front();
        }
        self.hedge_history.push_back(was_hedged);
    }

    /// Current rolling ratio of hedged requests (`0.0..=1.0`).
    pub fn hedge_ratio(&self) -> f64 {
        if self.hedge_history.is_empty() {
            return 0.0;
        }
        let hedged = self.hedge_history.iter().filter(|&&h| h).count();
        (hedged as f64) / (self.hedge_history.len() as f64)
    }

    /// Gate hedging on both headroom (`<= 80%`) and rolling hedge budget (`<= 10%`).
    pub fn can_hedge(&self, headroom_utilization: f64) -> bool {
        if headroom_utilization > Self::HEADROOM_HEDGE_GATE {
            return false;
        }
        self.hedge_ratio() < Self::HEDGE_BUDGET_RATIO
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marks_match_box_a_warp_table() {
        assert_eq!(MARK_DIRECT, 0x0);
        assert_eq!(MARK_WARP, 0x5741);
        assert_eq!(SO_RESERVE_MEM, 73);
        assert_eq!(EgressLane::Warp.fwmark(), MARK_WARP);
        assert_eq!(EgressLane::Direct.fwmark(), MARK_DIRECT);
    }

    #[test]
    fn ewma_mad_and_hedge_delay_clamping() {
        let mut scorer = LaneScorer::new(100);
        // Unprobed lane clamps to min 120ms.
        assert_eq!(scorer.hedge_delay(EgressLane::Direct, 4), Duration::from_millis(120));

        // Very fast lane still clamps at >= 120ms.
        scorer.record_sample(EgressLane::Direct, 4, 20.0, 50.0, false);
        assert_eq!(scorer.hedge_delay(EgressLane::Direct, 4), Duration::from_millis(120));

        // High-latency jittery lane clamps at <= 1500ms.
        for _ in 0..20 {
            scorer.record_sample(EgressLane::Warp, 4, 1800.0, 5.0, false);
            scorer.record_sample(EgressLane::Warp, 4, 2200.0, 5.0, false);
        }
        assert_eq!(scorer.hedge_delay(EgressLane::Warp, 4), Duration::from_millis(1500));

        // Better lane scores strictly higher.
        assert!(scorer.score(EgressLane::Direct, 4) > scorer.score(EgressLane::Warp, 4));
    }

    #[test]
    fn hedge_budget_and_headroom_gate() {
        let mut scorer = LaneScorer::new(20);
        for _ in 0..18 {
            scorer.record_request(false);
        }
        // 0/18 hedged -> allowed when headroom <= 80%
        assert!(scorer.can_hedge(0.50));
        assert!(!scorer.can_hedge(0.81));

        // Push to 2/20 = 10% -> budget exhausted
        scorer.record_request(true);
        scorer.record_request(true);
        assert!((scorer.hedge_ratio() - 0.10).abs() < 1e-9);
        assert!(!scorer.can_hedge(0.50));
    }
}
