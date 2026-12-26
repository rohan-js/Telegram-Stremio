//! Multi-token bot lane parsing, pool configuration, AIMD pipelining window,
//! sliding-window headroom tracker, and `(bot_idx, dc_id)` cooldown registry.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use dashmap::DashMap;

/// Default private relay egress target on Box B (`telegram-filelink-ubuntu`).
pub const DEFAULT_RELAY_ADDR: &str = "10.77.0.2:9077";

/// Egress routing lane for a bot client.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EgressLane {
    Direct,
    Warp,
    Relay,
}

impl EgressLane {
    #[inline]
    pub const fn fwmark(self) -> u32 {
        match self {
            EgressLane::Direct | EgressLane::Relay => 0x0,
            EgressLane::Warp => 0x5741,
        }
    }

    #[inline]
    pub const fn label(self) -> &'static str {
        match self {
            EgressLane::Direct => "direct",
            EgressLane::Warp => "warp",
            EgressLane::Relay => "relay",
        }
    }
}

/// Configuration for a single `MULTI_TOKEN<slot>` bot worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotLaneConfig {
    pub slot: u8,
    pub token: String,
    pub lane: EgressLane,
    pub relay_addr: Option<String>,
}

/// Parse `MULTI_TOKEN1..=8` matching live Box A lane assignments:
/// - `MULTI_TOKEN1, 2, 3` -> Direct (`fwmark 0x0`)
/// - `MULTI_TOKEN4, 5` -> WARP (`fwmark 0x5741`)
/// - `MULTI_TOKEN6` -> intentionally absent/skipped on live Box A
/// - `MULTI_TOKEN7, 8` -> Relay (`10.77.0.2:9077`)
pub fn parse_multi_tokens_env<F>(get_env: F) -> Vec<BotLaneConfig>
where
    F: Fn(&str) -> Option<String>,
{
    let relay_addr = get_env("TGSTREAM_RELAY_ADDR")
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_RELAY_ADDR.to_owned());

    let mut out = Vec::new();
    for slot in 1..=8u8 {
        let (lane, relay) = match slot {
            1..=3 => (EgressLane::Direct, None),
            4..=5 => (EgressLane::Warp, None),
            6 => continue, // Live Box A has NO MULTI_TOKEN6.
            7..=8 => (EgressLane::Relay, Some(relay_addr.clone())),
            _ => continue,
        };
        let key = format!("MULTI_TOKEN{slot}");
        if let Some(raw) = get_env(&key) {
            let token = raw.trim();
            if !token.is_empty() {
                out.push(BotLaneConfig {
                    slot,
                    token: token.to_owned(),
                    lane,
                    relay_addr: relay,
                });
            }
        }
    }
    out
}

/// Convenience wrapper reading `MULTI_TOKEN*` from `std::env::var`.
pub fn parse_multi_tokens_from_std_env() -> Vec<BotLaneConfig> {
    parse_multi_tokens_env(|k| std::env::var(k).ok())
}

/// Session and pipelining pool parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PoolConfig {
    /// Parallel `media_only` MTProto sessions per DC (default: 2).
    pub media_only_sessions_per_dc: usize,
    /// Max in-flight `upload.getFile` requests per `media_only` session (default: 4 => 2×4).
    pub media_only_inflight_per_session: usize,
    /// Cap on fallback regular DC connections when `media_only` is unavailable (default: 2).
    pub fallback_regular_dc_cap: usize,
}

impl Default for PoolConfig {
    fn default() -> Self {
        Self {
            media_only_sessions_per_dc: 2,
            media_only_inflight_per_session: 4,
            fallback_regular_dc_cap: 2,
        }
    }
}

/// AIMD congestion window for MTProto pipelining (`cwnd` start 4 or 6, max 16).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AimdWindow {
    cwnd: usize,
    min_cwnd: usize,
    max_cwnd: usize,
    ack_accum: usize,
}

impl AimdWindow {
    pub fn new(initial: usize, max_cwnd: usize) -> Self {
        let max_cwnd = max_cwnd.max(1);
        let cwnd = initial.clamp(1, max_cwnd);
        Self {
            cwnd,
            min_cwnd: 1,
            max_cwnd,
            ack_accum: 0,
        }
    }

    pub fn new_standard() -> Self {
        Self::new(4, 16)
    }

    pub fn new_aggressive() -> Self {
        Self::new(6, 16)
    }

    #[inline]
    pub const fn cwnd(&self) -> usize {
        self.cwnd
    }

    /// Additive increase: increments `cwnd` by 1 after `cwnd` successful acks.
    pub fn on_success(&mut self) {
        self.ack_accum += 1;
        if self.ack_accum >= self.cwnd {
            self.ack_accum = 0;
            self.cwnd = (self.cwnd + 1).min(self.max_cwnd);
        }
    }

    /// Multiplicative decrease: halve `cwnd` on connection reset or `FLOOD_WAIT`.
    pub fn on_reset_or_flood(&mut self) {
        self.cwnd = (self.cwnd / 2).max(self.min_cwnd);
        self.ack_accum = 0;
    }
}

/// Sliding-window bandwidth headroom tracker across 10s / 60s / 600s horizons.
#[derive(Debug)]
pub struct HeadroomTracker {
    capacity_bps: f64,
    samples: VecDeque<(Instant, u64)>,
}

impl HeadroomTracker {
    pub const WINDOW_10S: Duration = Duration::from_secs(10);
    pub const WINDOW_60S: Duration = Duration::from_secs(60);
    pub const WINDOW_600S: Duration = Duration::from_secs(600);
    pub const HEDGE_SUPPRESS_THRESHOLD: f64 = 0.80;

    pub fn new(capacity_bps: f64) -> Self {
        Self {
            capacity_bps: capacity_bps.max(1.0),
            samples: VecDeque::new(),
        }
    }

    pub fn record(&mut self, now: Instant, bytes: u64) {
        self.prune(now);
        self.samples.push_back((now, bytes));
    }

    pub fn utilization(&mut self, now: Instant, window: Duration) -> f64 {
        self.prune(now);
        let cutoff = now.checked_sub(window);
        let bytes: u64 = self
            .samples
            .iter()
            .filter(|(ts, _)| cutoff.map_or(true, |c| *ts >= c))
            .map(|(_, b)| *b)
            .sum();
        let bits = (bytes as f64) * 8.0;
        let bps = bits / window.as_secs_f64().max(0.001);
        bps / self.capacity_bps
    }

    pub fn utilization_10s(&mut self, now: Instant) -> f64 {
        self.utilization(now, Self::WINDOW_10S)
    }

    pub fn utilization_60s(&mut self, now: Instant) -> f64 {
        self.utilization(now, Self::WINDOW_60S)
    }

    pub fn utilization_600s(&mut self, now: Instant) -> f64 {
        self.utilization(now, Self::WINDOW_600S)
    }

    pub fn max_utilization(&mut self, now: Instant) -> f64 {
        self.utilization_10s(now)
            .max(self.utilization_60s(now))
            .max(self.utilization_600s(now))
    }

    pub fn should_suppress_hedge(&mut self, now: Instant) -> bool {
        self.max_utilization(now) > Self::HEDGE_SUPPRESS_THRESHOLD
    }

    fn prune(&mut self, now: Instant) {
        if let Some(cutoff) = now.checked_sub(Self::WINDOW_600S) {
            while let Some((ts, _)) = self.samples.front() {
                if *ts < cutoff {
                    self.samples.pop_front();
                } else {
                    break;
                }
            }
        }
    }
}

/// Concurrent `(bot_idx, dc_id)` cooldown tracker for `FLOOD_WAIT` and error backoff.
#[derive(Debug, Default)]
pub struct CooldownTracker {
    until: DashMap<(u8, u8), Instant>,
}

impl CooldownTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_cooldown(&self, bot_idx: u8, dc_id: u8, duration: Duration, now: Instant) {
        let target = now + duration;
        self.until
            .entry((bot_idx, dc_id))
            .and_modify(|existing| {
                if target > *existing {
                    *existing = target;
                }
            })
            .or_insert(target);
    }

    pub fn is_cooling_down(&self, bot_idx: u8, dc_id: u8, now: Instant) -> bool {
        match self.until.get(&(bot_idx, dc_id)) {
            Some(entry) => *entry > now,
            None => false,
        }
    }

    pub fn remaining(&self, bot_idx: u8, dc_id: u8, now: Instant) -> Option<Duration> {
        let entry = self.until.get(&(bot_idx, dc_id))?;
        if *entry > now {
            Some(*entry - now)
        } else {
            None
        }
    }

    pub fn clear_expired(&self, now: Instant) {
        self.until.retain(|_, exp| *exp > now);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    #[test]
    fn parse_multi_tokens_matches_live_box_a_no_slot_6() {
        let mut map = HashMap::new();
        for i in 1..=8 {
            map.insert(format!("MULTI_TOKEN{i}"), format!("tok_{i}"));
        }
        let lanes = parse_multi_tokens_env(|k| map.get(k).cloned());

        // Slot 6 must be excluded even if present in env.
        assert_eq!(lanes.len(), 7);
        assert!(lanes.iter().all(|b| b.slot != 6));

        for b in &lanes {
            match b.slot {
                1..=3 => {
                    assert_eq!(b.lane, EgressLane::Direct);
                    assert_eq!(b.lane.fwmark(), 0x0);
                    assert!(b.relay_addr.is_none());
                }
                4..=5 => {
                    assert_eq!(b.lane, EgressLane::Warp);
                    assert_eq!(b.lane.fwmark(), 0x5741);
                    assert!(b.relay_addr.is_none());
                }
                7..=8 => {
                    assert_eq!(b.lane, EgressLane::Relay);
                    assert_eq!(b.relay_addr.as_deref(), Some(DEFAULT_RELAY_ADDR));
                }
                _ => panic!("unexpected slot {}", b.slot),
            }
        }
    }

    #[test]
    fn pool_config_defaults() {
        let cfg = PoolConfig::default();
        assert_eq!(cfg.media_only_sessions_per_dc, 2);
        assert_eq!(cfg.media_only_inflight_per_session, 4);
        assert_eq!(cfg.fallback_regular_dc_cap, 2);
    }

    #[test]
    fn aimd_window_increase_and_halve() {
        let mut w = AimdWindow::new_standard();
        assert_eq!(w.cwnd(), 4);
        for _ in 0..4 {
            w.on_success();
        }
        assert_eq!(w.cwnd(), 5);
        w.on_reset_or_flood();
        assert_eq!(w.cwnd(), 2);

        let mut agg = AimdWindow::new_aggressive();
        assert_eq!(agg.cwnd(), 6);
        for _ in 0..500 {
            agg.on_success();
        }
        assert_eq!(agg.cwnd(), 16);
    }

    #[test]
    fn headroom_tracker_suppresses_above_80_pct() {
        let t0 = Instant::now();
        // 10 Mbps capacity => 10s window holds 12.5 MB at 100%
        let mut tr = HeadroomTracker::new(10_000_000.0);
        tr.record(t0, 10_500_000); // 84% over 10s
        assert!(tr.utilization_10s(t0) > 0.80);
        assert!(tr.should_suppress_hedge(t0));

        let t_later = t0 + Duration::from_secs(11);
        assert_eq!(tr.utilization_10s(t_later), 0.0);
        assert!(!tr.should_suppress_hedge(t_later));
    }

    #[test]
    fn cooldown_tracker_respects_expiry() {
        let t0 = Instant::now();
        let cd = CooldownTracker::new();
        cd.set_cooldown(2, 4, Duration::from_secs(30), t0);
        assert!(cd.is_cooling_down(2, 4, t0 + Duration::from_secs(5)));
        assert!(!cd.is_cooling_down(2, 5, t0 + Duration::from_secs(5)));
        assert!(!cd.is_cooling_down(2, 4, t0 + Duration::from_secs(31)));
        cd.clear_expired(t0 + Duration::from_secs(31));
        assert!(cd.remaining(2, 4, t0 + Duration::from_secs(31)).is_none());
    }
}
