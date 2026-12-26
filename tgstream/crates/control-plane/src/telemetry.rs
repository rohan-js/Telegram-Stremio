//! Static `AtomicU64` Prometheus `/metrics` exporter and fixed 256 KiB circular
//! flight recorder with token/secret redaction.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

/// Fixed capacity of the circular flight recorder (256 KiB).
pub const FLIGHT_RECORDER_CAPACITY_BYTES: usize = 256 * 1024;

/// Static process-wide Prometheus counters.
pub struct Metrics {
    pub requests_total: AtomicU64,
    pub dl_requests_total: AtomicU64,
    pub dl_rs_requests_total: AtomicU64,
    pub range_requests_total: AtomicU64,
    pub x_accel_hits_total: AtomicU64,
    pub auth_failures_total: AtomicU64,
    pub active_streams: AtomicU64,
    pub nuvio_requests_total: AtomicU64,
    pub flight_records_total: AtomicU64,
}

impl Metrics {
    pub const fn new() -> Self {
        Self {
            requests_total: AtomicU64::new(0),
            dl_requests_total: AtomicU64::new(0),
            dl_rs_requests_total: AtomicU64::new(0),
            range_requests_total: AtomicU64::new(0),
            x_accel_hits_total: AtomicU64::new(0),
            auth_failures_total: AtomicU64::new(0),
            active_streams: AtomicU64::new(0),
            nuvio_requests_total: AtomicU64::new(0),
            flight_records_total: AtomicU64::new(0),
        }
    }

    /// Format counters in Prometheus text exposition format (0.0.4).
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        let write_counter = |out: &mut String, name: &str, help: &str, val: u64| {
            out.push_str("# HELP ");
            out.push_str(name);
            out.push(' ');
            out.push_str(help);
            out.push('\n');
            out.push_str("# TYPE ");
            out.push_str(name);
            out.push_str(" counter\n");
            out.push_str(name);
            out.push(' ');
            out.push_str(&val.to_string());
            out.push('\n');
        };

        write_counter(
            &mut out,
            "tgstream_requests_total",
            "Total HTTP requests handled by control-plane.",
            self.requests_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "tgstream_dl_requests_total",
            "Total /dl requests.",
            self.dl_requests_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "tgstream_dl_rs_requests_total",
            "Total /dl-rs requests.",
            self.dl_rs_requests_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "tgstream_range_requests_total",
            "Total HTTP Range requests validated.",
            self.range_requests_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "tgstream_x_accel_hits_total",
            "Total X-Accel-Redirect /_cache_rs/ responses issued.",
            self.x_accel_hits_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "tgstream_auth_failures_total",
            "Total token or HMAC signature failures.",
            self.auth_failures_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "tgstream_nuvio_requests_total",
            "Total Nuvio collection requests.",
            self.nuvio_requests_total.load(Ordering::Relaxed),
        );
        write_counter(
            &mut out,
            "tgstream_flight_records_total",
            "Total entries appended to the circular flight recorder.",
            self.flight_records_total.load(Ordering::Relaxed),
        );

        out.push_str("# HELP tgstream_active_streams Current active streams.\n");
        out.push_str("# TYPE tgstream_active_streams gauge\n");
        out.push_str("tgstream_active_streams ");
        out.push_str(&self.active_streams.load(Ordering::Relaxed).to_string());
        out.push('\n');
        out
    }
}

pub static METRICS: Metrics = Metrics::new();

/// Redact tokens, signatures, MongoDB URIs, Bearer headers, and Telegram bot tokens
/// from log lines before storing them in the flight recorder.
pub fn redact_secrets(input: &str) -> String {
    let mut s = redact_kv_secrets(input);
    s = redact_mongo_uris(&s);
    s = redact_bearer_tokens(&s);
    s = redact_bot_tokens(&s);
    s
}

fn redact_kv_secrets(input: &str) -> String {
    const KEYS: &[&str] = &[
        "token=",
        "sig=",
        "secret=",
        "password=",
        "api_key=",
        "apikey=",
        "bot_token=",
    ];
    let lower = input.to_ascii_lowercase();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    while i < input.len() {
        let mut matched_key = None;
        for key in KEYS {
            if lower[i..].starts_with(key) {
                matched_key = Some(*key);
                break;
            }
        }
        if let Some(key) = matched_key {
            let end_key = i + key.len();
            out.push_str(&input[i..end_key]);
            out.push_str("[REDACTED]");
            i = end_key;
            while i < input.len() {
                let b = input.as_bytes()[i];
                if matches!(b, b'&' | b' ' | b'\t' | b'\n' | b'\r' | b'"' | b'\'' | b';' | b',') {
                    break;
                }
                i += 1;
            }
        } else {
            let ch = input[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

fn redact_mongo_uris(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.find("mongodb") {
        let slice = &rest[pos..];
        let scheme_len = if slice.starts_with("mongodb+srv://") {
            "mongodb+srv://".len()
        } else if slice.starts_with("mongodb://") {
            "mongodb://".len()
        } else {
            out.push_str(&rest[..pos + 7]);
            rest = &rest[pos + 7..];
            continue;
        };
        out.push_str(&rest[..pos]);
        out.push_str("[REDACTED_MONGO_URI]");
        let after = &slice[scheme_len..];
        let end = after
            .find(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ';'))
            .unwrap_or(after.len());
        rest = &after[end..];
    }
    out.push_str(rest);
    out
}

fn redact_bearer_tokens(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let lower = input.to_ascii_lowercase();
    let mut i = 0usize;
    while i < input.len() {
        if lower[i..].starts_with("bearer ") {
            out.push_str(&input[i..i + 7]);
            out.push_str("[REDACTED]");
            i += 7;
            while i < input.len() {
                let b = input.as_bytes()[i];
                if matches!(b, b' ' | b'\t' | b'\n' | b'\r' | b'"' | b'\'' | b';' | b',') {
                    break;
                }
                i += 1;
            }
        } else {
            let ch = input[i..].chars().next().unwrap();
            out.push(ch);
            i += ch.len_utf8();
        }
    }
    out
}

/// Redact Telegram bot token patterns (`<6+ digits>:<20+ [A-Za-z0-9_-]>`).
fn redact_bot_tokens(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i].is_ascii_digit() {
            let mut j = i;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j - i >= 6 && j < bytes.len() && bytes[j] == b':' {
                let mut k = j + 1;
                while k < bytes.len()
                    && (bytes[k].is_ascii_alphanumeric() || bytes[k] == b'_' || bytes[k] == b'-')
                {
                    k += 1;
                }
                if k - (j + 1) >= 20 {
                    out.push_str("[REDACTED_BOT_TOKEN]");
                    i = k;
                    continue;
                }
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

/// Fixed-capacity circular flight recorder storing redacted UTF-8 lines.
pub struct FlightRecorder {
    capacity: usize,
    inner: Mutex<VecDeque<u8>>,
}

impl FlightRecorder {
    pub const fn new(capacity: usize) -> Self {
        Self {
            capacity,
            inner: Mutex::new(VecDeque::new()),
        }
    }

    /// Append a line after applying secret redaction. Evicts oldest bytes when full.
    pub fn record(&self, line: &str) {
        let redacted = redact_secrets(line);
        let mut guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let cap = self.capacity;
        if cap == 0 {
            return;
        }
        let bytes = redacted.as_bytes();
        let to_push_len = bytes.len().saturating_add(1);
        if to_push_len >= cap {
            guard.clear();
            let start = bytes.len().saturating_sub(cap.saturating_sub(1));
            for &b in &bytes[start..] {
                guard.push_back(b);
            }
            guard.push_back(b'\n');
        } else {
            while guard.len() + to_push_len > cap {
                guard.pop_front();
            }
            for &b in bytes {
                guard.push_back(b);
            }
            guard.push_back(b'\n');
        }
        METRICS.flight_records_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Snapshot the current ring buffer contents as UTF-8.
    pub fn snapshot(&self) -> String {
        let guard = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let bytes: Vec<u8> = guard.iter().copied().collect();
        String::from_utf8_lossy(&bytes).into_owned()
    }

    pub fn len(&self) -> usize {
        self.inner.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }
}

impl Default for FlightRecorder {
    fn default() -> Self {
        Self::new(FLIGHT_RECORDER_CAPACITY_BYTES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_tokens_uris_and_bot_tokens() {
        let rec = FlightRecorder::new(FLIGHT_RECORDER_CAPACITY_BYTES);
        rec.record("GET /dl?token=abc123&sig=deadbeef mongodb+srv://user:pass@cluster.local/db");
        rec.record("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.payload.sig");
        rec.record("bot 123456789:ABCDEFGHIJKLMNOPQRSTUVWXYZ_123456789");
        let snap = rec.snapshot();

        assert!(!snap.contains("abc123"));
        assert!(!snap.contains("deadbeef"));
        assert!(!snap.contains("user:pass@cluster"));
        assert!(!snap.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert!(!snap.contains("ABCDEFGHIJKLMNOPQRSTUVWXYZ"));
        assert!(snap.contains("[REDACTED]"));
        assert!(snap.contains("[REDACTED_MONGO_URI]"));
        assert!(snap.contains("[REDACTED_BOT_TOKEN]"));
    }

    #[test]
    fn enforces_circular_capacity() {
        let rec = FlightRecorder::new(64);
        for i in 0..10 {
            rec.record(&format!("entry-{i}-0123456789"));
        }
        assert!(rec.len() <= 64);
        let snap = rec.snapshot();
        assert!(snap.contains("entry-9"));
        assert!(!snap.contains("entry-0"));
    }

    #[test]
    fn renders_prometheus_metrics_text() {
        METRICS.requests_total.fetch_add(1, Ordering::Relaxed);
        let text = METRICS.render_prometheus();
        assert!(text.contains("# TYPE tgstream_requests_total counter"));
        assert!(text.contains("# TYPE tgstream_active_streams gauge"));
    }
}
