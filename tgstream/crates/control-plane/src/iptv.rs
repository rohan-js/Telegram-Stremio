//! Sept 18, 2026 `iptv-org` schema normalizer.
//!
//! Handles the transition from legacy `label: Option<String>` to `labels: Vec<String>`
//! and provides a streaming batch helper for large playlists/feeds.

use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct RawIptvChannel {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub labels: Vec<String>,
    /// Legacy singular field retained for backward compatibility.
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub logo: Option<String>,
    #[serde(default)]
    pub country: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct NormalizedIptvChannel {
    pub id: String,
    pub name: String,
    pub labels: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logo: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
}

impl From<RawIptvChannel> for NormalizedIptvChannel {
    fn from(raw: RawIptvChannel) -> Self {
        let mut seen = HashSet::new();
        let mut labels = Vec::with_capacity(raw.labels.len() + usize::from(raw.label.is_some()));

        for candidate in raw.labels.into_iter().chain(raw.label) {
            let trimmed = candidate.trim();
            if trimmed.is_empty() {
                continue;
            }
            let key = trimmed.to_ascii_lowercase();
            if seen.insert(key) {
                labels.push(trimmed.to_string());
            }
        }

        Self {
            id: raw.id.trim().to_string(),
            name: raw.name.trim().to_string(),
            labels,
            url: raw.url.map(|u| u.trim().to_string()).filter(|u| !u.is_empty()),
            logo: raw.logo.map(|l| l.trim().to_string()).filter(|l| !l.is_empty()),
            country: raw
                .country
                .map(|c| c.trim().to_string())
                .filter(|c| !c.is_empty()),
        }
    }
}

/// Normalize a single raw `iptv-org` channel record.
pub fn normalize_channel(raw: RawIptvChannel) -> NormalizedIptvChannel {
    NormalizedIptvChannel::from(raw)
}

/// Stream-normalize an iterator of raw channels into fixed-size batches,
/// invoking `on_batch` for each completed chunk.
pub fn normalize_batch<I, F>(iter: I, batch_size: usize, mut on_batch: F) -> usize
where
    I: IntoIterator<Item = RawIptvChannel>,
    F: FnMut(Vec<NormalizedIptvChannel>),
{
    let size = batch_size.max(1);
    let mut batch = Vec::with_capacity(size);
    let mut total = 0usize;

    for item in iter {
        batch.push(normalize_channel(item));
        total += 1;
        if batch.len() >= size {
            on_batch(std::mem::replace(&mut batch, Vec::with_capacity(size)));
        }
    }
    if !batch.is_empty() {
        on_batch(batch);
    }
    total
}

/// Lazy iterator adapter normalizing raw channels one item at a time.
pub fn normalize_iter<I>(iter: I) -> impl Iterator<Item = NormalizedIptvChannel>
where
    I: IntoIterator<Item = RawIptvChannel>,
{
    iter.into_iter().map(normalize_channel)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_labels_vec_and_legacy_label_deduplicated() {
        let raw: RawIptvChannel = serde_json::from_str(
            r#"{
                "id": "ch1",
                "name": "Example News",
                "labels": ["HD", "  Live ", ""],
                "label": "hd"
            }"#,
        )
        .unwrap();
        let norm = normalize_channel(raw);
        assert_eq!(norm.labels, vec!["HD", "Live"]);
    }

    #[test]
    fn supports_legacy_only_label() {
        let raw: RawIptvChannel =
            serde_json::from_str(r#"{"id":"ch2","name":"Legacy","label":"Sports"}"#).unwrap();
        let norm = normalize_channel(raw);
        assert_eq!(norm.labels, vec!["Sports"]);
    }

    #[test]
    fn streaming_batch_helper_chunks_correctly() {
        let items: Vec<RawIptvChannel> = (0..5)
            .map(|i| RawIptvChannel {
                id: format!("c{i}"),
                name: format!("Channel {i}"),
                labels: vec!["SD".into()],
                ..Default::default()
            })
            .collect();
        let mut sizes = Vec::new();
        let total = normalize_batch(items, 2, |batch| sizes.push(batch.len()));
        assert_eq!(total, 5);
        assert_eq!(sizes, vec![2, 2, 1]);
    }
}
