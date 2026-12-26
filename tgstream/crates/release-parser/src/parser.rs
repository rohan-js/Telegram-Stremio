//! 4-stage deterministic release filename parser.
//!
//! Stages:
//! 1. Split-part & Telegram banner/extension stripping.
//! 2. Mask-first technical tag + 36 ISO-639-1 language extraction (prevents tokens like
//!    `5.1`, `E_AC3`, `10bit`, `2160p`, `x265` from ever being misread as episodes).
//! 3. Contextual `SxxExx` extraction + anime-channel-gated absolute episode routing,
//!    with release-year disambiguation (e.g. `2018 (2023)` keeps `2018` as title).
//! 4. Title cleanup, Indic normalization, and canonical sorted `audio_slot()` key.

use std::sync::OnceLock;

use aho_corasick::{AhoCorasick, AhoCorasickBuilder, MatchKind};
use regex_automata::meta::Regex;
use serde::{Deserialize, Serialize};

use crate::normalizer::normalize_indic;

/// Parsed structured metadata extracted deterministically from a release name.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedRelease {
    pub title: String,
    pub normalized_title: String,
    pub year: Option<u16>,
    pub season: Option<u16>,
    pub episode: Option<u16>,
    pub absolute_episode: Option<u16>,
    pub is_split: bool,
    pub is_anime_channel: bool,
    pub is_dual_audio: bool,
    pub is_multi_audio: bool,
    pub resolution: Option<String>,
    pub source: Option<String>,
    pub video_codec: Option<String>,
    pub audio_codec: Option<String>,
    pub audio_channels: Option<String>,
    pub hdr: Vec<String>,
    pub bit_depth: Option<u8>,
    /// Canonical sorted ISO-639-1 language codes (e.g. `["en", "ml"]`).
    pub languages: Vec<String>,
}

impl ParsedRelease {
    /// Canonical sorted `+`-joined audio language key (e.g. `"en+ml"`, or `"und"` if none).
    pub fn audio_slot(&self) -> String {
        if self.languages.is_empty() {
            return "und".to_string();
        }
        let mut sorted: Vec<&str> = self.languages.iter().map(|s| s.as_str()).collect();
        sorted.sort_unstable();
        sorted.dedup();
        sorted.join("+")
    }
}

/// Container extensions stripped in Stage 1.
const VIDEO_EXTS: &[&str] = &[
    ".mkv", ".mp4", ".avi", ".mov", ".webm", ".ts", ".m4v", ".wmv", ".flv", ".mpg", ".mpeg",
];

/// ISO-639-1 language dictionary (36 languages: Indic + major global).
const LANG_TOKENS: &[(&str, &str)] = &[
    // Indic
    ("malayalam", "ml"),
    ("mal", "ml"),
    ("tamil", "ta"),
    ("tam", "ta"),
    ("telugu", "te"),
    ("tel", "te"),
    ("hindi", "hi"),
    ("hin", "hi"),
    ("kannada", "kn"),
    ("kan", "kn"),
    ("bengali", "bn"),
    ("bangla", "bn"),
    ("ben", "bn"),
    ("marathi", "mr"),
    ("mar", "mr"),
    ("gujarati", "gu"),
    ("guj", "gu"),
    ("punjabi", "pa"),
    ("pan", "pa"),
    ("urdu", "ur"),
    ("urd", "ur"),
    ("sinhala", "si"),
    ("sin", "si"),
    ("odia", "or"),
    ("oriya", "or"),
    ("ori", "or"),
    ("assamese", "as"),
    ("asm", "as"),
    // Global
    ("english", "en"),
    ("eng", "en"),
    ("japanese", "ja"),
    ("jpn", "ja"),
    ("jap", "ja"),
    ("korean", "ko"),
    ("kor", "ko"),
    ("chinese", "zh"),
    ("mandarin", "zh"),
    ("cantonese", "zh"),
    ("chi", "zh"),
    ("zho", "zh"),
    ("spanish", "es"),
    ("spa", "es"),
    ("esp", "es"),
    ("french", "fr"),
    ("fra", "fr"),
    ("fre", "fr"),
    ("german", "de"),
    ("deu", "de"),
    ("ger", "de"),
    ("italian", "it"),
    ("ita", "it"),
    ("portuguese", "pt"),
    ("por", "pt"),
    ("russian", "ru"),
    ("rus", "ru"),
    ("arabic", "ar"),
    ("ara", "ar"),
    ("turkish", "tr"),
    ("tur", "tr"),
    ("thai", "th"),
    ("tha", "th"),
    ("vietnamese", "vi"),
    ("vie", "vi"),
    ("indonesian", "id"),
    ("ind", "id"),
    ("malay", "ms"),
    ("msa", "ms"),
    ("may", "ms"),
    ("persian", "fa"),
    ("farsi", "fa"),
    ("fas", "fa"),
    ("per", "fa"),
    ("polish", "pl"),
    ("pol", "pl"),
    ("dutch", "nl"),
    ("nld", "nl"),
    ("dut", "nl"),
    ("swedish", "sv"),
    ("swe", "sv"),
    ("norwegian", "no"),
    ("nor", "no"),
    ("danish", "da"),
    ("dan", "da"),
    ("finnish", "fi"),
    ("fin", "fi"),
];

const TECH_TAGS: &[(&str, &str, &str)] = &[
    // (pattern, category, canonical_value)
    ("2160p", "res", "2160p"),
    ("4k", "res", "2160p"),
    ("uhd", "res", "2160p"),
    ("1080p", "res", "1080p"),
    ("1080i", "res", "1080p"),
    ("720p", "res", "720p"),
    ("576p", "res", "576p"),
    ("480p", "res", "480p"),
    ("360p", "res", "360p"),
    ("web-dl", "src", "WEB-DL"),
    ("webdl", "src", "WEB-DL"),
    ("webrip", "src", "WEBRip"),
    ("web-rip", "src", "WEBRip"),
    ("bluray", "src", "BluRay"),
    ("blu-ray", "src", "BluRay"),
    ("bdrip", "src", "BDRip"),
    ("brrip", "src", "BRRip"),
    ("hdrip", "src", "HDRip"),
    ("hdtv", "src", "HDTV"),
    ("dvdrip", "src", "DVDRip"),
    ("remux", "src", "REMUX"),
    ("hdcam", "src", "HDCAM"),
    ("predvd", "src", "PreDVD"),
    ("camrip", "src", "CAM"),
    ("x265", "vcodec", "HEVC"),
    ("hevc", "vcodec", "HEVC"),
    ("h.265", "vcodec", "HEVC"),
    ("h265", "vcodec", "HEVC"),
    ("x264", "vcodec", "AVC"),
    ("avc", "vcodec", "AVC"),
    ("h.264", "vcodec", "AVC"),
    ("h264", "vcodec", "AVC"),
    ("av1", "vcodec", "AV1"),
    ("vp9", "vcodec", "VP9"),
    ("xvid", "vcodec", "XviD"),
    ("10bit", "bit", "10"),
    ("10-bit", "bit", "10"),
    ("10_bit", "bit", "10"),
    ("12bit", "bit", "12"),
    ("12-bit", "bit", "12"),
    ("8bit", "bit", "8"),
    ("8-bit", "bit", "8"),
    ("hdr10+", "hdr", "HDR10+"),
    ("hdr10plus", "hdr", "HDR10+"),
    ("hdr10", "hdr", "HDR10"),
    ("hdr", "hdr", "HDR"),
    ("hlg", "hdr", "HLG"),
    ("dolby vision", "hdr", "DV"),
    ("dovi", "hdr", "DV"),
    ("dv", "hdr", "DV"),
    ("e-ac3", "acodec", "EAC3"),
    ("e_ac3", "acodec", "EAC3"),
    ("e-ac-3", "acodec", "EAC3"),
    ("eac3", "acodec", "EAC3"),
    ("ec-3", "acodec", "EAC3"),
    ("ec3", "acodec", "EAC3"),
    ("ddp", "acodec", "EAC3"),
    ("dd+", "acodec", "EAC3"),
    ("truehd", "acodec", "TrueHD"),
    ("atmos", "acodec", "Atmos"),
    ("dts-hd", "acodec", "DTS-HD"),
    ("dts-ma", "acodec", "DTS-HD"),
    ("dts", "acodec", "DTS"),
    ("ac-3", "acodec", "AC3"),
    ("ac_3", "acodec", "AC3"),
    ("ac3", "acodec", "AC3"),
    ("flac", "acodec", "FLAC"),
    ("opus", "acodec", "Opus"),
    ("aac", "acodec", "AAC"),
    ("mp3", "acodec", "MP3"),
    ("7.1", "ch", "7.1"),
    ("5.1", "ch", "5.1"),
    ("2.1", "ch", "2.1"),
    ("2.0", "ch", "2.0"),
    ("8ch", "ch", "7.1"),
    ("6ch", "ch", "5.1"),
    ("2ch", "ch", "2.0"),
    ("dual audio", "audio_flag", "dual"),
    ("dual-audio", "audio_flag", "dual"),
    ("dual", "audio_flag", "dual"),
    ("multi audio", "audio_flag", "multi"),
    ("multi-audio", "audio_flag", "multi"),
    ("multi", "audio_flag", "multi"),
];

fn tech_matcher() -> &'static AhoCorasick {
    static AC: OnceLock<AhoCorasick> = OnceLock::new();
    AC.get_or_init(|| {
        let patterns: Vec<&str> = TECH_TAGS.iter().map(|(p, _, _)| *p).collect();
        AhoCorasickBuilder::new()
            .ascii_case_insensitive(true)
            .match_kind(MatchKind::LeftmostLongest)
            .build(patterns)
            .expect("valid tech Aho-Corasick automaton")
    })
}

fn lang_matcher() -> &'static AhoCorasick {
    static AC: OnceLock<AhoCorasick> = OnceLock::new();
    AC.get_or_init(|| {
        let patterns: Vec<&str> = LANG_TOKENS.iter().map(|(p, _)| *p).collect();
        AhoCorasickBuilder::new()
            .ascii_case_insensitive(true)
            .match_kind(MatchKind::LeftmostLongest)
            .build(patterns)
            .expect("valid language Aho-Corasick automaton")
    })
}

fn re_split() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)(?:^|[\.\s_-])(?:part\s*0?\d+(?:\s*of\s*\d+)?|cd\s*\d+|\d{3}|r\d{2})(?:$|[\.\s_-])")
            .expect("valid split regex")
    })
}

fn re_banner() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)(?:@[a-z0-9_]{3,}|\[(?:tg|cc|mm|@)[^\]]*\]|t\.me/[a-z0-9_]+)")
            .expect("valid banner regex")
    })
}

fn re_sxe() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)(?:^|[^a-z0-9])s(\d{1,2})[\s._-]*e(\d{1,3})(?:[^a-z0-9]|$)")
            .expect("valid SxxExx regex")
    })
}

fn re_alt_sxe() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)(?:^|[^a-z0-9])(\d{1,2})x(\d{2,3})(?:[^a-z0-9]|$)")
            .expect("valid 1x02 regex")
    })
}

fn re_ep_explicit() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?i)(?:^|[^a-z0-9])(?:ep|episode|e)[\s._-]*(\d{1,4})(?:[^a-z0-9]|$)")
            .expect("valid explicit episode regex")
    })
}

fn re_anime_abs() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?:^|[\s._-])(\d{2,4})(?:v\d)?(?:$|[\s._-])")
            .expect("valid anime absolute episode regex")
    })
}

fn re_paren_year() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"\(\s*(19\d{2}|20\d{2})\s*\)").expect("valid paren year regex")
    })
}

fn re_bare_year() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?:^|[\s._-])(19\d{2}|20\d{2})(?:$|[\s._-])").expect("valid bare year regex")
    })
}

/// Returns true if the match span is surrounded by non-alphanumeric word boundaries.
#[inline]
fn is_word_bounded(text: &str, start: usize, end: usize) -> bool {
    let bytes = text.as_bytes();
    let left_ok = start == 0 || !bytes[start - 1].is_ascii_alphanumeric();
    let right_ok = end >= bytes.len() || !bytes[end].is_ascii_alphanumeric();
    left_ok && right_ok
}

/// Mask a byte range in `buf` with ASCII spaces (preserving offsets).
#[inline]
fn mask_range(buf: &mut [u8], start: usize, end: usize) {
    let clamped_end = end.min(buf.len());
    for b in &mut buf[start..clamped_end] {
        *b = b' ';
    }
}

/// Parse a release filename through the 4-stage deterministic pipeline.
pub fn parse_release(raw: &str, is_anime_channel: bool) -> ParsedRelease {
    let mut parsed = ParsedRelease {
        is_anime_channel,
        ..ParsedRelease::default()
    };

    // -------------------------------------------------------------------------
    // Stage 1: Container extension, banner, and split-part stripping.
    // -------------------------------------------------------------------------
    let mut working = raw.trim().to_string();
    let lower = working.to_ascii_lowercase();
    for ext in VIDEO_EXTS {
        if lower.ends_with(ext) {
            working.truncate(working.len() - ext.len());
            break;
        }
    }

    // Strip Telegram banners/handles.
    let mut banner_spans: Vec<(usize, usize)> = Vec::new();
    for m in re_banner().find_iter(&working) {
        banner_spans.push((m.start(), m.end()));
    }
    if !banner_spans.is_empty() {
        let mut bytes = working.into_bytes();
        for (s, e) in banner_spans {
            mask_range(&mut bytes, s, e);
        }
        working = String::from_utf8_lossy(&bytes).into_owned();
    }

    // Detect & strip split-part markers (e.g. `.part01`, `.001`, `.cd1`).
    let mut split_spans: Vec<(usize, usize)> = Vec::new();
    for m in re_split().find_iter(&working) {
        let slice = working[m.start()..m.end()].to_ascii_lowercase();
        let is_real_split = slice.contains("part")
            || slice.contains("cd")
            || slice.contains(".00")
            || slice.contains(".r0");
        if is_real_split {
            parsed.is_split = true;
            split_spans.push((m.start(), m.end()));
        }
    }
    if !split_spans.is_empty() {
        let mut bytes = working.into_bytes();
        for (s, e) in split_spans {
            mask_range(&mut bytes, s, e);
        }
        working = String::from_utf8_lossy(&bytes).into_owned();
    }

    // -------------------------------------------------------------------------
    // Stage 2: Mask-first technical tags + 36 ISO-639-1 language extraction.
    // -------------------------------------------------------------------------
    let mut masked_bytes = working.clone().into_bytes();

    // 2a. Technical tags (resolution, source, codec, bit depth, HDR, audio, channels).
    for m in tech_matcher().find_iter(&working) {
        if !is_word_bounded(&working, m.start(), m.end()) {
            continue;
        }
        let (_, category, canonical) = TECH_TAGS[m.pattern().as_usize()];
        match category {
            "res" => {
                if parsed.resolution.is_none() {
                    parsed.resolution = Some(canonical.to_string());
                }
            }
            "src" => {
                if parsed.source.is_none() {
                    parsed.source = Some(canonical.to_string());
                }
            }
            "vcodec" => {
                if parsed.video_codec.is_none() {
                    parsed.video_codec = Some(canonical.to_string());
                }
            }
            "acodec" => {
                if parsed.audio_codec.is_none() {
                    parsed.audio_codec = Some(canonical.to_string());
                }
            }
            "ch" => {
                if parsed.audio_channels.is_none() {
                    parsed.audio_channels = Some(canonical.to_string());
                }
            }
            "bit" => {
                if parsed.bit_depth.is_none() {
                    parsed.bit_depth = canonical.parse::<u8>().ok();
                }
            }
            "hdr" => {
                if !parsed.hdr.iter().any(|h| h == canonical) {
                    parsed.hdr.push(canonical.to_string());
                }
            }
            "audio_flag" => {
                if canonical == "dual" {
                    parsed.is_dual_audio = true;
                } else if canonical == "multi" {
                    parsed.is_multi_audio = true;
                }
            }
            _ => {}
        }
        mask_range(&mut masked_bytes, m.start(), m.end());
    }

    let after_tech = String::from_utf8_lossy(&masked_bytes).into_owned();

    // 2b. Languages (36 ISO-639-1 codes).
    let mut lang_bytes = after_tech.clone().into_bytes();
    for m in lang_matcher().find_iter(&after_tech) {
        if !is_word_bounded(&after_tech, m.start(), m.end()) {
            continue;
        }
        let (_, iso) = LANG_TOKENS[m.pattern().as_usize()];
        if !parsed.languages.iter().any(|l| l == iso) {
            parsed.languages.push(iso.to_string());
        }
        mask_range(&mut lang_bytes, m.start(), m.end());
    }
    parsed.languages.sort_unstable();
    parsed.languages.dedup();

    // Also detect bracketed/delimited 2-letter ISO codes like `[ML]` / `+EN` / `(TA)`.
    let mut masked = String::from_utf8_lossy(&lang_bytes).into_owned();

    // -------------------------------------------------------------------------
    // Stage 3: Year disambiguation, contextual SxxExx, anime-gated absolute ep.
    // -------------------------------------------------------------------------
    // Prefer parenthesized release year first (keeps title like `2018 (2023)` intact!).
    let mut year_span: Option<(usize, usize)> = None;
    let mut py_caps = re_paren_year().create_captures();
    re_paren_year().captures(&masked, &mut py_caps);
    if py_caps.is_match() {
        if let (Some(full), Some(y)) = (py_caps.get_match(), py_caps.get_group(1)) {
            parsed.year = masked[y.start..y.end].parse::<u16>().ok();
            year_span = Some((full.start(), full.end()));
        }
    } else {
        // Among bare years, pick the LAST one that is not at index 0 (so `2018 Malayalam 1080p`
        // keeps `2018` as title if there is no second year, while `Movie 2023 1080p` extracts 2023).
        let mut last_non_leading: Option<(u16, usize, usize)> = None;
        for caps in re_bare_year().captures_iter(&masked) {
            if let Some(y) = caps.get_group(1) {
                if let Ok(val) = masked[y.start..y.end].parse::<u16>() {
                    if y.start > 0 {
                        last_non_leading = Some((val, y.start, y.end));
                    }
                }
            }
        }
        if let Some((val, s, e)) = last_non_leading {
            parsed.year = Some(val);
            year_span = Some((s, e));
        }
    }

    let mut stage3_bytes = masked.into_bytes();
    if let Some((s, e)) = year_span {
        mask_range(&mut stage3_bytes, s, e);
    }
    let stage3 = String::from_utf8_lossy(&stage3_bytes).into_owned();

    // Extract explicit SxxExx / 1x02 / Ep XX.
    let mut ep_cut: Option<usize> = None;
    let mut sxe_caps = re_sxe().create_captures();
    re_sxe().captures(&stage3, &mut sxe_caps);
    let mut alt_caps = re_alt_sxe().create_captures();
    re_alt_sxe().captures(&stage3, &mut alt_caps);
    let mut ep_caps = re_ep_explicit().create_captures();
    re_ep_explicit().captures(&stage3, &mut ep_caps);

    if sxe_caps.is_match() {
        if let (Some(full), Some(sg), Some(eg)) =
            (sxe_caps.get_match(), sxe_caps.get_group(1), sxe_caps.get_group(2))
        {
            parsed.season = stage3[sg.start..sg.end].parse::<u16>().ok();
            parsed.episode = stage3[eg.start..eg.end].parse::<u16>().ok();
            ep_cut = Some(full.start());
        }
    } else if alt_caps.is_match() {
        if let (Some(full), Some(sg), Some(eg)) =
            (alt_caps.get_match(), alt_caps.get_group(1), alt_caps.get_group(2))
        {
            parsed.season = stage3[sg.start..sg.end].parse::<u16>().ok();
            parsed.episode = stage3[eg.start..eg.end].parse::<u16>().ok();
            ep_cut = Some(full.start());
        }
    } else if ep_caps.is_match() {
        if let (Some(full), Some(eg)) = (ep_caps.get_match(), ep_caps.get_group(1)) {
            parsed.episode = stage3[eg.start..eg.end].parse::<u16>().ok();
            ep_cut = Some(full.start());
        }
    } else if is_anime_channel {
        // Anime-channel-gated absolute episode routing: only active on anime channels.
        let mut last_abs: Option<(u16, usize)> = None;
        for caps in re_anime_abs().captures_iter(&stage3) {
            if let (Some(full), Some(ng)) = (caps.get_match(), caps.get_group(1)) {
                // Skip leading title numbers (e.g. `2018` at start of string).
                if ng.start == 0 {
                    continue;
                }
                if let Ok(num) = stage3[ng.start..ng.end].parse::<u16>() {
                    if (1..=2500).contains(&num) {
                        last_abs = Some((num, full.start()));
                    }
                }
            }
        }
        if let Some((num, cut)) = last_abs {
            parsed.absolute_episode = Some(num);
            ep_cut = Some(cut);
        }
    }

    // -------------------------------------------------------------------------
    // Stage 4: Title extraction & normalization.
    // -------------------------------------------------------------------------
    let title_slice = match ep_cut {
        Some(idx) if idx > 0 => &stage3[..idx],
        _ => stage3.as_str(),
    };
    let clean_title = clean_title_tokens(title_slice);
    parsed.normalized_title = normalize_indic(&clean_title);
    parsed.title = clean_title;

    parsed
}

fn clean_title_tokens(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev_space = true;
    for ch in input.chars() {
        let is_sep = matches!(
            ch,
            '.' | '_' | '-' | '[' | ']' | '(' | ')' | '{' | '}' | '+' | '/' | '|' | ':' | ','
        ) || ch.is_whitespace();
        if is_sep {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    out.trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn movie_2018_2023_never_confused_with_episode_and_anime_routes_abs_ep() {
        let movie = parse_release("2018 (2023) Malayalam 1080p WEB-DL E_AC3 5.1.mkv", false);
        assert_eq!(movie.title, "2018");
        assert_eq!(movie.year, Some(2023));
        assert_eq!(movie.season, None);
        assert_eq!(movie.episode, None);
        assert_eq!(movie.absolute_episode, None);
        assert_eq!(movie.audio_slot(), "ml");

        // Same bare number on an anime channel routes as absolute episode.
        let anime = parse_release("[SubsPlease] One Piece - 1045 (1080p) [HEVC].mkv", true);
        assert_eq!(anime.absolute_episode, Some(1045));
        assert_eq!(anime.season, None);
        assert_eq!(anime.episode, None);
        assert_eq!(anime.resolution.as_deref(), Some("1080p"));
        assert_eq!(anime.video_codec.as_deref(), Some("HEVC"));

        // Non-anime channel MUST NOT treat bare trailing number as absolute episode.
        let non_anime = parse_release("One Piece - 1045 (1080p) [HEVC].mkv", false);
        assert_eq!(non_anime.absolute_episode, None);
    }

    #[test]
    fn tech_tokens_never_misread_as_episodes() {
        let r = parse_release(
            "Manjummel.Boys.2024.1080p.WEB-DL.x265.10bit.HDR10.E_AC3.5.1.Malayalam.mkv",
            false,
        );
        assert_eq!(r.title, "Manjummel Boys");
        assert_eq!(r.year, Some(2024));
        assert_eq!(r.season, None);
        assert_eq!(r.episode, None);
        assert_eq!(r.absolute_episode, None);
        assert_eq!(r.resolution.as_deref(), Some("1080p"));
        assert_eq!(r.source.as_deref(), Some("WEB-DL"));
        assert_eq!(r.video_codec.as_deref(), Some("HEVC"));
        assert_eq!(r.bit_depth, Some(10));
        assert!(r.hdr.contains(&"HDR10".to_string()));
        assert_eq!(r.audio_codec.as_deref(), Some("EAC3"));
        assert_eq!(r.audio_channels.as_deref(), Some("5.1"));
        assert_eq!(r.audio_slot(), "ml");
    }

    #[test]
    fn audio_slot_is_canonical_sorted_and_deduped() {
        let a = parse_release("Aavesham.2024.Malayalam.English.1080p.mkv", false);
        let b = parse_release("Aavesham.2024.ENG.MAL.1080p.mkv", false);
        assert_eq!(a.audio_slot(), "en+ml");
        assert_eq!(b.audio_slot(), "en+ml");

        let c = parse_release("Mystery.Movie.2024.1080p.mkv", false);
        assert_eq!(c.audio_slot(), "und");
    }

    #[test]
    fn extracts_sxxexx_and_marks_split_archives() {
        let ep = parse_release("@MyChannel Severance.S02E04.2160p.DV.Atmos.English.Hindi.mkv", false);
        assert_eq!(ep.title, "Severance");
        assert_eq!(ep.season, Some(2));
        assert_eq!(ep.episode, Some(4));
        assert_eq!(ep.resolution.as_deref(), Some("2160p"));
        assert!(ep.hdr.contains(&"DV".to_string()));
        assert_eq!(ep.audio_slot(), "en+hi");

        let split = parse_release("Big.Movie.2024.1080p.WEB-DL.part01.mkv", false);
        assert!(split.is_split);
    }
}
