//! Zero-regex SRT / ASS / SSA -> RFC 8216 WEBVTT normalizer.
//!
//! - Decodes input bytes via `encoding_rs` (UTF-8 / UTF-16 BOM / Windows-1252 fallback)
//! - Normalizes CRLF / CR -> LF
//! - Strips `{...}` ASS override tags
//! - Converts `,` -> `.` in SRT timestamps and `H:MM:SS.cc` -> `0H:MM:SS.cc0` in ASS/SSA cues

use encoding_rs::{UTF_16BE, UTF_16LE, UTF_8, WINDOWS_1252};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubtitleFormat {
    WebVtt,
    Srt,
    Ass,
}

/// Decode raw subtitle bytes into UTF-8 using `encoding_rs`.
pub fn decode_to_utf8(bytes: &[u8]) -> String {
    if bytes.starts_with(&[0xEF, 0xBB, 0xBF]) {
        let (cow, _, _) = UTF_8.decode(&bytes[3..]);
        return cow.into_owned();
    }
    if bytes.starts_with(&[0xFF, 0xFE]) {
        let (cow, _, _) = UTF_16LE.decode(&bytes[2..]);
        return cow.into_owned();
    }
    if bytes.starts_with(&[0xFE, 0xFF]) {
        let (cow, _, _) = UTF_16BE.decode(&bytes[2..]);
        return cow.into_owned();
    }
    let (utf8_cow, had_errors) = UTF_8.decode_without_bom_handling(bytes);
    if !had_errors {
        utf8_cow.into_owned()
    } else {
        let (win_cow, _, _) = WINDOWS_1252.decode(bytes);
        win_cow.into_owned()
    }
}

/// Normalize CRLF (`\r\n`) and lone CR (`\r`) to LF (`\n`).
pub fn normalize_newlines(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\r' {
            if chars.peek() == Some(&'\n') {
                chars.next();
            }
            out.push('\n');
        } else {
            out.push(ch);
        }
    }
    out
}

/// Strip `{...}` ASS/SSA override tag blocks without regex.
pub fn strip_ass_tags(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut depth: usize = 0;
    for ch in input.chars() {
        match ch {
            '{' => depth += 1,
            '}' if depth > 0 => depth -= 1,
            _ if depth == 0 => out.push(ch),
            _ => {}
        }
    }
    out
}

/// Detect whether normalized text is WebVTT, ASS/SSA, or SRT.
pub fn detect_format(text: &str) -> SubtitleFormat {
    let trimmed = text.trim_start();
    if trimmed.starts_with("WEBVTT") {
        SubtitleFormat::WebVtt
    } else if trimmed.contains("[Script Info]") || trimmed.contains("\nDialogue:") || trimmed.starts_with("Dialogue:") {
        SubtitleFormat::Ass
    } else {
        SubtitleFormat::Srt
    }
}

/// Convert an SRT/VTT cue timestamp line (`00:00:01,250 --> 00:00:04,500`) by
/// replacing `,` with `.` in timestamp tokens only.
fn normalize_srt_timestamp_line(line: &str) -> String {
    if !line.contains("-->") {
        return line.to_string();
    }
    let mut parts = line.splitn(2, "-->");
    let start = parts.next().unwrap_or("").trim().replace(',', ".");
    let end = parts.next().unwrap_or("").trim().replace(',', ".");
    format!("{start} --> {end}")
}

/// Convert an ASS timestamp (`0:01:02.34`) to WebVTT format (`00:01:02.340`).
fn ass_time_to_vtt(ts: &str) -> Option<String> {
    let t = ts.trim();
    let mut hms_parts = t.split(':');
    let h_str = hms_parts.next()?;
    let m_str = hms_parts.next()?;
    let s_part = hms_parts.next()?;
    if hms_parts.next().is_some() {
        return None;
    }
    let h: u32 = h_str.parse().ok()?;
    let m: u32 = m_str.parse().ok()?;
    let (s_str, frac_str) = if let Some((s, f)) = s_part.split_once('.') {
        (s, f)
    } else if let Some((s, f)) = s_part.split_once(',') {
        (s, f)
    } else {
        (s_part, "0")
    };
    let s: u32 = s_str.parse().ok()?;
    let mut ms = String::with_capacity(3);
    for ch in frac_str.chars().take(3) {
        if ch.is_ascii_digit() {
            ms.push(ch);
        }
    }
    while ms.len() < 3 {
        ms.push('0');
    }
    Some(format!("{h:02}:{m:02}:{s:02}.{ms}"))
}

/// Convert ASS/SSA `Dialogue:` lines to WebVTT cues.
fn ass_to_webvtt(text: &str) -> String {
    let mut out = String::from("WEBVTT\n\n");
    for line in text.lines() {
        let Some(rest) = line.strip_prefix("Dialogue:") else {
            continue;
        };
        // Dialogue: Layer,Start,End,Style,Name,MarginL,MarginR,MarginV,Effect,Text
        let fields: Vec<&str> = rest.splitn(10, ',').collect();
        if fields.len() < 10 {
            continue;
        }
        let (Some(start), Some(end)) = (ass_time_to_vtt(fields[1]), ass_time_to_vtt(fields[2]))
        else {
            continue;
        };
        let cleaned = strip_ass_tags(fields[9])
            .replace("\\N", "\n")
            .replace("\\n", "\n")
            .replace("\\h", " ");
        let cleaned = cleaned.trim();
        if cleaned.is_empty() {
            continue;
        }
        out.push_str(&start);
        out.push_str(" --> ");
        out.push_str(&end);
        out.push('\n');
        out.push_str(cleaned);
        out.push_str("\n\n");
    }
    out
}

/// Normalize raw SRT, ASS, SSA, or WebVTT bytes into RFC 8216 `WEBVTT` text.
pub fn normalize_to_webvtt(bytes: &[u8]) -> String {
    let decoded = decode_to_utf8(bytes);
    let lf = normalize_newlines(&decoded);
    match detect_format(&lf) {
        SubtitleFormat::Ass => ass_to_webvtt(&lf),
        SubtitleFormat::WebVtt => {
            let mut out = String::with_capacity(lf.len());
            for line in lf.lines() {
                if line.contains("-->") {
                    out.push_str(&normalize_srt_timestamp_line(line));
                } else {
                    out.push_str(&strip_ass_tags(line));
                }
                out.push('\n');
            }
            out
        }
        SubtitleFormat::Srt => {
            let mut out = String::with_capacity(lf.len() + 8);
            out.push_str("WEBVTT\n\n");
            for line in lf.lines() {
                if line.contains("-->") {
                    out.push_str(&normalize_srt_timestamp_line(line));
                } else {
                    out.push_str(&strip_ass_tags(line));
                }
                out.push('\n');
            }
            out
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_srt_crlf_commas_and_ass_tags() {
        let srt = "1\r\n00:00:01,250 --> 00:00:03,750\r\n{\\an8\\i1}Hello, world!\r\n\r\n";
        let vtt = normalize_to_webvtt(srt.as_bytes());
        assert!(vtt.starts_with("WEBVTT\n\n"));
        assert!(!vtt.contains('\r'));
        assert!(vtt.contains("00:00:01.250 --> 00:00:03.750"));
        assert!(vtt.contains("Hello, world!"));
        assert!(!vtt.contains("{\\an8"));
    }

    #[test]
    fn normalizes_ass_dialogue_to_webvtt() {
        let ass = "[Script Info]\r\nTitle: Test\r\n\r\n[Events]\r\nDialogue: 0,0:01:02.34,0:01:05.50,Default,,0,0,0,,{\\b1}Line 1\\NLine 2\r\n";
        let vtt = normalize_to_webvtt(ass.as_bytes());
        assert!(vtt.starts_with("WEBVTT\n\n"));
        assert!(!vtt.contains('\r'));
        assert!(vtt.contains("00:01:02.340 --> 00:01:05.500"));
        assert!(vtt.contains("Line 1\nLine 2"));
        assert!(!vtt.contains("{\\b1}"));
    }

    #[test]
    fn decodes_windows_1252_fallback() {
        // 0xE9 is 'é' in Windows-1252 (invalid standalone UTF-8)
        let raw = b"1\n00:00:00,000 --> 00:00:02,000\nCaf\xe9\n";
        let vtt = normalize_to_webvtt(raw);
        assert!(vtt.contains("Café"));
    }
}
