//! Indic romanized vowel-collapsing normalizer.
//!
//! Pipeline:
//! 1. Unicode NFD decomposition and stripping of combining diacritical marks.
//! 2. Lowercase ASCII/Unicode folding.
//! 3. Non-alphanumeric separator normalization to single spaces.
//! 4. Long/diphthong vowel collapsing: `aa→a`, `ee→i`, `oo→u`, `ii→i`, `uu→u`, `ai→e`, `au→o`.
//! 5. Indic phonetic digraph folding: `zh→l`, `th→t`, `dh→d`, `bh→b`, `kh→k`, `gh→g`, `ph→f`, `sh→s`, `ch→c`.
//! 6. Double-consonant folding (e.g. `kk→k`, `ll→l`, `tt→t`, `mm→m`).

use unicode_normalization::UnicodeNormalization;

/// Check whether a codepoint is a Unicode combining mark stripped after NFD.
#[inline]
fn is_combining_mark(c: char) -> bool {
    matches!(
        c as u32,
        0x0300..=0x036F | 0x1AB0..=0x1AFF | 0x1DC0..=0x1DFF | 0x20D0..=0x20FF | 0xFE20..=0xFE2F
    )
}

#[inline]
fn is_vowel(b: u8) -> bool {
    matches!(b, b'a' | b'e' | b'i' | b'o' | b'u')
}

/// Normalize a title using Indic romanized vowel collapsing and phonetic folding.
pub fn normalize_indic(input: &str) -> String {
    // 1–3: NFD strip, lowercase, collapse punctuation/whitespace to single spaces.
    let mut cleaned = String::with_capacity(input.len());
    let mut last_was_space = true;
    for ch in input.nfd() {
        if is_combining_mark(ch) {
            continue;
        }
        for lower in ch.to_lowercase() {
            if lower.is_alphanumeric() {
                cleaned.push(lower);
                last_was_space = false;
            } else if !last_was_space {
                cleaned.push(' ');
                last_was_space = true;
            }
        }
    }
    let trimmed = cleaned.trim_end();
    if trimmed.is_empty() {
        return String::new();
    }

    // 4–6: Fold each token separately so digraphs never cross word boundaries.
    let mut out = String::with_capacity(trimmed.len());
    for (idx, token) in trimmed.split(' ').enumerate() {
        if idx > 0 {
            out.push(' ');
        }
        fold_token(token, &mut out);
    }
    out
}

fn fold_token(token: &str, out: &mut String) {
    // Pass A: Vowel collapsing & Indic phonetic digraph folding.
    let mut folded = String::with_capacity(token.len());
    let chars: Vec<char> = token.chars().collect();
    let mut i = 0usize;
    while i < chars.len() {
        if i + 1 < chars.len() {
            let pair = (chars[i], chars[i + 1]);
            let replacement = match pair {
                // Vowel collapsing
                ('a', 'a') => Some('a'),
                ('e', 'e') => Some('i'),
                ('o', 'o') => Some('u'),
                ('i', 'i') => Some('i'),
                ('u', 'u') => Some('u'),
                ('a', 'i') => Some('e'),
                ('a', 'u') => Some('o'),
                // Indic phonetic folding
                ('z', 'h') => Some('l'),
                ('t', 'h') => Some('t'),
                ('d', 'h') => Some('d'),
                ('b', 'h') => Some('b'),
                ('k', 'h') => Some('k'),
                ('g', 'h') => Some('g'),
                ('p', 'h') => Some('f'),
                ('s', 'h') => Some('s'),
                ('c', 'h') => Some('c'),
                _ => None,
            };
            if let Some(ch) = replacement {
                folded.push(ch);
                i += 2;
                continue;
            }
        }
        folded.push(chars[i]);
        i += 1;
    }

    // Pass B: Double-consonant fold (collapse adjacent identical ASCII consonants).
    let mut prev: Option<char> = None;
    for ch in folded.chars() {
        let is_ascii_consonant = ch.is_ascii_alphabetic() && !is_vowel(ch as u8);
        if is_ascii_consonant && prev == Some(ch) {
            continue;
        }
        out.push(ch);
        prev = Some(ch);
    }
}

/// Returns true when two titles are equivalent under Indic romanized normalization.
#[inline]
pub fn is_equivalent_title(a: &str, b: &str) -> bool {
    normalize_indic(a) == normalize_indic(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn machante_maalakha_matches_machante_malakha() {
        assert_eq!(
            normalize_indic("Machante Maalakha"),
            normalize_indic("Machante Malakha")
        );
        assert!(is_equivalent_title("Machante Maalakha", "Machante Malakha"));
    }

    #[test]
    fn folds_indic_vowels_phonetics_and_double_consonants() {
        assert_eq!(normalize_indic("Thallumaala"), normalize_indic("Talumala"));
        assert_eq!(normalize_indic("Bhootakaalam"), normalize_indic("Butakalam"));
        assert_eq!(normalize_indic("Drishyam"), normalize_indic("Drisyam"));
        assert_eq!(normalize_indic("Mozhi"), normalize_indic("Moli"));
        assert_eq!(normalize_indic("Ghayal"), normalize_indic("Gayal"));
        assert_eq!(normalize_indic("Khaidi"), normalize_indic("Kedi"));
        assert_eq!(normalize_indic("Phool"), normalize_indic("Ful"));
        assert_eq!(normalize_indic("Jallikattu"), normalize_indic("Jalikatu"));
        assert_eq!(normalize_indic("Nallavan"), normalize_indic("Nalavan"));
        assert_eq!(normalize_indic("Moothon"), normalize_indic("Muton"));
    }

    #[test]
    fn strips_diacritics_and_normalizes_punctuation() {
        assert_eq!(normalize_indic("Café—Été!"), "cafe ete");
        assert_eq!(normalize_indic("Aattam  (2024)"), "atam 2024");
    }

    #[test]
    fn vowel_collapsing_rules_exact() {
        assert_eq!(normalize_indic("aa"), "a");
        assert_eq!(normalize_indic("ee"), "i");
        assert_eq!(normalize_indic("oo"), "u");
        assert_eq!(normalize_indic("ii"), "i");
        assert_eq!(normalize_indic("uu"), "u");
        assert_eq!(normalize_indic("ai"), "e");
        assert_eq!(normalize_indic("au"), "o");
    }
}
