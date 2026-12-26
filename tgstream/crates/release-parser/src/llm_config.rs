//! Late-2026 3-tier LLM fallback waterfall configuration and candidate scoring.
//!
//! Waterfall order:
//! 1. Gemini `gemini-3.1-flash-lite` (`thinkingLevel: "MINIMAL"`, `includeThoughts: false`, `3.5s`)
//! 2. Gemini `gemini-2.5-flash-lite` (`3.0s`)
//! 3. Groq `openai/gpt-oss-20b` (`reasoning_effort: "low"`)

use serde::Serialize;

/// Bonus awarded when a metadata candidate matches a detected Indian language.
pub const INDIAN_LANGUAGE_AFFINITY_BONUS: i32 = 35;

/// Maximum bonus awarded from candidate `vote_count` (strictly capped at +6).
pub const MAX_VOTE_COUNT_BONUS: i32 = 6;

/// ISO-639-1 codes eligible for the +35 Indian language affinity bonus.
pub const INDIAN_LANGUAGES: &[&str] = &[
    "ml", "ta", "te", "hi", "kn", "bn", "mr", "gu", "pa", "ur", "si", "or", "as",
];

/// LLM provider backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum LlmProvider {
    Gemini,
    Groq,
}

/// Configuration for a single tier in the LLM fallback waterfall.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct LlmTierConfig {
    pub tier: u8,
    pub provider: LlmProvider,
    pub model: &'static str,
    pub timeout_ms: u64,
    /// Gemini 3.x thinking level (e.g. `"MINIMAL"`).
    pub thinking_level: Option<&'static str>,
    /// Whether to include thought tokens in the response.
    pub include_thoughts: Option<bool>,
    /// Groq reasoning effort (e.g. `"low"`).
    pub reasoning_effort: Option<&'static str>,
}

/// Returns the default late-2026 3-tier LLM waterfall configuration.
pub fn default_llm_waterfall() -> [LlmTierConfig; 3] {
    [
        LlmTierConfig {
            tier: 1,
            provider: LlmProvider::Gemini,
            model: "gemini-3.1-flash-lite",
            timeout_ms: 3_500,
            thinking_level: Some("MINIMAL"),
            include_thoughts: Some(false),
            reasoning_effort: None,
        },
        LlmTierConfig {
            tier: 2,
            provider: LlmProvider::Gemini,
            model: "gemini-2.5-flash-lite",
            timeout_ms: 3_000,
            thinking_level: None,
            include_thoughts: None,
            reasoning_effort: None,
        },
        LlmTierConfig {
            tier: 3,
            provider: LlmProvider::Groq,
            model: "openai/gpt-oss-20b",
            timeout_ms: 4_000,
            thinking_level: None,
            include_thoughts: None,
            reasoning_effort: Some("low"),
        },
    ]
}

/// Inputs used to deterministically score a metadata match candidate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CandidateScoreInput<'a> {
    /// Base title similarity score (typically 0..=100).
    pub base_title_score: i32,
    pub parsed_year: Option<u16>,
    pub candidate_year: Option<u16>,
    /// Detected ISO-639-1 languages from the release filename.
    pub parsed_languages: &'a [String],
    /// Original ISO-639-1 language reported by the metadata provider (e.g. TMDB).
    pub candidate_original_language: Option<&'a str>,
    /// Metadata provider vote count (bonus strictly capped at +6).
    pub vote_count: u32,
}

/// Compute the composite candidate score with:
/// - Year alignment (+15 exact, +5 ±1, -20 mismatch)
/// - **+35 Indian language affinity** when the candidate's original language is an Indian
///   language present in `parsed_languages`
/// - **vote_count bonus strictly capped at +6**
pub fn compute_candidate_score(input: &CandidateScoreInput<'_>) -> i32 {
    let mut score = input.base_title_score;

    if let (Some(py), Some(cy)) = (input.parsed_year, input.candidate_year) {
        let diff = (py as i32 - cy as i32).abs();
        if diff == 0 {
            score += 15;
        } else if diff == 1 {
            score += 5;
        } else {
            score -= 20;
        }
    }

    if let Some(orig_lang) = input.candidate_original_language {
        let is_indian = INDIAN_LANGUAGES.contains(&orig_lang);
        let matches_parsed = input.parsed_languages.iter().any(|l| l == orig_lang);
        if is_indian && matches_parsed {
            score += INDIAN_LANGUAGE_AFFINITY_BONUS;
        }
    }

    let vote_bonus = ((input.vote_count / 50) as i32).min(MAX_VOTE_COUNT_BONUS);
    score += vote_bonus;

    score
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn llm_waterfall_matches_late_2026_spec() {
        let tiers = default_llm_waterfall();
        assert_eq!(tiers.len(), 3);

        assert_eq!(tiers[0].provider, LlmProvider::Gemini);
        assert_eq!(tiers[0].model, "gemini-3.1-flash-lite");
        assert_eq!(tiers[0].thinking_level, Some("MINIMAL"));
        assert_eq!(tiers[0].include_thoughts, Some(false));
        assert_eq!(tiers[0].timeout_ms, 3_500);

        assert_eq!(tiers[1].provider, LlmProvider::Gemini);
        assert_eq!(tiers[1].model, "gemini-2.5-flash-lite");
        assert_eq!(tiers[1].timeout_ms, 3_000);

        assert_eq!(tiers[2].provider, LlmProvider::Groq);
        assert_eq!(tiers[2].model, "openai/gpt-oss-20b");
        assert_eq!(tiers[2].reasoning_effort, Some("low"));
    }

    #[test]
    fn candidate_score_applies_indian_affinity_and_caps_vote_bonus() {
        let ml = vec!["ml".to_string()];
        let score = compute_candidate_score(&CandidateScoreInput {
            base_title_score: 50,
            parsed_year: Some(2023),
            candidate_year: Some(2023),
            parsed_languages: &ml,
            candidate_original_language: Some("ml"),
            vote_count: 50_000, // capped at +6
        });
        // 50 (base) + 15 (exact year) + 35 (Indian affinity) + 6 (capped votes) = 106
        assert_eq!(score, 106);

        let en = vec!["en".to_string()];
        let non_indian = compute_candidate_score(&CandidateScoreInput {
            base_title_score: 50,
            parsed_year: Some(2023),
            candidate_year: Some(2023),
            parsed_languages: &en,
            candidate_original_language: Some("en"),
            vote_count: 100, // +2
        });
        // 50 (base) + 15 (exact year) + 0 (non-Indian) + 2 (votes) = 67
        assert_eq!(non_indian, 67);
    }
}
