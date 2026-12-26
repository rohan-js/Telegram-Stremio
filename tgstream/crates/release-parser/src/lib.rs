//! Indic-aware 4-stage deterministic release parser, romanized normalizer,
//! and late-2026 3-tier LLM fallback waterfall configuration.

pub mod llm_config;
pub mod normalizer;
pub mod parser;

pub use llm_config::{
    compute_candidate_score, default_llm_waterfall, CandidateScoreInput, LlmProvider, LlmTierConfig,
    INDIAN_LANGUAGES, INDIAN_LANGUAGE_AFFINITY_BONUS, MAX_VOTE_COUNT_BONUS,
};
pub use normalizer::{is_equivalent_title, normalize_indic};
pub use parser::{parse_release, ParsedRelease};
