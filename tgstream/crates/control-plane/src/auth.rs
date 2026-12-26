//! Constant-time token verification and optional HMAC-SHA256 signed download links.
//!
//! Canonical signing message:
//! `"dl:{token}:{item_id}:{exp}"`

use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;
use thiserror::Error;

type HmacSha256 = Hmac<Sha256>;

/// Default coexistence setting allowing unsigned legacy `/dl/...` links.
pub const DEFAULT_ALLOW_UNSIGNED_LEGACY_LINKS: bool = true;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum AuthError {
    #[error("invalid token")]
    InvalidToken,
    #[error("missing signature parameters")]
    MissingSignature,
    #[error("malformed signature")]
    MalformedSignature,
    #[error("signature expired")]
    Expired,
    #[error("invalid signature")]
    InvalidSignature,
    #[error("signing key is not configured")]
    MissingSigningKey,
}

#[derive(Debug, Clone)]
pub struct AuthConfig {
    /// HMAC-SHA256 secret used to sign and verify download links.
    pub signing_key: Option<Vec<u8>>,
    /// When `true` (default), links without `?exp=&sig=` are accepted.
    pub allow_unsigned_legacy_links: bool,
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            signing_key: None,
            allow_unsigned_legacy_links: DEFAULT_ALLOW_UNSIGNED_LEGACY_LINKS,
        }
    }
}

impl AuthConfig {
    /// Load `ALLOW_UNSIGNED_LEGACY_LINKS` from the environment (defaults to `true`).
    pub fn from_env() -> Self {
        let allow_unsigned = std::env::var("ALLOW_UNSIGNED_LEGACY_LINKS")
            .ok()
            .map(|v| match v.trim().to_ascii_lowercase().as_str() {
                "0" | "false" | "no" | "off" => false,
                "1" | "true" | "yes" | "on" => true,
                _ => DEFAULT_ALLOW_UNSIGNED_LEGACY_LINKS,
            })
            .unwrap_or(DEFAULT_ALLOW_UNSIGNED_LEGACY_LINKS);

        let signing_key = std::env::var("DL_SIGNING_SECRET")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|s| s.into_bytes());

        Self {
            signing_key,
            allow_unsigned_legacy_links: allow_unsigned,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedLinkParams {
    pub exp: i64,
    pub sig: String,
}

/// Constant-time byte-slice comparison using `subtle::ConstantTimeEq`.
#[inline]
pub fn ct_eq_bytes(a: &[u8], b: &[u8]) -> bool {
    a.ct_eq(b).into()
}

/// Constant-time string comparison using `subtle::ConstantTimeEq`.
#[inline]
pub fn ct_eq_str(a: &str, b: &str) -> bool {
    ct_eq_bytes(a.as_bytes(), b.as_bytes())
}

/// Verify a candidate token against a slice of valid tokens in constant time
/// across all elements (does not short-circuit on first match).
pub fn verify_token_in_set(candidate: &str, valid_tokens: &[String]) -> Result<(), AuthError> {
    if candidate.is_empty() {
        return Err(AuthError::InvalidToken);
    }
    let mut matched: u8 = 0;
    for expected in valid_tokens {
        matched |= candidate.as_bytes().ct_eq(expected.as_bytes()).unwrap_u8();
    }
    if matched == 1 {
        Ok(())
    } else {
        Err(AuthError::InvalidToken)
    }
}

/// Build the canonical HMAC signing message `"dl:{token}:{item_id}:{exp}"`.
#[inline]
pub fn signing_message(token: &str, item_id: &str, exp: i64) -> String {
    format!("dl:{token}:{item_id}:{exp}")
}

/// Compute lowercase hex HMAC-SHA256 signature for `"dl:{token}:{item_id}:{exp}"`.
pub fn sign_link(
    secret: &[u8],
    token: &str,
    item_id: &str,
    exp: i64,
) -> Result<String, AuthError> {
    if secret.is_empty() {
        return Err(AuthError::MissingSigningKey);
    }
    let mut mac = HmacSha256::new_from_slice(secret).map_err(|_| AuthError::MissingSigningKey)?;
    mac.update(signing_message(token, item_id, exp).as_bytes());
    Ok(hex::encode(mac.finalize().into_bytes()))
}

/// Verify an optional HMAC-SHA256 signature according to `AuthConfig`.
///
/// - If both `exp` and `sig` are absent:
///   - allowed when `config.allow_unsigned_legacy_links == true`,
///   - rejected with `AuthError::MissingSignature` otherwise.
/// - If only one of `exp` or `sig` is present: rejected with `AuthError::MalformedSignature`.
/// - If both are present: checks expiration (`now_unix <= exp`) and verifies the HMAC in
///   constant time against `config.signing_key`.
pub fn verify_link_signature(
    config: &AuthConfig,
    token: &str,
    item_id: &str,
    exp: Option<i64>,
    sig: Option<&str>,
    now_unix: i64,
) -> Result<(), AuthError> {
    match (exp, sig) {
        (None, None) => {
            if config.allow_unsigned_legacy_links {
                Ok(())
            } else {
                Err(AuthError::MissingSignature)
            }
        }
        (Some(_), None) | (None, Some(_)) => Err(AuthError::MalformedSignature),
        (Some(exp_ts), Some(provided_hex)) => {
            if now_unix > exp_ts {
                return Err(AuthError::Expired);
            }
            let secret = config
                .signing_key
                .as_deref()
                .ok_or(AuthError::MissingSigningKey)?;
            let provided_bytes =
                hex::decode(provided_hex).map_err(|_| AuthError::MalformedSignature)?;
            let mut mac =
                HmacSha256::new_from_slice(secret).map_err(|_| AuthError::MissingSigningKey)?;
            mac.update(signing_message(token, item_id, exp_ts).as_bytes());
            let expected_bytes = mac.finalize().into_bytes();
            if ct_eq_bytes(&provided_bytes, expected_bytes.as_slice()) {
                Ok(())
            } else {
                Err(AuthError::InvalidSignature)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_allows_unsigned_legacy_links() {
        let cfg = AuthConfig::default();
        assert!(cfg.allow_unsigned_legacy_links);
        assert_eq!(
            verify_link_signature(&cfg, "tok", "item1", None, None, 1_700_000_000),
            Ok(())
        );
    }

    #[test]
    fn strict_mode_rejects_unsigned_links() {
        let cfg = AuthConfig {
            signing_key: Some(b"super-secret".to_vec()),
            allow_unsigned_legacy_links: false,
        };
        assert_eq!(
            verify_link_signature(&cfg, "tok", "item1", None, None, 1_700_000_000),
            Err(AuthError::MissingSignature)
        );
    }

    #[test]
    fn hmac_roundtrip_and_tamper_detection() {
        let secret = b"test-signing-secret";
        let cfg = AuthConfig {
            signing_key: Some(secret.to_vec()),
            allow_unsigned_legacy_links: false,
        };
        let exp = 1_800_000_000;
        let sig = sign_link(secret, "tok123", "abcDEF", exp).unwrap();
        assert_eq!(signing_message("tok123", "abcDEF", exp), "dl:tok123:abcDEF:1800000000");

        // Valid
        assert_eq!(
            verify_link_signature(&cfg, "tok123", "abcDEF", Some(exp), Some(&sig), 1_700_000_000),
            Ok(())
        );
        // Expired
        assert_eq!(
            verify_link_signature(&cfg, "tok123", "abcDEF", Some(exp), Some(&sig), exp + 1),
            Err(AuthError::Expired)
        );
        // Tampered token
        assert_eq!(
            verify_link_signature(&cfg, "tok999", "abcDEF", Some(exp), Some(&sig), 1_700_000_000),
            Err(AuthError::InvalidSignature)
        );
        // Partial params
        assert_eq!(
            verify_link_signature(&cfg, "tok123", "abcDEF", Some(exp), None, 1_700_000_000),
            Err(AuthError::MalformedSignature)
        );
        // Bad hex
        assert_eq!(
            verify_link_signature(
                &cfg,
                "tok123",
                "abcDEF",
                Some(exp),
                Some("not-hex!"),
                1_700_000_000
            ),
            Err(AuthError::MalformedSignature)
        );
    }

    #[test]
    fn constant_time_token_set_verification() {
        let tokens = vec!["alpha".to_string(), "beta-token".to_string()];
        assert_eq!(verify_token_in_set("beta-token", &tokens), Ok(()));
        assert_eq!(
            verify_token_in_set("gamma", &tokens),
            Err(AuthError::InvalidToken)
        );
        assert_eq!(verify_token_in_set("", &tokens), Err(AuthError::InvalidToken));
    }
}
