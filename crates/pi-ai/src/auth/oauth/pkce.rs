//! Port of packages/ai/src/auth/oauth/pkce.ts at upstream 0b251093e.
//!
//! Web Crypto becomes `rand` for the random bytes and `sha2` for the digest.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use sha2::{Digest, Sha256};

/// PKCE code verifier and challenge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Pkce {
    pub verifier: String,
    pub challenge: String,
}

/// Encode bytes as base64url string.
fn base64url_encode(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(bytes)
}

/// Generate PKCE code verifier and challenge.
/// Uses Web Crypto API for cross-platform compatibility.
pub async fn generate_pkce() -> Pkce {
    // Generate random verifier
    let mut verifier_bytes = [0u8; 32];
    rand::fill(&mut verifier_bytes);
    let verifier = base64url_encode(&verifier_bytes);

    // Compute SHA-256 challenge
    let hash = Sha256::digest(verifier.as_bytes());
    let challenge = base64url_encode(&hash);

    Pkce {
        verifier,
        challenge,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_challenge_is_the_base64url_sha256_of_the_verifier() {
        let pkce = generate_pkce().await;
        assert_eq!(pkce.verifier.len(), 43);
        assert!(
            pkce.verifier
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
        assert_eq!(
            pkce.challenge,
            base64url_encode(&Sha256::digest(pkce.verifier.as_bytes()))
        );
        assert_ne!(generate_pkce().await.verifier, pkce.verifier);
        // RFC 7636 appendix B.
        assert_eq!(
            base64url_encode(&Sha256::digest(
                b"dBjftJeZ4CVP-mB92K27uhbUJU1p1r_wW1gFWFOEjXk"
            )),
            "E9Melhoa2OwvFrEMTJguCHaoeK1t8URWbuGJSstw-cM"
        );
    }
}
