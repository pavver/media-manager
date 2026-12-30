//! Temporary links: a signed token that names one file and the moment it stops working.
//!
//! A token works any number of times until then: a player sends a request for every seek.

use crate::types::FileId;
use base64::Engine;
use base64::prelude::BASE64_URL_SAFE_NO_PAD;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

const CLAIMS: usize = 16 + 8 + 1;
/// Keeps these signatures apart from any other use of the same secret.
const PURPOSE: &[u8] = b"media-manager link v1";

/// How the browser is told to treat the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    /// Play or show it. Types that could run scripts are still saved instead.
    Inline,
    /// Save it.
    Attachment,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Link {
    pub file: FileId,
    pub disposition: Disposition,
    /// Seconds since the Unix epoch.
    pub expires_at: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum LinkError {
    #[error("the link is not valid")]
    Invalid,
    #[error("the link has expired")]
    Expired,
}

/// Signs and checks links. Every server that answers for the same files needs the same secret; a
/// new secret cancels all links given out before.
#[derive(Clone)]
pub struct LinkSigner {
    mac: Hmac<Sha256>,
}

impl LinkSigner {
    pub fn new(secret: &[u8; 32]) -> Self {
        let mut mac = Hmac::new_from_slice(secret).expect("HMAC takes a key of any length");
        mac.update(PURPOSE);
        Self { mac }
    }

    /// A token for the path of a URL: letters, digits, `-` and `_`.
    pub fn sign(&self, file: FileId, disposition: Disposition, lifetime: Duration) -> String {
        let expires_at = now().saturating_add(lifetime.as_secs());
        self.encode(&Link {
            file,
            disposition,
            expires_at,
        })
    }

    pub fn verify(&self, token: &str) -> Result<Link, LinkError> {
        self.verify_at(token, now())
    }

    fn encode(&self, link: &Link) -> String {
        let mut token = Vec::with_capacity(CLAIMS + 32);
        token.extend_from_slice(link.file.0.as_bytes());
        token.extend_from_slice(&link.expires_at.to_be_bytes());
        token.push(match link.disposition {
            Disposition::Inline => 0,
            Disposition::Attachment => 1,
        });
        let signature = self.mac.clone().chain_update(&token).finalize();
        token.extend_from_slice(&signature.into_bytes());
        BASE64_URL_SAFE_NO_PAD.encode(token)
    }

    fn verify_at(&self, token: &str, now: u64) -> Result<Link, LinkError> {
        let token = BASE64_URL_SAFE_NO_PAD
            .decode(token)
            .map_err(|_| LinkError::Invalid)?;
        let (claims, signature) = token.split_at_checked(CLAIMS).ok_or(LinkError::Invalid)?;
        let signed = self.mac.clone().chain_update(claims);
        signed
            .verify_slice(signature)
            .map_err(|_| LinkError::Invalid)?;
        let (file, rest) = claims.split_first_chunk().ok_or(LinkError::Invalid)?;
        let (expires_at, disposition) = rest.split_first_chunk().ok_or(LinkError::Invalid)?;
        let link = Link {
            file: FileId(Uuid::from_bytes(*file)),
            expires_at: u64::from_be_bytes(*expires_at),
            disposition: match disposition {
                [0] => Disposition::Inline,
                [1] => Disposition::Attachment,
                _ => return Err(LinkError::Invalid),
            },
        };
        if now >= link.expires_at {
            return Err(LinkError::Expired);
        }
        Ok(link)
    }
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link() -> Link {
        Link {
            file: FileId(Uuid::from_u128(0x1234)),
            disposition: Disposition::Attachment,
            expires_at: 1000,
        }
    }

    #[test]
    fn a_link_works_until_it_expires() {
        let signer = LinkSigner::new(&[1; 32]);
        let token = signer.encode(&link());
        assert_eq!(signer.verify_at(&token, 999), Ok(link()));
        assert_eq!(signer.verify_at(&token, 1000), Err(LinkError::Expired));
        let fresh = signer.sign(link().file, Disposition::Inline, Duration::from_secs(60));
        assert_eq!(
            signer.verify(&fresh).unwrap().disposition,
            Disposition::Inline
        );
        let spent = signer.sign(link().file, Disposition::Inline, Duration::ZERO);
        assert_eq!(signer.verify(&spent), Err(LinkError::Expired));
    }

    #[test]
    fn a_link_with_any_byte_changed_is_invalid() {
        let signer = LinkSigner::new(&[1; 32]);
        let token = BASE64_URL_SAFE_NO_PAD
            .decode(signer.encode(&link()))
            .unwrap();
        for place in 0..token.len() {
            let mut forged = token.clone();
            forged[place] ^= 1;
            let forged = BASE64_URL_SAFE_NO_PAD.encode(forged);
            assert_eq!(signer.verify_at(&forged, 0), Err(LinkError::Invalid));
        }
        for cut in [0, 10, CLAIMS, token.len() - 1] {
            let cut = BASE64_URL_SAFE_NO_PAD.encode(&token[..cut]);
            assert_eq!(signer.verify_at(&cut, 0), Err(LinkError::Invalid));
        }
        assert_eq!(signer.verify_at("не токен", 0), Err(LinkError::Invalid));
        let other = LinkSigner::new(&[2; 32]);
        let token = signer.encode(&link());
        assert_eq!(other.verify_at(&token, 0), Err(LinkError::Invalid));
    }
}
