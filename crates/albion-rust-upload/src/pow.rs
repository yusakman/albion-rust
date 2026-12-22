//! Proof-of-work solver for the AODP ingest handshake.
//!
//! Faithful port of the MIT `ao-data/albiondata-client` `client/uploader_http_pow.go`
//! `solvePow`. The server returns `{key, wanted}`; a solution is a nonce for which
//! `SHA-256("aod^" + nonce + "^" + key)` has a hex digest whose **ASCII byte** bits,
//! read most-significant-bit first, begin with `wanted`.
//!
//! The digest is rendered as lowercase hex, then each hex character's ASCII byte
//! contributes 8 bits (MSB first). This is subtly different from taking bits of the
//! raw digest and must be replicated exactly. See `docs/PROTOCOL.md` §3.

use rand::RngCore;
use serde::Deserialize;
use sha2::{Digest, Sha256};

/// Iteration cap for [`solve`]; guards against an unsatisfiable challenge.
const MAX_ATTEMPTS: u64 = 1 << 32;

/// A PoW challenge as returned by `GET {host}/pow`.
#[derive(Debug, Clone, Deserialize)]
pub struct Challenge {
    pub key: String,
    pub wanted: String,
}

/// Source of candidate nonces.
///
/// Production uses [`NonceSource::Random`] (16 random bytes rendered as 32 hex
/// characters, matching the Go client's `randomHex(16)`); tests pin a
/// [`NonceSource::Counter`] for deterministic, reproducible solutions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NonceSource {
    #[default]
    Random,
    Counter(u64),
}

impl NonceSource {
    /// Produce the next candidate nonce (32 lowercase hex characters).
    pub fn next_nonce(&mut self) -> String {
        match self {
            Self::Random => {
                let mut bytes = [0u8; 16];
                rand::thread_rng().fill_bytes(&mut bytes);
                hex::encode(bytes)
            }
            Self::Counter(value) => {
                let current = *value;
                *value = value.wrapping_add(1);
                format!("{current:032x}")
            }
        }
    }
}

/// The exact string hashed for a candidate: `"aod^" + nonce + "^" + key`.
#[must_use]
pub fn challenge_string(nonce: &str, key: &str) -> String {
    format!("aod^{nonce}^{key}")
}

/// Lowercase hex SHA-256 of [`challenge_string`].
#[must_use]
pub fn digest_hex(nonce: &str, key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(challenge_string(nonce, key).as_bytes());
    hex::encode(hasher.finalize())
}

/// Expand the ASCII bytes of a lowercase hex string into a bit string, taking at
/// most `take` bits (MSB first within each byte).
///
/// This is the exact comparison basis of the AODP challenge and is exposed so
/// tests and tooling can derive a `wanted` prefix from a known digest.
#[must_use]
pub fn ascii_bits(hex_digest: &str, take: usize) -> String {
    let mut out = String::with_capacity(take);
    for byte in hex_digest.bytes() {
        for shift in (0..8).rev() {
            if out.len() >= take {
                return out;
            }
            out.push(if (byte >> shift) & 1 == 1 { '1' } else { '0' });
        }
    }
    out
}

/// True when `digest_hex`'s ASCII bits start with `wanted`.
#[must_use]
pub fn matches_wanted(digest_hex: &str, wanted: &str) -> bool {
    ascii_bits(digest_hex, wanted.len()) == wanted
}

/// Verify a known solution against a challenge.
#[must_use]
pub fn verify(challenge: &Challenge, nonce: &str) -> bool {
    matches_wanted(&digest_hex(nonce, &challenge.key), &challenge.wanted)
}

/// Solve `challenge`, drawing nonces from `source`.
///
/// Returns the first nonce whose digest satisfies `wanted`, or `None` if the
/// attempt cap is exhausted (an unsatisfiable or far too hard challenge).
pub fn solve(challenge: &Challenge, source: &mut NonceSource) -> Option<String> {
    for _ in 0..MAX_ATTEMPTS {
        let nonce = source.next_nonce();
        if matches_wanted(&digest_hex(&nonce, &challenge.key), &challenge.wanted) {
            return Some(nonce);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn challenge_for(key: &str, nonce: &str, bits: usize) -> Challenge {
        let digest = digest_hex(nonce, key);
        Challenge {
            key: key.to_string(),
            wanted: ascii_bits(&digest, bits),
        }
    }

    #[test]
    fn counter_source_solves_deterministically() {
        // The first counter nonce is all zeros; craft the challenge from it.
        let nonce = format!("{:032x}", 0u64);
        let challenge = challenge_for("testkey", &nonce, 24);
        let mut source = NonceSource::Counter(0);
        let solution = solve(&challenge, &mut source).expect("solvable");
        assert_eq!(solution, nonce);
        assert!(verify(&challenge, &solution));
    }

    #[test]
    fn random_source_is_verifiable() {
        // A short prefix keeps the search fast while still exercising the loop.
        let digest = digest_hex("00000000000000000000000000000000", "k");
        let challenge = Challenge {
            key: "k".to_string(),
            wanted: ascii_bits(&digest, 12),
        };
        let mut source = NonceSource::Random;
        let solution = solve(&challenge, &mut source).expect("solvable");
        assert!(verify(&challenge, &solution));
    }

    #[test]
    fn empty_wanted_is_trivially_satisfied() {
        let challenge = Challenge {
            key: "k".to_string(),
            wanted: String::new(),
        };
        let mut source = NonceSource::Counter(0);
        assert!(solve(&challenge, &mut source).is_some());
    }

    #[test]
    fn digest_matches_go_shape() {
        // Pin the challenge string and hashing to the Go `aod^nonce^key` form.
        let digest = digest_hex("nonce", "key");
        assert_eq!(challenge_string("nonce", "key"), "aod^nonce^key");
        assert_eq!(digest.len(), 64);
        assert!(digest.bytes().all(|b| b.is_ascii_hexdigit()));
    }

    #[test]
    fn ascii_bits_uses_ascii_bytes_not_digest_bits() {
        // '0' == 0x30 == 0011_0000, '1' == 0x31 == 0011_0001.
        assert_eq!(ascii_bits("01", 16), "0011000000110001");
        assert_eq!(ascii_bits("01", 4), "0011");
    }
}
