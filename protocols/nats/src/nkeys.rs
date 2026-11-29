//! NATS NKEYs: ed25519 keys written in NATS's base32 format, and `.creds` files.
//!
//! A seed is base32 (RFC 4648, no padding) of two prefix bytes, the 32-byte ed25519 seed and a
//! CRC-16 (XMODEM, little-endian). User seeds start `SU`; their public keys, `U`. To log in, the
//! client signs the server's `nonce` and sends the signature (base64url, unpadded) with its
//! public key, or with the user JWT from a `.creds` file.

use base64::Engine as _;
use ring::signature::{Ed25519KeyPair, KeyPair as _};

use pub_core::{Result, bail_kind};

const BASE32: &[u8; 32] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567";
const PREFIX_SEED: u8 = 18 << 3;
pub const PREFIX_USER: u8 = 20 << 3;

pub struct NKey {
    pair: Ed25519KeyPair,
    prefix: u8,
}

impl NKey {
    /// From a seed string (`SU...`).
    pub fn from_seed(seed: &str) -> Result<Self> {
        let raw = base32_decode(seed.trim())
            .filter(|r| r.len() == 36)
            .ok_or_else(|| pub_core::err!(Config, "not an NKEY seed (expected SU... )"))?;
        let (body, crc) = raw.split_at(34);
        if crc16(body).to_le_bytes() != [crc[0], crc[1]] {
            bail_kind!(Config, "NKEY seed checksum mismatch: is it complete?");
        }
        if body[0] & 0xf8 != PREFIX_SEED {
            bail_kind!(Config, "not an NKEY seed (it should start with S)");
        }
        let prefix = ((body[0] & 0x07) << 5) | ((body[1] & 0xf8) >> 3);
        if prefix != PREFIX_USER {
            bail_kind!(
                Config,
                "this NKEY seed isn't a user seed (SU...); clients log in with user keys"
            );
        }
        let pair = Ed25519KeyPair::from_seed_unchecked(&body[2..34])
            .map_err(|_| pub_core::err!(Config, "invalid NKEY seed"))?;
        Ok(NKey { pair, prefix })
    }

    /// The public key, `U...`.
    pub fn public_key(&self) -> String {
        let mut raw = vec![self.prefix];
        raw.extend_from_slice(self.pair.public_key().as_ref());
        let crc = crc16(&raw);
        raw.extend_from_slice(&crc.to_le_bytes());
        base32_encode(&raw)
    }

    /// The signature of the server's nonce, as NATS's CONNECT carries it.
    pub fn sign(&self, nonce: &[u8]) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(self.pair.sign(nonce).as_ref())
    }
}

/// A user seed string from 32 seed bytes (for tests and the mock server).
pub fn encode_user_seed(seed: &[u8; 32]) -> String {
    let mut raw = vec![PREFIX_SEED | (PREFIX_USER >> 5), (PREFIX_USER & 0x1f) << 3];
    raw.extend_from_slice(seed);
    let crc = crc16(&raw);
    raw.extend_from_slice(&crc.to_le_bytes());
    base32_encode(&raw)
}

/// The 32-byte ed25519 public key in a `U...` public key string.
pub fn decode_public_key(key: &str) -> Result<[u8; 32]> {
    let raw = base32_decode(key)
        .filter(|r| r.len() == 35)
        .ok_or_else(|| pub_core::err!(Protocol, "not an NKEY public key"))?;
    let (body, crc) = raw.split_at(33);
    if crc16(body).to_le_bytes() != [crc[0], crc[1]] {
        bail_kind!(Protocol, "NKEY public key checksum mismatch");
    }
    Ok(body[1..33].try_into().unwrap())
}

/// The user JWT and NKEY seed in a `.creds` file (as `nsc` writes them).
pub fn parse_creds(text: &str) -> Result<(String, String)> {
    let block = |begin: &str| {
        let mut lines = text.lines().skip_while(|l| !l.contains(begin));
        lines.next()?;
        lines
            .map(str::trim)
            .find(|l| !l.is_empty())
            .filter(|l| !l.starts_with("---"))
            .map(str::to_string)
    };
    let jwt = block("BEGIN NATS USER JWT")
        .ok_or_else(|| pub_core::err!(Config, "creds-file has no NATS USER JWT block"))?;
    let seed = block("BEGIN USER NKEY SEED")
        .ok_or_else(|| pub_core::err!(Config, "creds-file has no USER NKEY SEED block"))?;
    Ok((jwt, seed))
}

fn crc16(data: &[u8]) -> u16 {
    let mut crc: u16 = 0;
    for &b in data {
        crc ^= (b as u16) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x1021
            } else {
                crc << 1
            };
        }
    }
    crc
}

fn base32_encode(data: &[u8]) -> String {
    let mut out = String::new();
    let (mut buf, mut bits) = (0u32, 0);
    for &b in data {
        buf = (buf << 8) | b as u32;
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            out.push(BASE32[((buf >> bits) & 31) as usize] as char);
        }
    }
    if bits > 0 {
        out.push(BASE32[((buf << (5 - bits)) & 31) as usize] as char);
    }
    out
}

fn base32_decode(s: &str) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let (mut buf, mut bits) = (0u32, 0);
    for c in s.bytes() {
        let v = BASE32.iter().position(|&x| x == c)? as u32;
        buf = (buf << 5) | v;
        bits += 5;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ring::signature::{ED25519, UnparsedPublicKey};

    #[test]
    fn crc16_is_xmodem() {
        assert_eq!(crc16(b"123456789"), 0x31c3);
    }

    #[test]
    fn base32_round_trips() {
        for n in 0..40 {
            let data: Vec<u8> = (0..n).map(|i| (i * 37 + 11) as u8).collect();
            assert_eq!(base32_decode(&base32_encode(&data)).unwrap(), data);
        }
        assert!(base32_decode("not base32!").is_none());
    }

    #[test]
    fn seeds_sign_nonces_the_server_can_verify() {
        let seed = encode_user_seed(&[7u8; 32]);
        assert!(seed.starts_with("SU"), "{seed}");
        let key = NKey::from_seed(&seed).unwrap();
        let public = key.public_key();
        assert!(public.starts_with('U') && public.len() == 56, "{public}");

        let sig = key.sign(b"server-nonce");
        let sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(sig)
            .unwrap();
        let raw = decode_public_key(&public).unwrap();
        UnparsedPublicKey::new(&ED25519, raw)
            .verify(b"server-nonce", &sig)
            .unwrap();
    }

    #[test]
    fn bad_seeds_are_refused() {
        let seed = encode_user_seed(&[7u8; 32]);
        let mut broken = seed.clone().into_bytes();
        broken[10] = if broken[10] == b'A' { b'B' } else { b'A' };
        assert!(NKey::from_seed(std::str::from_utf8(&broken).unwrap()).is_err());
        assert!(NKey::from_seed(&seed[..20]).is_err());
        assert!(NKey::from_seed("hello").is_err());
    }

    #[test]
    fn creds_files() {
        let seed = encode_user_seed(&[1u8; 32]);
        let creds = format!(
            "-----BEGIN NATS USER JWT-----\neyJ0eXAi.payload.sig\n------END NATS USER JWT------\n\n\
             ************************* IMPORTANT *************************\n\
             NKEY Seed printed below can be used to sign and prove identity.\n\n\
             -----BEGIN USER NKEY SEED-----\n{seed}\n------END USER NKEY SEED------\n"
        );
        assert_eq!(
            parse_creds(&creds).unwrap(),
            ("eyJ0eXAi.payload.sig".to_string(), seed)
        );
        assert!(parse_creds("nothing here").is_err());
    }
}
