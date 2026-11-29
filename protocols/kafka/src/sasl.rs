//! SASL for Kafka: PLAIN (RFC 4616) and SCRAM-SHA-256/512 (RFC 5802, 7677), with HMAC and PBKDF2
//! from `ring`. The server side of SCRAM is here too, for the tests' mock broker.

use std::num::NonZeroU32;

use base64::Engine as _;
use ring::{digest, hmac, pbkdf2, rand::SecureRandom};

use pub_core::{Result, bail_kind, err};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::STANDARD;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl Mechanism {
    pub fn name(self) -> &'static str {
        match self {
            Mechanism::Plain => "PLAIN",
            Mechanism::ScramSha256 => "SCRAM-SHA-256",
            Mechanism::ScramSha512 => "SCRAM-SHA-512",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        [
            Mechanism::Plain,
            Mechanism::ScramSha256,
            Mechanism::ScramSha512,
        ]
        .into_iter()
        .find(|m| m.name().eq_ignore_ascii_case(s))
    }

    fn algorithms(
        self,
    ) -> (
        hmac::Algorithm,
        pbkdf2::Algorithm,
        &'static digest::Algorithm,
    ) {
        match self {
            Mechanism::ScramSha512 => (
                hmac::HMAC_SHA512,
                pbkdf2::PBKDF2_HMAC_SHA512,
                &digest::SHA512,
            ),
            _ => (
                hmac::HMAC_SHA256,
                pbkdf2::PBKDF2_HMAC_SHA256,
                &digest::SHA256,
            ),
        }
    }
}

/// PLAIN's single message: `\0user\0password`.
pub fn plain(user: &str, password: &str) -> Vec<u8> {
    format!("\0{user}\0{password}").into_bytes()
}

/// `=` and `,` are escaped in SCRAM user names.
fn escape(user: &str) -> String {
    user.replace('=', "=3D").replace(',', "=2C")
}

/// A random client nonce.
pub fn nonce() -> Result<String> {
    let mut b = [0u8; 24];
    ring::rand::SystemRandom::new()
        .fill(&mut b)
        .map_err(|_| err!(Io, "no random numbers for the SCRAM nonce"))?;
    Ok(base64::engine::general_purpose::STANDARD_NO_PAD.encode(b))
}

/// The client's side of a SCRAM exchange.
pub struct ScramClient {
    mechanism: Mechanism,
    password: String,
    client_first_bare: String,
    nonce: String,
    server_signature: Option<Vec<u8>>,
}

impl ScramClient {
    pub fn new(mechanism: Mechanism, user: &str, password: &str, nonce: String) -> Self {
        ScramClient {
            mechanism,
            password: password.to_string(),
            client_first_bare: format!("n={},r={nonce}", escape(user)),
            nonce,
            server_signature: None,
        }
    }

    /// `n,,n=user,r=nonce`
    pub fn first(&self) -> Vec<u8> {
        format!("n,,{}", self.client_first_bare).into_bytes()
    }

    /// The final message, from the server's first.
    pub fn respond(&mut self, server_first: &[u8]) -> Result<Vec<u8>> {
        let server_first = std::str::from_utf8(server_first)
            .map_err(|_| err!(Auth, "SCRAM: the server's message isn't UTF-8"))?;
        let attr = |k: &str| {
            server_first
                .split(',')
                .find_map(|kv| kv.strip_prefix(k).and_then(|v| v.strip_prefix('=')))
        };
        if let Some(e) = attr("e") {
            bail_kind!(Auth, "SCRAM: the server refused: {e}");
        }
        let (Some(r), Some(s), Some(i)) = (attr("r"), attr("s"), attr("i")) else {
            bail_kind!(Auth, "SCRAM: malformed server message");
        };
        if !r.starts_with(&self.nonce) {
            bail_kind!(Auth, "SCRAM: the server's nonce doesn't extend ours");
        }
        let salt = B64.decode(s).map_err(|_| err!(Auth, "SCRAM: bad salt"))?;
        let iterations = i
            .parse::<u32>()
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(|| err!(Auth, "SCRAM: bad iteration count '{i}'"))?;
        if iterations.get() > 1_000_000 {
            bail_kind!(Auth, "SCRAM: iteration count {i} is unreasonably high");
        }
        let without_proof = format!("c=biws,r={r}");
        let auth_message = format!("{},{server_first},{without_proof}", self.client_first_bare);
        let keys = Keys::derive(self.mechanism, &self.password, &salt, iterations);
        let (hmac_alg, _, _) = self.mechanism.algorithms();
        let stored = hmac::Key::new(hmac_alg, &keys.stored_key);
        let signature = hmac::sign(&stored, auth_message.as_bytes());
        let proof: Vec<u8> = keys
            .client_key
            .iter()
            .zip(signature.as_ref())
            .map(|(a, b)| a ^ b)
            .collect();
        let server_key = hmac::Key::new(hmac_alg, &keys.server_key);
        self.server_signature = Some(
            hmac::sign(&server_key, auth_message.as_bytes())
                .as_ref()
                .to_vec(),
        );
        Ok(format!("{without_proof},p={}", B64.encode(proof)).into_bytes())
    }

    /// Check the server's final message (`v=signature`): it knows the password too.
    pub fn verify(&self, server_final: &[u8]) -> Result<()> {
        let text = String::from_utf8_lossy(server_final);
        if let Some(e) = text.strip_prefix("e=") {
            bail_kind!(Auth, "SCRAM: the server refused: {e}");
        }
        let got = text
            .strip_prefix("v=")
            .and_then(|v| B64.decode(v).ok())
            .ok_or_else(|| err!(Auth, "SCRAM: malformed server final message"))?;
        if Some(&got) != self.server_signature.as_ref() {
            bail_kind!(
                Auth,
                "SCRAM: the server's signature doesn't match (wrong server?)"
            );
        }
        Ok(())
    }
}

/// SaltedPassword-derived keys.
pub struct Keys {
    pub client_key: Vec<u8>,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

impl Keys {
    pub fn derive(m: Mechanism, password: &str, salt: &[u8], iterations: NonZeroU32) -> Self {
        let (hmac_alg, pbkdf2_alg, digest_alg) = m.algorithms();
        let mut salted = vec![0u8; digest_alg.output_len()];
        pbkdf2::derive(
            pbkdf2_alg,
            iterations,
            salt,
            password.as_bytes(),
            &mut salted,
        );
        let key = hmac::Key::new(hmac_alg, &salted);
        let client_key = hmac::sign(&key, b"Client Key").as_ref().to_vec();
        Keys {
            stored_key: digest::digest(digest_alg, &client_key).as_ref().to_vec(),
            server_key: hmac::sign(&key, b"Server Key").as_ref().to_vec(),
            client_key,
        }
    }
}

/// The server's side, for the mock broker: checks the client's proof.
pub struct ScramServer {
    mechanism: Mechanism,
    keys: Keys,
    salt: Vec<u8>,
    iterations: u32,
    user: String,
    client_first_bare: String,
    server_first: String,
}

impl ScramServer {
    pub fn new(m: Mechanism, user: &str, password: &str) -> Self {
        let salt = b"mock-salt".to_vec();
        let iterations = 4096;
        ScramServer {
            mechanism: m,
            keys: Keys::derive(m, password, &salt, NonZeroU32::new(iterations).unwrap()),
            salt,
            iterations,
            user: user.to_string(),
            client_first_bare: String::new(),
            server_first: String::new(),
        }
    }

    pub fn first(&mut self, client_first: &[u8]) -> Result<Vec<u8>> {
        let text = String::from_utf8_lossy(client_first);
        let bare = text
            .strip_prefix("n,,")
            .ok_or_else(|| err!(Auth, "SCRAM: unexpected GS2 header"))?;
        let user = bare
            .split(',')
            .find_map(|kv| kv.strip_prefix("n="))
            .unwrap_or_default();
        let nonce = bare
            .split(',')
            .find_map(|kv| kv.strip_prefix("r="))
            .unwrap_or_default();
        if user != escape(&self.user) {
            bail_kind!(Auth, "SCRAM: unknown user");
        }
        self.client_first_bare = bare.to_string();
        self.server_first = format!(
            "r={nonce}srv,s={},i={}",
            B64.encode(&self.salt),
            self.iterations
        );
        Ok(self.server_first.clone().into_bytes())
    }

    pub fn last(&self, client_final: &[u8]) -> Result<Vec<u8>> {
        let text = String::from_utf8_lossy(client_final);
        let (without_proof, proof) = text
            .rsplit_once(",p=")
            .ok_or_else(|| err!(Auth, "SCRAM: no proof"))?;
        let proof = B64
            .decode(proof)
            .map_err(|_| err!(Auth, "SCRAM: bad proof"))?;
        let auth_message = format!(
            "{},{},{without_proof}",
            self.client_first_bare, self.server_first
        );
        let (hmac_alg, _, digest_alg) = self.mechanism.algorithms();
        let signature = hmac::sign(
            &hmac::Key::new(hmac_alg, &self.keys.stored_key),
            auth_message.as_bytes(),
        );
        let client_key: Vec<u8> = proof
            .iter()
            .zip(signature.as_ref())
            .map(|(a, b)| a ^ b)
            .collect();
        if digest::digest(digest_alg, &client_key).as_ref() != self.keys.stored_key.as_slice() {
            bail_kind!(Auth, "SCRAM: wrong password");
        }
        let server = hmac::sign(
            &hmac::Key::new(hmac_alg, &self.keys.server_key),
            auth_message.as_bytes(),
        );
        Ok(format!("v={}", B64.encode(server.as_ref())).into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 7677, section 3.
    #[test]
    fn scram_sha256_rfc7677_vector() {
        let mut c = ScramClient::new(
            Mechanism::ScramSha256,
            "user",
            "pencil",
            "rOprNGfwEbeRWgbNEkqO".into(),
        );
        assert_eq!(c.first(), b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let server_first = b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let last = c.respond(server_first).unwrap();
        assert_eq!(
            String::from_utf8(last).unwrap(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        c.verify(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
        assert!(c.verify(b"v=AAAA").is_err());
    }

    #[test]
    fn client_and_server_agree() {
        for m in [Mechanism::ScramSha256, Mechanism::ScramSha512] {
            let mut server = ScramServer::new(m, "app", "s3cret");
            let mut client = ScramClient::new(m, "app", "s3cret", nonce().unwrap());
            let first = server.first(&client.first()).unwrap();
            let last = client.respond(&first).unwrap();
            client.verify(&server.last(&last).unwrap()).unwrap();

            let mut wrong = ScramClient::new(m, "app", "nope", nonce().unwrap());
            let mut server = ScramServer::new(m, "app", "s3cret");
            let first = server.first(&wrong.first()).unwrap();
            assert!(server.last(&wrong.respond(&first).unwrap()).is_err());
        }
    }

    #[test]
    fn plain_and_names() {
        assert_eq!(plain("u", "p"), b"\0u\0p");
        assert_eq!(
            Mechanism::parse("scram-sha-512"),
            Some(Mechanism::ScramSha512)
        );
        assert_eq!(escape("a=b,c"), "a=3Db=2Cc");
    }
}
