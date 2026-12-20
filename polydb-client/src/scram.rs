//! SCRAM-SHA-256 client authentication (RFC 5802 / RFC 7677), without
//! channel binding. PostgreSQL's default password authentication since v14.

use base64::Engine;
use ring::rand::SecureRandom;
use ring::{digest, hmac, pbkdf2, rand};

use crate::error::{Error, Result};

const B64: base64::engine::general_purpose::GeneralPurpose =
    base64::engine::general_purpose::STANDARD;

/// One SCRAM conversation, driven by the startup loop in `connection.rs`.
pub(crate) struct Scram {
    client_first_bare: String,
    client_nonce: String,
    password: String,
    auth_message: String,
    server_signature: Vec<u8>,
}

impl Scram {
    /// Build the client-first message for `user`.
    pub(crate) fn new(user: &str, password: &str) -> Result<(Self, String)> {
        let rng = rand::SystemRandom::new();
        let mut nonce_bytes = [0u8; 18];
        rng.fill(&mut nonce_bytes)
            .map_err(|_| Error::Protocol("SCRAM nonce generation failed".into()))?;
        let client_nonce = B64.encode(nonce_bytes);
        // RFC 5802: '=' and ',' in the username are escaped.
        let escaped_user = user.replace('=', "=3D").replace(',', "=2C");
        let client_first_bare = format!("n={escaped_user},r={client_nonce}");
        let message = format!("n,,{client_first_bare}");
        Ok((
            Self {
                client_first_bare,
                client_nonce,
                password: password.to_string(),
                auth_message: String::new(),
                server_signature: Vec::new(),
            },
            message,
        ))
    }

    /// Process the server-first message; returns the client-final message.
    pub(crate) fn handle_server_first(&mut self, data: &[u8]) -> Result<String> {
        let server_first = std::str::from_utf8(data)
            .map_err(|_| Error::Protocol("SCRAM server-first is not UTF-8".into()))?;

        let mut combined_nonce = None;
        let mut salt_b64 = None;
        let mut iterations = None;
        for part in server_first.split(',') {
            if let Some(v) = part.strip_prefix("r=") {
                combined_nonce = Some(v.to_string());
            } else if let Some(v) = part.strip_prefix("s=") {
                salt_b64 = Some(v.to_string());
            } else if let Some(v) = part.strip_prefix("i=") {
                iterations =
                    Some(v.parse::<u32>().map_err(|_| {
                        Error::Protocol(format!("SCRAM invalid iteration count: {v}"))
                    })?);
            }
        }
        let combined_nonce = combined_nonce
            .ok_or_else(|| Error::Protocol("SCRAM server-first missing nonce".into()))?;
        let salt_b64 =
            salt_b64.ok_or_else(|| Error::Protocol("SCRAM server-first missing salt".into()))?;
        let iterations = iterations
            .ok_or_else(|| Error::Protocol("SCRAM server-first missing iterations".into()))?;
        if iterations == 0 {
            return Err(Error::Protocol("SCRAM iteration count is zero".into()));
        }
        if !combined_nonce.starts_with(&self.client_nonce) {
            return Err(Error::Protocol(
                "SCRAM server nonce does not extend client nonce".into(),
            ));
        }
        let salt = B64
            .decode(salt_b64.as_bytes())
            .map_err(|_| Error::Protocol("SCRAM salt is not valid base64".into()))?;

        let client_final_without_proof = format!("c=biws,r={combined_nonce}");
        self.auth_message = format!(
            "{},{},{}",
            self.client_first_bare, server_first, client_final_without_proof
        );

        let (proof, server_signature) = compute_proof(
            self.password.as_bytes(),
            &salt,
            iterations,
            self.auth_message.as_bytes(),
        );
        self.server_signature = server_signature;
        Ok(format!("{client_final_without_proof},p={proof}"))
    }

    /// Verify the server-final message's signature.
    pub(crate) fn verify_server_final(&self, data: &[u8]) -> Result<()> {
        let server_final = std::str::from_utf8(data)
            .map_err(|_| Error::Protocol("SCRAM server-final is not UTF-8".into()))?;
        if let Some(err) = server_final.strip_prefix("e=") {
            return Err(Error::Protocol(format!("SCRAM server error: {err}")));
        }
        let sig_b64 = server_final
            .strip_prefix("v=")
            .ok_or_else(|| Error::Protocol("SCRAM server-final missing verifier".into()))?;
        let sig = B64
            .decode(sig_b64.as_bytes())
            .map_err(|_| Error::Protocol("SCRAM verifier is not valid base64".into()))?;
        if !constant_time_eq(&sig, &self.server_signature) {
            return Err(Error::Protocol("SCRAM server signature mismatch".into()));
        }
        Ok(())
    }
}

/// Length-checked XOR-accumulate comparison (no early exit on mismatch).
fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// SaltedPassword / ClientProof / ServerSignature per RFC 5802.
fn compute_proof(
    password: &[u8],
    salt: &[u8],
    iterations: u32,
    auth_message: &[u8],
) -> (String, Vec<u8>) {
    let mut salted_password = [0u8; digest::SHA256_OUTPUT_LEN];
    pbkdf2::derive(
        pbkdf2::PBKDF2_HMAC_SHA256,
        std::num::NonZeroU32::new(iterations).unwrap(),
        salt,
        password,
        &mut salted_password,
    );
    let salted_key = hmac::Key::new(hmac::HMAC_SHA256, &salted_password);
    let client_key = hmac::sign(&salted_key, b"Client Key");
    let stored_key = digest::digest(&digest::SHA256, client_key.as_ref());
    let stored_key = hmac::Key::new(hmac::HMAC_SHA256, stored_key.as_ref());
    let client_signature = hmac::sign(&stored_key, auth_message);
    let proof: Vec<u8> = client_key
        .as_ref()
        .iter()
        .zip(client_signature.as_ref())
        .map(|(a, b)| a ^ b)
        .collect();
    let server_key = hmac::sign(&salted_key, b"Server Key");
    let server_key = hmac::Key::new(hmac::HMAC_SHA256, server_key.as_ref());
    let server_signature = hmac::sign(&server_key, auth_message);
    (B64.encode(proof), server_signature.as_ref().to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 7677 section 3: full SCRAM-SHA-256 exchange with fixed nonces.
    #[test]
    fn rfc7677_vectors() {
        let client_first_bare = "n=user,r=rOprNGfwEbeRWgbNEkqO";
        let server_first =
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let client_final_without_proof =
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
        let auth_message =
            format!("{client_first_bare},{server_first},{client_final_without_proof}");
        let salt = B64.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let (proof, server_signature) =
            compute_proof(b"pencil", &salt, 4096, auth_message.as_bytes());
        assert_eq!(proof, "dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=");
        assert_eq!(
            B64.encode(&server_signature),
            "6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
        );
    }

    #[test]
    fn username_escaping() {
        let (scram, message) = Scram::new("a=b,c", "pw").unwrap();
        assert!(message.starts_with("n,,n=a=3Db=2Cc,r="));
        assert!(scram.client_first_bare.starts_with("n=a=3Db=2Cc,r="));
    }

    #[test]
    fn rejects_foreign_nonce() {
        let (mut scram, _) = Scram::new("user", "pw").unwrap();
        let bogus = "r=AAAAAAAAAAAAAAAAAAAAAAAAAA,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        assert!(scram.handle_server_first(bogus.as_bytes()).is_err());
    }
}
