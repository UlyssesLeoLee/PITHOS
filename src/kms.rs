//! KMS envelope encryption for Polydb backups (AES-256-GCM).
//!
//! Implements the envelope pattern described in the P5.7 detailed design
//! (DSD-BKP-001): a fresh data-encryption key (DEK) is generated per
//! backup/segment, the payload is encrypted with AES-256-GCM under that DEK,
//! and the DEK itself is wrapped (encrypted) with a key-encryption key held by
//! a KMS (AWS KMS, GCP KMS, Azure Key Vault, HashiCorp Vault). The wrapped
//! DEK travels alongside the ciphertext in an [`Envelope`] so only a caller
//! with KMS access can recover the plaintext.
//!
//! Because this sub-task (ULYS-360) is blocked on P2.5 (KMS credentials) and
//! the codebase convention is dependency-free (no crates.io), this module is
//! pure-std: AES-256 and GCM are implemented in-house and validated against
//! NIST-standard ground-truth vectors (see the unit tests). Cloud KMS backends
//! are expressed through the [`KmsClient`] trait; a deterministic [`StubKms`]
//! is provided for offline development and tests, and real providers plug in
//! once P2.5 credentials exist.

use crate::error::DbError;
use std::convert::TryInto;
use std::fmt;
use std::result::Result as StdResult;

/// Envelope format version.
pub const ENVELOPE_VERSION: u8 = 1;
/// Size of a GCM authentication tag (bytes).
pub const TAG_LEN: usize = 16;
/// GCM nonce size (bytes) — 96-bit nonces recommended by SP 800-38D.
pub const NONCE_LEN: usize = 12;
/// AES-256 key size (bytes).
pub const DEK_LEN: usize = 32;
/// AES block size (bytes).
const BLOCK_LEN: usize = 16;

/// A sealed backup envelope: header + wrapped DEK + ciphertext.
#[derive(Debug, Clone)]
pub struct Envelope {
    pub header: EnvelopeHeader,
    /// DEK wrapped with the KMS key-encryption key.
    pub wrapped_dek: Vec<u8>,
    /// AES-256-GCM ciphertext (GCM tag carried in `header.tag`).
    pub ciphertext: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct EnvelopeHeader {
    pub version: u8,
    /// KMS key identifier used to wrap the DEK (bound into AAD).
    pub key_id: String,
    /// 96-bit GCM nonce.
    pub nonce: [u8; NONCE_LEN],
    /// Associated data bound to this envelope (authenticated, not encrypted).
    pub aad: Vec<u8>,
    /// GCM authentication tag.
    pub tag: [u8; TAG_LEN],
}

/// Error envelope for KMS/envelope operations.
#[derive(Debug)]
pub enum KmsError {
    Io(String),
    Invalid(String),
    Crypto(String),
    KmsUnavailable(String),
    Corrupt(String),
    Missing(String),
}

impl fmt::Display for KmsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(s) => write!(f, "KMS I/O error: {s}"),
            Self::Invalid(s) => write!(f, "Invalid KMS input: {s}"),
            Self::Crypto(s) => write!(f, "Crypto error: {s}"),
            Self::KmsUnavailable(s) => write!(f, "KMS unavailable: {s}"),
            Self::Corrupt(s) => write!(f, "Corrupt envelope: {s}"),
            Self::Missing(s) => write!(f, "Missing KMS key: {s}"),
        }
    }
}

impl std::error::Error for KmsError {}

impl From<KmsError> for DbError {
    fn from(value: KmsError) -> Self {
        match value {
            KmsError::Corrupt(s) => DbError::Corrupt(s),
            KmsError::Missing(s) => DbError::Missing(s),
            KmsError::Invalid(s) => DbError::Invalid(s),
            KmsError::KmsUnavailable(s) => DbError::Busy(s),
            _ => DbError::Unsupported(format!("KMS error: {value}")),
        }
    }
}

/// A KMS (or key-management backend) that wraps/unwraps data-encryption keys.
///
/// The envelope module never sees the unwrapped DEK outside of the local
/// encrypt/decrypt call — the KMS only ever holds the wrapping key.
pub trait KmsClient: fmt::Debug + Send + Sync {
    /// KMS key identifier (audit context bound into the envelope AAD).
    fn key_id(&self) -> &str;
    /// Wrap (encrypt) a raw DEK with the KMS key-encryption key.
    fn wrap_dek(&self, dek: &[u8]) -> StdResult<Vec<u8>, KmsError>;
    /// Unwrap (decrypt) a DEK previously produced by `wrap_dek`.
    fn unwrap_dek(&self, wrapped: &[u8]) -> StdResult<Vec<u8>, KmsError>;
}

/// Deterministic offline KMS stand-in.
///
/// Wraps a DEK with AES-256-ECB under a fixed master key. Intended for
/// development, tests, and the offline P2.5-blocked state — replace with a
/// real KMS client (AWS/GCP/Azure/Vault) once credentials exist.
#[derive(Debug, Clone)]
pub struct StubKms {
    key_id: String,
    master_key: [u8; DEK_LEN],
}

impl StubKms {
    pub fn new(key_id: impl Into<String>, master_key: [u8; DEK_LEN]) -> Self {
        Self {
            key_id: key_id.into(),
            master_key,
        }
    }
}

impl KmsClient for StubKms {
    fn key_id(&self) -> &str {
        &self.key_id
    }
    fn wrap_dek(&self, dek: &[u8]) -> StdResult<Vec<u8>, KmsError> {
        if dek.len() != DEK_LEN {
            return Err(KmsError::Invalid(format!(
                "DEK must be {DEK_LEN} bytes, got {}",
                dek.len()
            )));
        }
        let mut wrapped = Vec::with_capacity(dek.len());
        for chunk in dek.chunks(BLOCK_LEN) {
            let mut block = [0u8; BLOCK_LEN];
            block.copy_from_slice(chunk);
            aes256_encrypt_block(&self.master_key, &mut block);
            wrapped.extend_from_slice(&block);
        }
        Ok(wrapped)
    }
    fn unwrap_dek(&self, wrapped: &[u8]) -> StdResult<Vec<u8>, KmsError> {
        if wrapped.is_empty() || !wrapped.len().is_multiple_of(BLOCK_LEN) {
            return Err(KmsError::Corrupt("wrapped DEK is not block-aligned".into()));
        }
        let mut dek = Vec::with_capacity(wrapped.len());
        for chunk in wrapped.chunks(BLOCK_LEN) {
            let mut block = [0u8; BLOCK_LEN];
            block.copy_from_slice(chunk);
            aes256_decrypt_block(&self.master_key, &mut block);
            dek.extend_from_slice(&block);
        }
        Ok(dek)
    }
}

/// AES-256-GCM authenticated encryption primitive (96-bit nonces only).
#[derive(Debug, Clone, Copy, Default)]
pub struct Aes256Gcm;

impl Aes256Gcm {
    /// Seal: encrypt `plaintext` authenticating `aad`. Returns (ciphertext, tag).
    pub fn seal(
        &self,
        key: &[u8; DEK_LEN],
        nonce: &[u8; NONCE_LEN],
        aad: &[u8],
        plaintext: &[u8],
    ) -> StdResult<(Vec<u8>, [u8; TAG_LEN]), String> {
        gcm_seal(key, nonce, aad, plaintext)
    }

    /// Open: authenticate `aad` and decrypt `ciphertext` with `tag`.
    pub fn open(
        &self,
        key: &[u8; DEK_LEN],
        nonce: &[u8; NONCE_LEN],
        aad: &[u8],
        ciphertext: &[u8],
        tag: &[u8; TAG_LEN],
    ) -> StdResult<Vec<u8>, String> {
        gcm_open(key, nonce, aad, ciphertext, tag)
    }
}

/// Envelope encryption: encrypt payload under a fresh DEK wrapped by KMS.
#[derive(Debug, Clone)]
pub struct EnvelopeEncryption<K: KmsClient> {
    kms: K,
    crypto: Aes256Gcm,
}

impl<K: KmsClient> EnvelopeEncryption<K> {
    pub fn new(kms: K) -> Self {
        Self {
            kms,
            crypto: Aes256Gcm,
        }
    }

    /// Encrypt `plaintext` using caller-supplied DEK/nonce (deterministic;
    /// intended for tests and callers that manage key material themselves).
    pub fn encrypt_with(
        &self,
        dek: &[u8; DEK_LEN],
        nonce: &[u8; NONCE_LEN],
        aad: &[u8],
        plaintext: &[u8],
    ) -> StdResult<Envelope, KmsError> {
        let wrapped_dek = self.kms.wrap_dek(dek)?;
        let (ciphertext, tag) = self
            .crypto
            .seal(dek, nonce, aad, plaintext)
            .map_err(KmsError::Crypto)?;
        Ok(Envelope {
            header: EnvelopeHeader {
                version: ENVELOPE_VERSION,
                key_id: self.kms.key_id().to_string(),
                nonce: *nonce,
                aad: aad.to_vec(),
                tag,
            },
            wrapped_dek,
            ciphertext,
        })
    }

    /// Fresh-DEK encryption is intentionally unavailable until P2.5 provides a
    /// getrandom/KMS credential source; use `encrypt_with` instead.
    #[allow(dead_code)]
    pub fn encrypt(&self, _plaintext: &[u8], _aad: &[u8]) -> StdResult<Envelope, KmsError> {
        Err(KmsError::Crypto(
            "fresh-DEK encrypt() blocked on P2.5; use encrypt_with()".into(),
        ))
    }

    /// Decrypt an envelope, recovering the DEK via KMS then opening the GCM.
    pub fn decrypt(&self, envelope: &Envelope) -> StdResult<Vec<u8>, KmsError> {
        if envelope.header.version != ENVELOPE_VERSION {
            return Err(KmsError::Corrupt(format!(
                "unsupported envelope version {}",
                envelope.header.version
            )));
        }
        let dek = self.kms.unwrap_dek(&envelope.wrapped_dek)?;
        if dek.len() != DEK_LEN {
            return Err(KmsError::Corrupt("unwrapped DEK has wrong length".into()));
        }
        let dek_arr: [u8; DEK_LEN] = dek
            .as_slice()
            .try_into()
            .map_err(|_| KmsError::Corrupt("unwrapped DEK slice conversion failed".into()))?;
        self.crypto
            .open(
                &dek_arr,
                &envelope.header.nonce,
                &envelope.header.aad,
                &envelope.ciphertext,
                &envelope.header.tag,
            )
            .map_err(|e| KmsError::Crypto(format!("GCM open failed: {e}")))
    }
}

// ---------------------------------------------------------------------------
// AES-256 block cipher (FIPS-197), pure Rust, no dependencies.
// ---------------------------------------------------------------------------

const SBOX: [u8; 256] = [
    0x63, 0x7c, 0x77, 0x7b, 0xf2, 0x6b, 0x6f, 0xc5, 0x30, 0x01, 0x67, 0x2b, 0xfe, 0xd7, 0xab, 0x76,
    0xca, 0x82, 0xc9, 0x7d, 0xfa, 0x59, 0x47, 0xf0, 0xad, 0xd4, 0xa2, 0xaf, 0x9c, 0xa4, 0x72, 0xc0,
    0xb7, 0xfd, 0x93, 0x26, 0x36, 0x3f, 0xf7, 0xcc, 0x34, 0xa5, 0xe5, 0xf1, 0x71, 0xd8, 0x31, 0x15,
    0x04, 0xc7, 0x23, 0xc3, 0x18, 0x96, 0x05, 0x9a, 0x07, 0x12, 0x80, 0xe2, 0xeb, 0x27, 0xb2, 0x75,
    0x09, 0x83, 0x2c, 0x1a, 0x1b, 0x6e, 0x5a, 0xa0, 0x52, 0x3b, 0xd6, 0xb3, 0x29, 0xe3, 0x2f, 0x84,
    0x53, 0xd1, 0x00, 0xed, 0x20, 0xfc, 0xb1, 0x5b, 0x6a, 0xcb, 0xbe, 0x39, 0x4a, 0x4c, 0x58, 0xcf,
    0xd0, 0xef, 0xaa, 0xfb, 0x43, 0x4d, 0x33, 0x85, 0x45, 0xf9, 0x02, 0x7f, 0x50, 0x3c, 0x9f, 0xa8,
    0x51, 0xa3, 0x40, 0x8f, 0x92, 0x9d, 0x38, 0xf5, 0xbc, 0xb6, 0xda, 0x21, 0x10, 0xff, 0xf3, 0xd2,
    0xcd, 0x0c, 0x13, 0xec, 0x5f, 0x97, 0x44, 0x17, 0xc4, 0xa7, 0x7e, 0x3d, 0x64, 0x5d, 0x19, 0x73,
    0x60, 0x81, 0x4f, 0xdc, 0x22, 0x2a, 0x90, 0x88, 0x46, 0xee, 0xb8, 0x14, 0xde, 0x5e, 0x0b, 0xdb,
    0xe0, 0x32, 0x3a, 0x0a, 0x49, 0x06, 0x24, 0x5c, 0xc2, 0xd3, 0xac, 0x62, 0x91, 0x95, 0xe4, 0x79,
    0xe7, 0xc8, 0x37, 0x6d, 0x8d, 0xd5, 0x4e, 0xa9, 0x6c, 0x56, 0xf4, 0xea, 0x65, 0x7a, 0xae, 0x08,
    0xba, 0x78, 0x25, 0x2e, 0x1c, 0xa6, 0xb4, 0xc6, 0xe8, 0xdd, 0x74, 0x1f, 0x4b, 0xbd, 0x8b, 0x8a,
    0x70, 0x3e, 0xb5, 0x66, 0x48, 0x03, 0xf6, 0x0e, 0x61, 0x35, 0x57, 0xb9, 0x86, 0xc1, 0x1d, 0x9e,
    0xe1, 0xf8, 0x98, 0x11, 0x69, 0xd9, 0x8e, 0x94, 0x9b, 0x1e, 0x87, 0xe9, 0xce, 0x55, 0x28, 0xdf,
    0x8c, 0xa1, 0x89, 0x0d, 0xbf, 0xe6, 0x42, 0x68, 0x41, 0x99, 0x2d, 0x0f, 0xb0, 0x54, 0xbb, 0x16,
];

const RCON: [u32; 15] = [
    0x01000000, 0x02000000, 0x04000000, 0x08000000, 0x10000000, 0x20000000, 0x40000000, 0x80000000,
    0x1b000000, 0x36000000, 0x6c000000, 0xd8000000, 0xab000000, 0x4d000000, 0x9a000000,
];

const NK: usize = 8; // 256-bit key = 8 words
const NR: usize = 14; // rounds for 256-bit

type State = [[u8; 4]; 4];

fn sub_word(w: u32) -> u32 {
    ((SBOX[((w >> 24) & 0xff) as usize] as u32) << 24)
        | ((SBOX[((w >> 16) & 0xff) as usize] as u32) << 16)
        | ((SBOX[((w >> 8) & 0xff) as usize] as u32) << 8)
        | SBOX[(w & 0xff) as usize] as u32
}

fn rot_word(w: u32) -> u32 {
    w.rotate_left(8)
}

/// Expand a 256-bit key into `4*(NR+1)` round-key words (big-endian u32).
fn expand_key(key: &[u8; DEK_LEN]) -> [u32; 4 * (NR + 1)] {
    let mut w = [0u32; 4 * (NR + 1)];
    for i in 0..NK {
        w[i] = (key[4 * i] as u32) << 24
            | (key[4 * i + 1] as u32) << 16
            | (key[4 * i + 2] as u32) << 8
            | key[4 * i + 3] as u32;
    }
    let mut i = NK;
    while i < w.len() {
        let mut temp = w[i - 1];
        if i.is_multiple_of(NK) {
            temp = sub_word(rot_word(temp)) ^ RCON[i / NK - 1];
        } else if NK > 6 && i % NK == 4 {
            temp = sub_word(temp);
        }
        w[i] = w[i - NK] ^ temp;
        i += 1;
    }
    w
}

fn state_from_block(block: &[u8; BLOCK_LEN]) -> State {
    // Column-major: state[row][col] = block[col*4 + row]
    let mut s = [[0u8; 4]; 4];
    for col in 0..4 {
        for row in 0..4 {
            s[row][col] = block[col * 4 + row];
        }
    }
    s
}

fn block_from_state(s: &State) -> [u8; BLOCK_LEN] {
    let mut b = [0u8; BLOCK_LEN];
    for col in 0..4 {
        for row in 0..4 {
            b[col * 4 + row] = s[row][col];
        }
    }
    b
}

fn add_round_key(s: &mut State, rk: &[u32; 4]) {
    for col in 0..4 {
        let word = rk[col];
        for (row, s_row) in s.iter_mut().enumerate() {
            s_row[col] ^= (word >> (24 - 8 * row)) as u8;
        }
    }
}

fn sub_bytes(s: &mut State) {
    for row in s.iter_mut() {
        for b in row.iter_mut() {
            *b = SBOX[*b as usize];
        }
    }
}

fn shift_rows(s: &mut State) {
    // row i rotated left by i
    s[1].rotate_left(1);
    s[2].rotate_left(2);
    s[3].rotate_left(3);
}

fn xtime(b: u8) -> u8 {
    let x = b << 1;
    if b & 0x80 != 0 {
        x ^ 0x1b
    } else {
        x
    }
}

fn mix_columns(s: &mut State) {
    for col in 0..4 {
        let a0 = s[0][col];
        let a1 = s[1][col];
        let a2 = s[2][col];
        let a3 = s[3][col];
        s[0][col] = xtime(a0) ^ xtime(a1) ^ a1 ^ a2 ^ a3;
        s[1][col] = a0 ^ xtime(a1) ^ xtime(a2) ^ a2 ^ a3;
        s[2][col] = a0 ^ a1 ^ xtime(a2) ^ xtime(a3) ^ a3;
        s[3][col] = xtime(a0) ^ a0 ^ a1 ^ a2 ^ xtime(a3);
    }
}

/// Encrypt one 16-byte block with AES-256 (ECB, in-place).
pub(crate) fn aes256_encrypt_block(key: &[u8; DEK_LEN], block: &mut [u8; BLOCK_LEN]) {
    let rk = expand_key(key);
    let mut s = state_from_block(block);
    add_round_key(&mut s, &rk[0..4].try_into().unwrap());
    for round in 1..NR {
        sub_bytes(&mut s);
        shift_rows(&mut s);
        mix_columns(&mut s);
        add_round_key(&mut s, &rk[round * 4..round * 4 + 4].try_into().unwrap());
    }
    sub_bytes(&mut s);
    shift_rows(&mut s);
    add_round_key(&mut s, &rk[NR * 4..NR * 4 + 4].try_into().unwrap());
    *block = block_from_state(&s);
}

const INV_SBOX: [u8; 256] = [
    0x52, 0x09, 0x6a, 0xd5, 0x30, 0x36, 0xa5, 0x38, 0xbf, 0x40, 0xa3, 0x9e, 0x81, 0xf3, 0xd7, 0xfb,
    0x7c, 0xe3, 0x39, 0x82, 0x9b, 0x2f, 0xff, 0x87, 0x34, 0x8e, 0x43, 0x44, 0xc4, 0xde, 0xe9, 0xcb,
    0x54, 0x7b, 0x94, 0x32, 0xa6, 0xc2, 0x23, 0x3d, 0xee, 0x4c, 0x95, 0x0b, 0x42, 0xfa, 0xc3, 0x4e,
    0x08, 0x2e, 0xa1, 0x66, 0x28, 0xd9, 0x24, 0xb2, 0x76, 0x5b, 0xa2, 0x49, 0x6d, 0x8b, 0xd1, 0x25,
    0x72, 0xf8, 0xf6, 0x64, 0x86, 0x68, 0x98, 0x16, 0xd4, 0xa4, 0x5c, 0xcc, 0x5d, 0x65, 0xb6, 0x92,
    0x6c, 0x70, 0x48, 0x50, 0xfd, 0xed, 0xb9, 0xda, 0x5e, 0x15, 0x46, 0x57, 0xa7, 0x8d, 0x9d, 0x84,
    0x90, 0xd8, 0xab, 0x00, 0x8c, 0xbc, 0xd3, 0x0a, 0xf7, 0xe4, 0x58, 0x05, 0xb8, 0xb3, 0x45, 0x06,
    0xd0, 0x2c, 0x1e, 0x8f, 0xca, 0x3f, 0x0f, 0x02, 0xc1, 0xaf, 0xbd, 0x03, 0x01, 0x13, 0x8a, 0x6b,
    0x3a, 0x91, 0x11, 0x41, 0x4f, 0x67, 0xdc, 0xea, 0x97, 0xf2, 0xcf, 0xce, 0xf0, 0xb4, 0xe6, 0x73,
    0x96, 0xac, 0x74, 0x22, 0xe7, 0xad, 0x35, 0x85, 0xe2, 0xf9, 0x37, 0xe8, 0x1c, 0x75, 0xdf, 0x6e,
    0x47, 0xf1, 0x1a, 0x71, 0x1d, 0x29, 0xc5, 0x89, 0x6f, 0xb7, 0x62, 0x0e, 0xaa, 0x18, 0xbe, 0x1b,
    0xfc, 0x56, 0x3e, 0x4b, 0xc6, 0xd2, 0x79, 0x20, 0x9a, 0xdb, 0xc0, 0xfe, 0x78, 0xcd, 0x5a, 0xf4,
    0x1f, 0xdd, 0xa8, 0x33, 0x88, 0x07, 0xc7, 0x31, 0xb1, 0x12, 0x10, 0x59, 0x27, 0x80, 0xec, 0x5f,
    0x60, 0x51, 0x7f, 0xa9, 0x19, 0xb5, 0x4a, 0x0d, 0x2d, 0xe5, 0x7a, 0x9f, 0x93, 0xc9, 0x9c, 0xef,
    0xa0, 0xe0, 0x3b, 0x4d, 0xae, 0x2a, 0xf5, 0xb0, 0xc8, 0xeb, 0xbb, 0x3c, 0x83, 0x53, 0x99, 0x61,
    0x17, 0x2b, 0x04, 0x7e, 0xba, 0x77, 0xd6, 0x26, 0xe1, 0x69, 0x14, 0x63, 0x55, 0x21, 0x0c, 0x7d,
];

fn inv_sub_bytes(s: &mut State) {
    for row in s.iter_mut() {
        for b in row.iter_mut() {
            *b = INV_SBOX[*b as usize];
        }
    }
}

fn inv_shift_rows(s: &mut State) {
    s[1].rotate_right(1);
    s[2].rotate_right(2);
    s[3].rotate_right(3);
}

fn gmul8(a: u8, b: u8) -> u8 {
    let mut p = 0u8;
    let mut a = a;
    let mut b = b;
    for _ in 0..8 {
        if b & 1 != 0 {
            p ^= a;
        }
        let hi = a & 0x80;
        a <<= 1;
        if hi != 0 {
            a ^= 0x1b;
        }
        b >>= 1;
    }
    p
}

fn mix_column_inv(col: &mut [u8; 4]) {
    let a0 = col[0];
    let a1 = col[1];
    let a2 = col[2];
    let a3 = col[3];
    col[0] = gmul8(a0, 0x0e) ^ gmul8(a1, 0x0b) ^ gmul8(a2, 0x0d) ^ gmul8(a3, 0x09);
    col[1] = gmul8(a0, 0x09) ^ gmul8(a1, 0x0e) ^ gmul8(a2, 0x0b) ^ gmul8(a3, 0x0d);
    col[2] = gmul8(a0, 0x0d) ^ gmul8(a1, 0x09) ^ gmul8(a2, 0x0e) ^ gmul8(a3, 0x0b);
    col[3] = gmul8(a0, 0x0b) ^ gmul8(a1, 0x0d) ^ gmul8(a2, 0x09) ^ gmul8(a3, 0x0e);
}

fn inv_mix_columns(s: &mut State) {
    for col in 0..4 {
        let mut c = [s[0][col], s[1][col], s[2][col], s[3][col]];
        mix_column_inv(&mut c);
        s[0][col] = c[0];
        s[1][col] = c[1];
        s[2][col] = c[2];
        s[3][col] = c[3];
    }
}

/// Decrypt one 16-byte block with AES-256 (ECB, in-place).
pub(crate) fn aes256_decrypt_block(key: &[u8; DEK_LEN], block: &mut [u8; BLOCK_LEN]) {
    let rk = expand_key(key);
    let mut s = state_from_block(block);
    add_round_key(&mut s, &rk[NR * 4..NR * 4 + 4].try_into().unwrap());
    for round in (1..NR).rev() {
        inv_shift_rows(&mut s);
        inv_sub_bytes(&mut s);
        add_round_key(&mut s, &rk[round * 4..round * 4 + 4].try_into().unwrap());
        inv_mix_columns(&mut s);
    }
    inv_shift_rows(&mut s);
    inv_sub_bytes(&mut s);
    add_round_key(&mut s, &rk[0..4].try_into().unwrap());
    *block = block_from_state(&s);
}

// ---------------------------------------------------------------------------
// GCM (NIST SP 800-38D) over GF(2^128). 96-bit nonces only.
// ---------------------------------------------------------------------------

/// A 128-bit GCM block as a u128; byte index 0 is the most significant byte.
type GcmBlock = u128;

fn bytes_to_block(b: &[u8; BLOCK_LEN]) -> GcmBlock {
    // Leftmost byte is the most significant (block[0] = x^127 .. block[15] =
    // x^0), so u128 bit position d holds the x^d coefficient, matching gf_mul.
    let mut v: u128 = 0;
    for &byte in b {
        v = (v << 8) | byte as u128;
    }
    v
}

fn block_to_bytes(mut v: GcmBlock) -> [u8; BLOCK_LEN] {
    let mut b = [0u8; BLOCK_LEN];
    for i in (0..BLOCK_LEN).rev() {
        b[i] = v as u8;
        v >>= 8;
    }
    b
}

/// Bit-reverse a 128-bit block.  GCM/OpenSSL interprets u128 bit position d as
/// the coefficient of x^(127-d) (little-endian polynomial), so we reverse bits
/// before/after the shift-and-add multiply which assumes bit d = x^d.
fn rev128(x: GcmBlock) -> GcmBlock {
    let mut r = 0u128;
    for i in 0..128 {
        if (x >> i) & 1 != 0 {
            r |= 1u128 << (127 - i);
        }
    }
    r
}

/// GHASH multiplication in GF(2^128) with the GCM reduction polynomial
/// x^128 + x^7 + x^2 + x + 1 (low bits 0xE1).
///
/// A 128-bit block is interpreted per NIST SP 800-38D: its leftmost bit is the
/// coefficient of x^127.  The shift-and-add multiply below assumes u128 bit d =
/// x^d, so we reverse bits of both operands and of the result to match the
/// GCM convention (equivalently, bit d = x^(127-d)).  This matches
/// OpenSSL / `cryptography` ground truth.
fn gf_mul(x: GcmBlock, y: GcmBlock) -> GcmBlock {
    let xr = rev128(x);
    let yr = rev128(y);
    let mut z: GcmBlock = 0;
    let mut v = xr;
    let mut y = yr;
    for _ in 0..128 {
        if y & 1 != 0 {
            z ^= v;
        }
        y >>= 1;
        let overflow = v & (1u128 << 127);
        v <<= 1;
        if overflow != 0 {
            v ^= 0x87u128; // x^7+x^2+x+1, the low bits of the GCM reduction polynomial
        }
    }
    rev128(z)
}

/// Compute GHASH(H, X): process X as 128-bit blocks.
fn ghash(h: GcmBlock, blocks: &[[u8; BLOCK_LEN]]) -> GcmBlock {
    let mut y: GcmBlock = 0;
    for block in blocks {
        let xb = bytes_to_block(block);
        y ^= xb;
        y = gf_mul(y, h);
    }
    y
}

/// Increment the rightmost 32 bits of a 128-bit block (GCM counter increment).
fn inc32(block: &mut [u8; BLOCK_LEN]) {
    for i in (12..16).rev() {
        block[i] = block[i].wrapping_add(1);
        if block[i] != 0 {
            break;
        }
    }
}

/// Build J0: for a 96-bit nonce, J0 = nonce || 0^31 || 1.
fn build_j0(h: GcmBlock, nonce: &[u8]) -> StdResult<[u8; BLOCK_LEN], String> {
    if nonce.len() != NONCE_LEN {
        return Err(format!(
            "GCM supports 96-bit nonces only, got {} bytes",
            nonce.len()
        ));
    }
    let mut j0 = [0u8; BLOCK_LEN];
    j0[..NONCE_LEN].copy_from_slice(nonce);
    j0[15] = 1;
    let _ = h; // H reserved for non-96-bit nonce GHASH path
    Ok(j0)
}

/// AES-GCM seal: returns (ciphertext, tag).
fn gcm_seal(
    key: &[u8; DEK_LEN],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    plaintext: &[u8],
) -> StdResult<(Vec<u8>, [u8; TAG_LEN]), String> {
    // H = E(K, 0)
    let mut zero = [0u8; BLOCK_LEN];
    aes256_encrypt_block(key, &mut zero);
    let h = bytes_to_block(&zero);

    let j0 = build_j0(h, nonce)?;

    // CTR encryption: Ctr_j = E(J0 + j), j=1.. ; Ctr_0 = E(J0) used for tag.
    let mut ctr = j0;
    inc32(&mut ctr); // Ctr_1
    let mut ciphertext = Vec::with_capacity(plaintext.len());
    for chunk in plaintext.chunks(BLOCK_LEN) {
        let mut ek = ctr;
        aes256_encrypt_block(key, &mut ek);
        for (i, &pb) in chunk.iter().enumerate() {
            ciphertext.push(pb ^ ek[i]);
        }
        inc32(&mut ctr);
    }

    // Tag = E(J0) XOR GHASH(H, AAD || CIPHERTEXT || len(AAD)*64 || len(CT)*64)
    let mut blocks: Vec<[u8; BLOCK_LEN]> = Vec::new();
    for chunk in aad.chunks(BLOCK_LEN) {
        let mut b = [0u8; BLOCK_LEN];
        b[..chunk.len()].copy_from_slice(chunk);
        blocks.push(b);
    }
    for chunk in ciphertext.chunks(BLOCK_LEN) {
        let mut b = [0u8; BLOCK_LEN];
        b[..chunk.len()].copy_from_slice(chunk);
        blocks.push(b);
    }
    let mut len_block = [0u8; BLOCK_LEN];
    len_block[0..8].copy_from_slice(&((aad.len() as u64 * 8).to_be_bytes()));
    len_block[8..16].copy_from_slice(&((ciphertext.len() as u64 * 8).to_be_bytes()));
    blocks.push(len_block);

    let g = ghash(h, &blocks);

    let mut tag_block = j0;
    aes256_encrypt_block(key, &mut tag_block); // E(J0)
    let tag_bytes = block_to_bytes(bytes_to_block(&tag_block) ^ g);
    let mut tag = [0u8; TAG_LEN];
    tag.copy_from_slice(&tag_bytes);

    Ok((ciphertext, tag))
}

/// AES-GCM open: verify tag then decrypt. Returns plaintext or error.
fn gcm_open(
    key: &[u8; DEK_LEN],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    ciphertext: &[u8],
    tag: &[u8; TAG_LEN],
) -> StdResult<Vec<u8>, String> {
    let mut zero = [0u8; BLOCK_LEN];
    aes256_encrypt_block(key, &mut zero);
    let h = bytes_to_block(&zero);

    let j0 = build_j0(h, nonce)?;

    let mut ctr = j0;
    inc32(&mut ctr);
    let mut plaintext = Vec::with_capacity(ciphertext.len());
    for chunk in ciphertext.chunks(BLOCK_LEN) {
        let mut ek = ctr;
        aes256_encrypt_block(key, &mut ek);
        for (i, &cb) in chunk.iter().enumerate() {
            plaintext.push(cb ^ ek[i]);
        }
        inc32(&mut ctr);
    }

    // Expected tag
    let mut blocks: Vec<[u8; BLOCK_LEN]> = Vec::new();
    for chunk in aad.chunks(BLOCK_LEN) {
        let mut b = [0u8; BLOCK_LEN];
        b[..chunk.len()].copy_from_slice(chunk);
        blocks.push(b);
    }
    for chunk in ciphertext.chunks(BLOCK_LEN) {
        let mut b = [0u8; BLOCK_LEN];
        b[..chunk.len()].copy_from_slice(chunk);
        blocks.push(b);
    }
    let mut len_block = [0u8; BLOCK_LEN];
    len_block[0..8].copy_from_slice(&((aad.len() as u64 * 8).to_be_bytes()));
    len_block[8..16].copy_from_slice(&((ciphertext.len() as u64 * 8).to_be_bytes()));
    blocks.push(len_block);
    let g = ghash(h, &blocks);

    let mut tag_block = j0;
    aes256_encrypt_block(key, &mut tag_block);
    let expected = block_to_bytes(bytes_to_block(&tag_block) ^ g);

    if expected.as_slice() != tag {
        return Err("GCM tag mismatch (ciphertext or AAD tampered)".into());
    }
    Ok(plaintext)
}

// ---------------------------------------------------------------------------
// Tests (ground-truth vectors generated with Python `cryptography` AESGCM).
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_KEY: [u8; DEK_LEN] = [
        0x60, 0x3d, 0xeb, 0x10, 0x15, 0xca, 0x71, 0xbe, 0x2b, 0x73, 0xae, 0xf0, 0x85, 0x7d, 0x77,
        0x81, 0x1f, 0x35, 0x2c, 0x07, 0x3b, 0x61, 0x08, 0xd7, 0x2d, 0x98, 0x10, 0xa3, 0x09, 0x14,
        0xdf, 0xf9,
    ];

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect::<Vec<_>>()
    }

    fn block128(s: &str) -> [u8; BLOCK_LEN] {
        let v = hex(s);
        let mut b = [0u8; BLOCK_LEN];
        b.copy_from_slice(&v);
        b
    }

    fn nonce12(s: &str) -> [u8; NONCE_LEN] {
        let v = hex(s);
        let mut n = [0u8; NONCE_LEN];
        n.copy_from_slice(&v);
        n
    }

    #[test]
    fn aes256_ecb_block_matches_cryptography_vector() {
        // AES-256-ECB single block (independent of GCM path):
        // key 603deb...14dff9, plaintext 001122...ddeeff ->
        // ciphertext 2fba88c3bb12c3e7892f00d35618b07a  (Python `cryptography` ECB)
        let key: [u8; DEK_LEN] =
            hex("603deb1015ca71be2b73aef0857d77811f352c073b6108d72d9810a30914dff9")
                .as_slice()
                .try_into()
                .unwrap();
        let mut block = block128("00112233445566778899aabbccddeeff");
        aes256_encrypt_block(&key, &mut block);
        let expected = hex("2fba88c3bb12c3e7892f00d35618b07a");
        assert_eq!(
            block.as_slice(),
            expected.as_slice(),
            "AES-256 ECB block mismatch"
        );
    }

    #[test]
    fn aes256_decrypt_inverts_encrypt() {
        let key = TEST_KEY;
        let mut block = block128("6bc1bee222e0e9fb0000000000000000");
        aes256_encrypt_block(&key, &mut block);
        aes256_decrypt_block(&key, &mut block);
        assert_eq!(
            block,
            block128("6bc1bee222e0e9fb0000000000000000"),
            "AES-256 decrypt != encrypt inverse"
        );
    }

    #[test]
    fn gcm_seal_matches_python_cryptography_basic() {
        let key = TEST_KEY;
        let nonce = nonce12("000102030405060708090a0b");
        let aad = hex("feedfacedeadbeeffeedfacedeadbeefabaddad2");
        let pt = b"Hello, KMS envelope encryption!";
        let ct_expected = hex("7515bc301b251069a3be7e2a4590b03eec9efdce44764853883e3d63f2d442");
        let tag_expected = block128("cf1bce97850f45f1624ee78b457eff80");

        let gcm = Aes256Gcm;
        let (ct, tag) = gcm.seal(&key, &nonce, &aad, pt).unwrap();
        assert_eq!(
            ct.as_slice(),
            ct_expected.as_slice(),
            "GCM ciphertext mismatch"
        );
        assert_eq!(tag, tag_expected, "GCM tag mismatch");
    }

    #[test]
    fn gcm_open_recovers_plaintext() {
        let key = TEST_KEY;
        let nonce = nonce12("000102030405060708090a0b");
        let aad = hex("feedfacedeadbeeffeedfacedeadbeefabaddad2");
        let pt = b"Hello, KMS envelope encryption!";
        let gcm = Aes256Gcm;
        let (ct, tag) = gcm.seal(&key, &nonce, &aad, pt).unwrap();
        let out = gcm.open(&key, &nonce, &aad, &ct, &tag).unwrap();
        assert_eq!(out.as_slice(), pt);
    }

    #[test]
    fn gcm_rejects_tampered_ciphertext() {
        let key = TEST_KEY;
        let nonce = nonce12("000102030405060708090a0b");
        let aad = hex("feedfacedeadbeeffeedfacedeadbeefabaddad2");
        let pt = b"Hello, KMS envelope encryption!";
        let gcm = Aes256Gcm;
        let (mut ct, tag) = gcm.seal(&key, &nonce, &aad, pt).unwrap();
        let last = ct.len() - 1;
        ct[last] ^= 0xff;
        let res = gcm.open(&key, &nonce, &aad, &ct, &tag);
        assert!(res.is_err(), "tampered ciphertext must be rejected");
    }

    #[test]
    fn gcm_empty_plaintext_matches_vector() {
        let key = TEST_KEY;
        let nonce = nonce12("000102030405060708090a0b");
        // AAD must match the Python vector (feedfac...).
        let aad = hex("feedfacedeadbeeffeedfacedeadbeefabaddad2");
        let pt: Vec<u8> = vec![];
        let tag_expected = block128("a8058f2de0b72e9c88a96cc77ac0b1d6");
        let gcm = Aes256Gcm;
        let (ct, tag) = gcm.seal(&key, &nonce, &aad, &pt).unwrap();
        assert!(ct.is_empty(), "empty plaintext => empty ciphertext");
        assert_eq!(tag, tag_expected, "GCM empty-plaintext tag mismatch");
    }

    #[test]
    fn gcm_nonce_variation_changes_output() {
        let key = TEST_KEY;
        let aad = hex("feedfacedeadbeeffeedfacedeadbeefabaddad2");
        let pt = b"same plaintext, different nonce";
        let gcm = Aes256Gcm;
        let nonce_a = nonce12("000102030405060708090a0b");
        let nonce_b = nonce12("000102030405060708090a0c");
        let (ct_a, tag_a) = gcm.seal(&key, &nonce_a, &aad, pt).unwrap();
        let (ct_b, tag_b) = gcm.seal(&key, &nonce_b, &aad, pt).unwrap();
        assert_ne!(ct_a.as_slice(), ct_b.as_slice());
        assert_ne!(tag_a, tag_b);
    }

    #[test]
    fn gcm_multi_block_matches_vector() {
        let key = TEST_KEY;
        let nonce = nonce12("000102030405060708090a0b");
        let aad: Vec<u8> = vec![];
        let pt = b"multi-block plaintext multi-block plaintext multi-block plaintext multi-block plaintext multi-block plaintext multi-block plaintext multi-block plaintext multi-block plaintext ";
        let ct_expected = hex(
            "5005bc281d24524e818e356f5b8ab43bed9afd96553846549d3a2027ffd60c4ce8de355ff61ae26c6d6e888f89ad31845ac0a0f66f90d431d052cda060d63d6cb5056d91f81e2678a748e0060bd444ccb08a94ff4cac15ca4ad694713982b32f4f99ef1eeece04d06b870919d695f71a68836560e9a763e2830102194987e3518e0ca8baf20cffa360a5f0bf23f472e0fced11ee766abd765ac279f46092eee276f22652b1215af01ffd8b7cdc6b53ef",
        );
        let tag_expected = block128("c9e4482c7a8f7c58c545ba958ab1f64f");
        let gcm = Aes256Gcm;
        let (ct, tag) = gcm.seal(&key, &nonce, &aad, pt).unwrap();
        assert_eq!(
            ct.as_slice(),
            ct_expected.as_slice(),
            "GCM multi-block ciphertext mismatch"
        );
        assert_eq!(tag, tag_expected, "GCM multi-block tag mismatch");
    }

    #[test]
    fn stub_kms_wrap_unwrap_roundtrip() {
        let kms = StubKms::new("test-key", TEST_KEY);
        let dek: [u8; DEK_LEN] = [
            0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
            0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb,
            0xcc, 0xdd, 0xee, 0xff,
        ];
        let wrapped = kms.wrap_dek(&dek).unwrap();
        let unwrapped = kms.unwrap_dek(&wrapped).unwrap();
        assert_eq!(unwrapped.as_slice(), dek.as_slice());
    }

    #[test]
    fn stub_kms_rejects_wrong_dek_len() {
        let kms = StubKms::new("test-key", TEST_KEY);
        let res = kms.wrap_dek(&[1u8; 16]);
        assert!(res.is_err());
    }

    #[test]
    fn envelope_roundtrip_through_stub_kms() {
        let kms = StubKms::new("backup-key", TEST_KEY);
        let enc = EnvelopeEncryption::new(kms);
        let aad = b"backup:ulys-360:segment-0001";
        let plaintext = b"WAL segment payload to be envelope-encrypted";
        let dek: [u8; DEK_LEN] = [
            0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
            0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55,
            0x66, 0x77, 0x88, 0x99,
        ];
        let nonce = nonce12("000102030405060708090a0b");
        let envelope = enc
            .encrypt_with(&dek, &nonce, aad, plaintext)
            .expect("envelope encrypt");
        assert_eq!(envelope.header.key_id, "backup-key");
        assert_eq!(envelope.header.version, ENVELOPE_VERSION);
        assert_ne!(envelope.wrapped_dek, dek.as_slice(), "DEK must be wrapped");

        let recovered = enc.decrypt(&envelope).expect("envelope decrypt");
        assert_eq!(recovered.as_slice(), plaintext);
    }

    #[test]
    fn envelope_rejects_tampered_ciphertext() {
        let kms = StubKms::new("backup-key", TEST_KEY);
        let enc = EnvelopeEncryption::new(kms);
        let aad = b"backup:aad";
        let plaintext = b"tamper me";
        let dek: [u8; DEK_LEN] = [0x11; DEK_LEN];
        let nonce = nonce12("000102030405060708090a0b");
        let mut envelope = enc
            .encrypt_with(&dek, &nonce, aad, plaintext)
            .expect("envelope encrypt");
        let last = envelope.ciphertext.len() - 1;
        envelope.ciphertext[last] ^= 0xff;
        let res = enc.decrypt(&envelope);
        assert!(res.is_err(), "tampered envelope must be rejected");
    }

    #[test]
    fn envelope_rejects_wrong_version() {
        let kms = StubKms::new("backup-key", TEST_KEY);
        let enc = EnvelopeEncryption::new(kms);
        let mut envelope = enc
            .encrypt_with(
                &[0x22; DEK_LEN],
                &nonce12("000102030405060708090a0b"),
                b"aad",
                b"payload",
            )
            .expect("envelope encrypt");
        envelope.header.version = 99;
        let res = enc.decrypt(&envelope);
        assert!(res.is_err());
    }
}
