//! Backup codec for P5.7 (ULYS-362): LZ4 block compression, a framed
//! container with integrity checksum, and binary serialization of KMS
//! envelopes. Pure-std, no crates.io dependencies (project convention).
//!
//! Frame layout (`PDC1`, little-endian):
//! ```text
//! magic[4]="PDC1" version[1]=1 algo[1] level[1] reserved[1]=0
//! orig_size[8] crc32[4] payload[orig_size or compressed]
//! ```
//! `crc32` always covers the *uncompressed* payload so a restore can verify
//! end-to-end integrity regardless of the compression algorithm.
//!
//! The LZ4 implementation follows the public LZ4 block format specification
//! (token byte, literal-length extension bytes, 2-byte little-endian match
//! offset, match-length extension bytes). It is interoperable with reference
//! LZ4 block decoders; the compressor is a simple greedy hash-chain matcher
//! (speed over ratio, like `lz4 fast`).

use crate::error::DbError;
use crate::kms::{Envelope, EnvelopeHeader, ENVELOPE_VERSION, NONCE_LEN, TAG_LEN};
use std::result::Result as StdResult;
use std::sync::OnceLock;

type Result<T> = StdResult<T, DbError>;

pub const FRAME_MAGIC: &[u8; 4] = b"PDC1";
pub const FRAME_VERSION: u8 = 1;
pub const FRAME_HEADER_LEN: usize = 20;
pub const ENVELOPE_MAGIC: &[u8; 4] = b"PDE1";

/// Compression algorithms supported by the framed container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Algo {
    None,
    Lz4,
}

impl Algo {
    pub fn token(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Lz4 => "lz4",
        }
    }
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "none" => Ok(Self::None),
            "lz4" => Ok(Self::Lz4),
            other => Err(DbError::Invalid(format!(
                "unknown compression algorithm '{other}' (expected none|lz4)"
            ))),
        }
    }
    fn code(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Lz4 => 1,
        }
    }
    fn from_code(c: u8) -> Result<Self> {
        match c {
            0 => Ok(Self::None),
            1 => Ok(Self::Lz4),
            _ => Err(DbError::Corrupt(format!("unknown frame algo code {c}"))),
        }
    }
}

// ---- CRC32 (IEEE, table-driven; same polynomial as the WAL engine) ----

fn crc32_table() -> &'static [u32; 256] {
    static TABLE: OnceLock<[u32; 256]> = OnceLock::new();
    TABLE.get_or_init(|| {
        let mut t = [0u32; 256];
        for (i, entry) in t.iter_mut().enumerate() {
            let mut crc = i as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0xEDB8_8320
                } else {
                    crc >> 1
                };
            }
            *entry = crc;
        }
        t
    })
}

pub fn crc32(bytes: &[u8]) -> u32 {
    let table = crc32_table();
    let mut crc = !0u32;
    for &b in bytes {
        crc = table[((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
    }
    !crc
}

// ---- LZ4 block format ----

const LZ4_MIN_MATCH: usize = 4;
const LZ4_LAST_LITERALS: usize = 5;
const LZ4_MF_LIMIT: usize = 12; // last match must start >= 12 bytes before end
const LZ4_MAX_OFFSET: usize = 65535;
const LZ4_HASH_LOG: usize = 12;
const LZ4_HASH_SIZE: usize = 1 << LZ4_HASH_LOG;

fn lz4_hash(v: u32) -> usize {
    ((v.wrapping_mul(2654435761)) >> (32 - LZ4_HASH_LOG)) as usize
}

fn read_u32(data: &[u8], pos: usize) -> u32 {
    u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap())
}

/// Compress a block with the LZ4 block format (greedy matcher).
pub fn lz4_compress(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() / 2 + 16);
    let n = input.len();
    if n < LZ4_MF_LIMIT + 1 {
        emit_sequence(&mut out, input, 0, 0);
        return out;
    }
    let mut table = vec![0usize; LZ4_HASH_SIZE]; // stores position + 1 (0 = empty)
    let mut anchor = 0usize;
    let mut pos = 0usize;
    while pos + LZ4_MF_LIMIT <= n {
        let h = lz4_hash(read_u32(input, pos));
        let cand_plus = table[h];
        table[h] = pos + 1;
        if cand_plus != 0 {
            let cand = cand_plus - 1;
            let offset = pos - cand;
            if offset <= LZ4_MAX_OFFSET && read_u32(input, cand) == read_u32(input, pos) {
                // Extend the match, but never into the last 5 bytes.
                let mut ml = LZ4_MIN_MATCH;
                while pos + ml + LZ4_LAST_LITERALS < n && input[cand + ml] == input[pos + ml] {
                    ml += 1;
                }
                emit_sequence(&mut out, &input[anchor..pos], offset, ml);
                pos += ml;
                anchor = pos;
                continue;
            }
        }
        pos += 1;
    }
    emit_sequence(&mut out, &input[anchor..], 0, 0);
    out
}

/// Emit one LZ4 sequence: literals + optional match. `ml == 0` means
/// literals-only (final sequence).
fn emit_sequence(out: &mut Vec<u8>, literals: &[u8], offset: usize, ml: usize) {
    let ll = literals.len();
    let ll_nibble = ll.min(15);
    let ml_nibble = if ml == 0 {
        0
    } else {
        (ml - LZ4_MIN_MATCH).min(15)
    };
    out.push(((ll_nibble as u8) << 4) | ml_nibble as u8);
    if ll >= 15 {
        let mut rem = ll - 15;
        while rem >= 255 {
            out.push(255);
            rem -= 255;
        }
        out.push(rem as u8);
    }
    out.extend_from_slice(literals);
    if ml > 0 {
        out.extend_from_slice(&(offset as u16).to_le_bytes());
        let ml_extra = ml - LZ4_MIN_MATCH;
        if ml_extra >= 15 {
            let mut rem = ml_extra - 15;
            while rem >= 255 {
                out.push(255);
                rem -= 255;
            }
            out.push(rem as u8);
        }
    }
}

/// Decompress an LZ4 block. `expected_size` caps the output (anti zip-bomb);
/// the result must match it exactly.
pub fn lz4_decompress(input: &[u8], expected_size: usize) -> Result<Vec<u8>> {
    let mut out: Vec<u8> = Vec::with_capacity(expected_size.min(1 << 20));
    let mut pos = 0usize;
    let n = input.len();
    while pos < n {
        let token = input[pos];
        pos += 1;
        // Literal length.
        let mut ll = (token >> 4) as usize;
        if ll == 15 {
            loop {
                if pos >= n {
                    return Err(DbError::Corrupt("lz4: truncated literal length".into()));
                }
                let b = input[pos];
                pos += 1;
                ll = ll
                    .checked_add(b as usize)
                    .ok_or_else(|| DbError::Corrupt("lz4: literal length overflow".into()))?;
                if b != 255 {
                    break;
                }
            }
        }
        if ll > 0 {
            if pos + ll > n || out.len() + ll > expected_size {
                return Err(DbError::Corrupt("lz4: literals out of bounds".into()));
            }
            out.extend_from_slice(&input[pos..pos + ll]);
            pos += ll;
        }
        if pos == n {
            break; // final sequence: literals only
        }
        // Match.
        if pos + 2 > n {
            return Err(DbError::Corrupt("lz4: truncated match offset".into()));
        }
        let offset = u16::from_le_bytes(input[pos..pos + 2].try_into().unwrap()) as usize;
        pos += 2;
        if offset == 0 || offset > out.len() {
            return Err(DbError::Corrupt("lz4: invalid match offset".into()));
        }
        let mut ml = (token & 15) as usize;
        if ml == 15 {
            loop {
                if pos >= n {
                    return Err(DbError::Corrupt("lz4: truncated match length".into()));
                }
                let b = input[pos];
                pos += 1;
                ml = ml
                    .checked_add(b as usize)
                    .ok_or_else(|| DbError::Corrupt("lz4: match length overflow".into()))?;
                if b != 255 {
                    break;
                }
            }
        }
        ml += LZ4_MIN_MATCH;
        if out.len() + ml > expected_size {
            return Err(DbError::Corrupt("lz4: match exceeds expected size".into()));
        }
        let start = out.len() - offset;
        for i in 0..ml {
            let b = out[start + i]; // overlap-safe byte-by-byte copy
            out.push(b);
        }
    }
    if out.len() != expected_size {
        return Err(DbError::Corrupt(format!(
            "lz4: decompressed size {} != expected {}",
            out.len(),
            expected_size
        )));
    }
    Ok(out)
}

// ---- Framed container ----

/// Wrap `data` in a `PDC1` frame using `algo`.
pub fn frame_encode(data: &[u8], algo: Algo) -> Result<Vec<u8>> {
    let payload = match algo {
        Algo::None => data.to_vec(),
        Algo::Lz4 => lz4_compress(data),
    };
    let mut out = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    out.extend_from_slice(FRAME_MAGIC);
    out.push(FRAME_VERSION);
    out.push(algo.code());
    out.push(0); // level (reserved for future zstd levels)
    out.push(0); // reserved
    out.extend_from_slice(&(data.len() as u64).to_le_bytes());
    out.extend_from_slice(&crc32(data).to_le_bytes());
    out.extend_from_slice(&payload);
    Ok(out)
}

/// Decode a `PDC1` frame, verifying version, size and CRC32.
pub fn frame_decode(bytes: &[u8]) -> Result<Vec<u8>> {
    if bytes.len() < FRAME_HEADER_LEN {
        return Err(DbError::Corrupt("frame: truncated header".into()));
    }
    if &bytes[0..4] != FRAME_MAGIC {
        return Err(DbError::Corrupt("frame: bad magic".into()));
    }
    if bytes[4] != FRAME_VERSION {
        return Err(DbError::Corrupt(format!(
            "frame: unsupported version {}",
            bytes[4]
        )));
    }
    let algo = Algo::from_code(bytes[5])?;
    let orig_size = u64::from_le_bytes(bytes[8..16].try_into().unwrap()) as usize;
    let crc = u32::from_le_bytes(bytes[16..20].try_into().unwrap());
    let payload = &bytes[FRAME_HEADER_LEN..];
    let data = match algo {
        Algo::None => {
            if payload.len() != orig_size {
                return Err(DbError::Corrupt("frame: size mismatch".into()));
            }
            payload.to_vec()
        }
        Algo::Lz4 => lz4_decompress(payload, orig_size)?,
    };
    if crc32(&data) != crc {
        return Err(DbError::Corrupt("frame: CRC32 mismatch".into()));
    }
    Ok(data)
}

/// True when `bytes` begins with the frame magic.
pub fn is_frame(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && &bytes[0..4] == FRAME_MAGIC
}

// ---- Envelope serialization (`PDE1`) ----

/// Serialize a KMS envelope to a self-describing binary blob.
pub fn envelope_encode(env: &Envelope) -> Vec<u8> {
    let h = &env.header;
    let mut out = Vec::new();
    out.extend_from_slice(ENVELOPE_MAGIC);
    out.push(h.version);
    out.extend_from_slice(&(h.key_id.len() as u16).to_le_bytes());
    out.extend_from_slice(h.key_id.as_bytes());
    out.extend_from_slice(&h.nonce);
    out.extend_from_slice(&(h.aad.len() as u32).to_le_bytes());
    out.extend_from_slice(&h.aad);
    out.extend_from_slice(&h.tag);
    out.extend_from_slice(&(env.wrapped_dek.len() as u32).to_le_bytes());
    out.extend_from_slice(&env.wrapped_dek);
    out.extend_from_slice(&(env.ciphertext.len() as u64).to_le_bytes());
    out.extend_from_slice(&env.ciphertext);
    out
}

/// Parse a `PDE1` envelope blob. Fails closed on any truncation/overflow.
pub fn envelope_decode(bytes: &[u8]) -> Result<Envelope> {
    let corrupt = |m: &str| DbError::Corrupt(format!("envelope: {m}"));
    if bytes.len() < 7 || &bytes[0..4] != ENVELOPE_MAGIC {
        return Err(corrupt("bad magic or truncated"));
    }
    let version = bytes[4];
    if version != ENVELOPE_VERSION {
        return Err(corrupt(&format!("unsupported version {version}")));
    }
    let mut pos = 5usize;
    let take = |pos: &mut usize, n: usize| -> Result<Vec<u8>> {
        if *pos + n > bytes.len() {
            return Err(corrupt("truncated field"));
        }
        let v = bytes[*pos..*pos + n].to_vec();
        *pos += n;
        Ok(v)
    };
    let kl = u16::from_le_bytes(take(&mut pos, 2)?.try_into().unwrap()) as usize;
    let key_id = String::from_utf8(take(&mut pos, kl)?).map_err(|_| corrupt("key_id UTF-8"))?;
    let nonce: [u8; NONCE_LEN] = take(&mut pos, NONCE_LEN)?.try_into().unwrap();
    let al = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
    let aad = take(&mut pos, al)?;
    let tag: [u8; TAG_LEN] = take(&mut pos, TAG_LEN)?.try_into().unwrap();
    let wl = u32::from_le_bytes(take(&mut pos, 4)?.try_into().unwrap()) as usize;
    let wrapped_dek = take(&mut pos, wl)?;
    let cl = u64::from_le_bytes(take(&mut pos, 8)?.try_into().unwrap()) as usize;
    let ciphertext = take(&mut pos, cl)?;
    if pos != bytes.len() {
        return Err(corrupt("trailing bytes"));
    }
    Ok(Envelope {
        header: EnvelopeHeader {
            version,
            key_id,
            nonce,
            aad,
            tag,
        },
        wrapped_dek,
        ciphertext,
    })
}

/// True when `bytes` begins with the envelope magic.
pub fn is_envelope(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && &bytes[0..4] == ENVELOPE_MAGIC
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kms::{Aes256Gcm, StubKms};

    #[test]
    fn crc32_reference_vector() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn lz4_handcrafted_literals_only() {
        // token: 5 literals, no match.
        let block = [0x50, b'a', b'b', b'c', b'd', b'e'];
        assert_eq!(lz4_decompress(&block, 5).unwrap(), b"abcde");
    }

    #[test]
    fn lz4_handcrafted_with_match() {
        // 5 literals "abcde", offset 5, match length 4 -> "abcdeabcd".
        let block = [0x50, b'a', b'b', b'c', b'd', b'e', 0x05, 0x00];
        assert_eq!(lz4_decompress(&block, 9).unwrap(), b"abcdeabcd");
    }

    #[test]
    fn lz4_roundtrip_repetitive_compresses() {
        let data: Vec<u8> = b"polydb backup payload "
            .iter()
            .copied()
            .cycle()
            .take(200_000)
            .collect();
        let comp = lz4_compress(&data);
        assert!(
            comp.len() < data.len() / 10,
            "repetitive data should compress >10x, got {} -> {}",
            data.len(),
            comp.len()
        );
        assert_eq!(lz4_decompress(&comp, data.len()).unwrap(), data);
    }

    #[test]
    fn lz4_roundtrip_incompressible() {
        // Deterministic pseudo-random bytes (no two adjacent 4-byte windows equal).
        let data: Vec<u8> = (0..100_000u32)
            .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
            .collect();
        let comp = lz4_compress(&data);
        assert_eq!(lz4_decompress(&comp, data.len()).unwrap(), data);
    }

    #[test]
    fn lz4_roundtrip_edges() {
        for len in [0usize, 1, 4, 12, 13, 16, 17, 100, 65536, 70000] {
            let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let comp = lz4_compress(&data);
            assert_eq!(
                lz4_decompress(&comp, data.len()).unwrap(),
                data,
                "len {len}"
            );
        }
        // Long literal run (>15 + >255 extension bytes).
        let data: Vec<u8> = (0..1000u32).map(|i| (i % 256) as u8).collect();
        let comp = lz4_compress(&data);
        assert_eq!(lz4_decompress(&comp, data.len()).unwrap(), data);
        // Long match (>15 match-length extension).
        let data = vec![7u8; 100_000];
        let comp = lz4_compress(&data);
        assert_eq!(lz4_decompress(&comp, data.len()).unwrap(), data);
    }

    #[test]
    fn lz4_rejects_corruption() {
        // offset 0
        assert!(lz4_decompress(&[0x00, 0x00, 0x00], 4).is_err());
        // offset beyond output
        assert!(lz4_decompress(&[0x10, b'a', 0xFF, 0xFF], 5).is_err());
        // truncated literals
        assert!(lz4_decompress(&[0x50, b'a'], 5).is_err());
        // truncated match offset
        assert!(lz4_decompress(&[0x10, b'a', 0x01], 5).is_err());
        // size mismatch
        assert!(lz4_decompress(&[0x50, b'a', b'b', b'c', b'd', b'e'], 4).is_err());
        // truncated extension byte
        assert!(lz4_decompress(&[0xF0], 100).is_err());
    }

    #[test]
    fn frame_roundtrip_both_algos() {
        let data: Vec<u8> = b"the quick brown fox "
            .iter()
            .copied()
            .cycle()
            .take(50_000)
            .collect();
        for algo in [Algo::None, Algo::Lz4] {
            let framed = frame_encode(&data, algo).unwrap();
            assert!(is_frame(&framed));
            assert_eq!(frame_decode(&framed).unwrap(), data);
        }
        let empty = frame_encode(b"", Algo::Lz4).unwrap();
        assert_eq!(frame_decode(&empty).unwrap(), b"");
    }

    #[test]
    fn frame_rejects_corruption() {
        let data = b"hello world hello world hello world";
        let framed = frame_encode(data, Algo::Lz4).unwrap();
        assert!(frame_decode(&framed[..10]).is_err()); // truncated header
        let mut bad_magic = framed.clone();
        bad_magic[0] = b'X';
        assert!(frame_decode(&bad_magic).is_err());
        let mut bad_ver = framed.clone();
        bad_ver[4] = 99;
        assert!(frame_decode(&bad_ver).is_err());
        let mut bad_algo = framed.clone();
        bad_algo[5] = 42;
        assert!(frame_decode(&bad_algo).is_err());
        let mut bad_crc = framed.clone();
        let last = bad_crc.len() - 1;
        bad_crc[last] ^= 0xFF;
        assert!(frame_decode(&bad_crc).is_err());
        let mut bad_size = framed.clone();
        bad_size[8] ^= 0x01;
        assert!(frame_decode(&bad_size).is_err());
        assert!(frame_decode(b"raw wal bytes, not a frame").is_err());
    }

    #[test]
    fn envelope_roundtrip_and_tamper() {
        let kms = StubKms::new("test-key", [9u8; 32]);
        let enc = crate::kms::EnvelopeEncryption::new(kms.clone());
        let dek = [3u8; 32];
        let nonce = [1u8; 12];
        let env = enc
            .encrypt_with(&dek, &nonce, b"backup-1", b"secret payload")
            .unwrap();
        let blob = envelope_encode(&env);
        assert!(is_envelope(&blob));
        let parsed = envelope_decode(&blob).unwrap();
        assert_eq!(parsed.header.key_id, "test-key");
        let plain = crate::kms::EnvelopeEncryption::new(kms)
            .decrypt(&parsed)
            .unwrap();
        assert_eq!(plain, b"secret payload");
        // Tamper with ciphertext -> decode ok, GCM open must fail.
        let mut tampered = blob.clone();
        let last = tampered.len() - 1;
        tampered[last] ^= 0x01;
        let parsed = envelope_decode(&tampered).unwrap();
        assert!(
            crate::kms::EnvelopeEncryption::new(StubKms::new("test-key", [9u8; 32]))
                .decrypt(&parsed)
                .is_err()
        );
        // Truncation fails closed.
        assert!(envelope_decode(&blob[..blob.len() - 1]).is_err());
        assert!(envelope_decode(b"PDE1").is_err());
        let mut bad_magic = blob.clone();
        bad_magic[0] = b'X';
        assert!(envelope_decode(&bad_magic).is_err());
        // Sanity: the AES-GCM primitive itself roundtrips.
        let (ct, tag) = Aes256Gcm.seal(&dek, &nonce, b"aad", b"xyz").unwrap();
        assert_eq!(
            Aes256Gcm.open(&dek, &nonce, b"aad", &ct, &tag).unwrap(),
            b"xyz"
        );
    }

    #[test]
    fn algo_parse_tokens() {
        assert_eq!(Algo::parse("none").unwrap(), Algo::None);
        assert_eq!(Algo::parse("lz4").unwrap(), Algo::Lz4);
        assert!(Algo::parse("zstd").is_err());
        assert_eq!(Algo::Lz4.token(), "lz4");
    }
}
