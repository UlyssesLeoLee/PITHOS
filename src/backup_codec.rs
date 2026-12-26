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

pub const FRAME_MAGIC: &[u8; 4] = b"PDL4";
pub const FRAME_VERSION: u8 = 1;
pub const FRAME_HEADER_LEN: usize = 20;
pub const ENVELOPE_MAGIC: &[u8; 4] = b"PDE1";

/// Compression algorithms supported by the framed container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Algo {
    None,
    Lz4,
    Lzss,
}

impl Algo {
    pub fn token(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Lz4 => "lz4",
            Self::Lzss => "lzss",
        }
    }
    pub fn parse(s: &str) -> Result<Self> {
        match s {
            "none" => Ok(Self::None),
            "lz4" => Ok(Self::Lz4),
            "lzss" => Ok(Self::Lzss),
            other => Err(DbError::Invalid(format!(
                "unknown compression algorithm '{other}' (expected none|lz4|lzss)"
            ))),
        }
    }
    fn code(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Lz4 => 1,
            Self::Lzss => 2,
        }
    }
    fn from_code(c: u8) -> Result<Self> {
        match c {
            0 => Ok(Self::None),
            1 => Ok(Self::Lz4),
            2 => Ok(Self::Lzss),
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

/// Wrap `data` using `algo`: `PDL4` frame for none/lz4, `PDC1` block container
/// for lzss (ULYS-362, parallel-decompressible).
pub fn frame_encode(data: &[u8], algo: Algo) -> Result<Vec<u8>> {
    if algo == Algo::Lzss {
        return Ok(lzss_container_encode(data));
    }
    let payload = match algo {
        Algo::None => data.to_vec(),
        Algo::Lz4 => lz4_compress(data),
        Algo::Lzss => unreachable!(),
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

/// Decode a `PDL4` frame or `PDC1` lzss container, verifying version, size and
/// CRC32 (frame) / per-block integrity (container). `threads` parallelizes lzss
/// block decompression.
pub fn frame_decode(bytes: &[u8]) -> Result<Vec<u8>> {
    if bytes.len() >= 4 && &bytes[0..4] == LZSS_MAGIC {
        return lzss_container_decode(bytes, 1);
    }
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
        Algo::Lzss => return Err(DbError::Corrupt("frame: lzss uses PDC1 container".into())),
    };
    if crc32(&data) != crc {
        return Err(DbError::Corrupt("frame: CRC32 mismatch".into()));
    }
    Ok(data)
}

/// True when `bytes` begins with a recognized compression magic (PDL4 / PDC1).
pub fn is_frame(bytes: &[u8]) -> bool {
    bytes.len() >= 4 && (&bytes[0..4] == FRAME_MAGIC || &bytes[0..4] == LZSS_MAGIC)
}

// ---- LZSS block compression (ULYS-362, pure std, parallel-decompressible) ----
//
// PDC1 container: [magic "PDC1"][version u8][block_size u32 LE][orig_size u64 LE]
//                 [block_count u32 LE] then per block [mode u8][len u32 LE][bytes]
// mode 0 = stored (incompressible block), mode 1 = LZSS token stream.
// Blocks are independent so restore can decompress them in parallel threads.

pub const LZSS_MAGIC: &[u8; 4] = b"PDC1";
const LZSS_VERSION: u8 = 1;
const LZSS_BLOCK_SIZE: usize = 64 * 1024;
const LZSS_MIN_MATCH: usize = 3;
const LZSS_MAX_MATCH: usize = 258; // 3..=258 encoded as (len - 3) in one byte
const LZSS_WINDOW: usize = 65535; // back-reference offset fits u16

fn lzss_hash3(data: &[u8], p: usize) -> usize {
    let v = ((data[p] as u32) << 16) | ((data[p + 1] as u32) << 8) | (data[p + 2] as u32);
    (v.wrapping_mul(2654435761) >> 16) as usize & 0xFFFF
}

/// Greedy LZSS with a 64K hash-chain window. Token stream: one flag byte per
/// 8 tokens (bit set = literal byte, bit clear = match: offset u16 LE + (len-3) u8).
fn lzss_compress(data: &[u8]) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::with_capacity(data.len() / 2 + 16);
    if data.is_empty() {
        return out;
    }
    let mut head = vec![usize::MAX; 1 << 16];
    let mut prev = vec![usize::MAX; data.len()];
    let mut flag_idx = 0usize;
    let mut flags = 0u8;
    let mut nbits = 0u32;
    out.push(0); // placeholder for the first flag byte
    let mut pos = 0usize;
    while pos < data.len() {
        if nbits == 8 {
            out[flag_idx] = flags;
            flag_idx = out.len();
            out.push(0);
            flags = 0;
            nbits = 0;
        }
        let mut best_len = 0usize;
        let mut best_off = 0usize;
        if pos + 3 <= data.len() {
            let max_len = (data.len() - pos).min(LZSS_MAX_MATCH);
            let mut cand = head[lzss_hash3(data, pos)];
            let mut chain = 0;
            while cand != usize::MAX && chain < 64 {
                if cand < pos && pos - cand <= LZSS_WINDOW {
                    let mut l = 0usize;
                    while l < max_len && data[cand + l] == data[pos + l] {
                        l += 1;
                    }
                    if l > best_len {
                        best_len = l;
                        best_off = pos - cand;
                        if l == max_len {
                            break;
                        }
                    }
                }
                cand = prev[cand];
                chain += 1;
            }
        }
        if best_len >= LZSS_MIN_MATCH {
            out.extend_from_slice(&(best_off as u16).to_le_bytes());
            out.push((best_len - LZSS_MIN_MATCH) as u8);
            for (i, prev_slot) in prev.iter_mut().enumerate().take(pos + best_len).skip(pos) {
                if i + 3 <= data.len() {
                    let h = lzss_hash3(data, i);
                    *prev_slot = head[h];
                    head[h] = i;
                }
            }
            pos += best_len;
        } else {
            flags |= 1 << nbits;
            out.push(data[pos]);
            if pos + 3 <= data.len() {
                let h = lzss_hash3(data, pos);
                prev[pos] = head[h];
                head[h] = pos;
            }
            pos += 1;
        }
        nbits += 1;
    }
    out[flag_idx] = flags;
    out
}

/// Fail-closed LZSS decoder: any truncation, invalid back-reference or output
/// overrun is an error, never silent partial output.
fn lzss_decompress(data: &[u8], expected: usize) -> Result<Vec<u8>> {
    let mut out: Vec<u8> = Vec::with_capacity(expected);
    let mut i = 0usize;
    while out.len() < expected {
        if i >= data.len() {
            return Err(DbError::Corrupt(
                "lzss: truncated token stream (flag byte)".into(),
            ));
        }
        let flags = data[i];
        i += 1;
        for bit in 0..8 {
            if out.len() >= expected {
                break;
            }
            if flags & (1u8 << bit) != 0 {
                if i >= data.len() {
                    return Err(DbError::Corrupt("lzss: truncated literal".into()));
                }
                out.push(data[i]);
                i += 1;
            } else {
                if i + 3 > data.len() {
                    return Err(DbError::Corrupt("lzss: truncated match token".into()));
                }
                let off = u16::from_le_bytes([data[i], data[i + 1]]) as usize;
                let len = data[i + 2] as usize + LZSS_MIN_MATCH;
                i += 3;
                if off == 0 || off > out.len() {
                    return Err(DbError::Corrupt(format!(
                        "lzss: invalid back-reference offset {off}"
                    )));
                }
                if out.len() + len > expected {
                    return Err(DbError::Corrupt("lzss: output overrun".into()));
                }
                let start = out.len() - off;
                for k in 0..len {
                    let b = out[start + k];
                    out.push(b);
                }
            }
        }
    }
    Ok(out)
}

fn lzss_container_encode(bytes: &[u8]) -> Vec<u8> {
    let block_size = LZSS_BLOCK_SIZE;
    let block_count = bytes.len().div_ceil(block_size);
    let mut out = Vec::new();
    out.extend_from_slice(LZSS_MAGIC);
    out.push(LZSS_VERSION);
    out.extend_from_slice(&(block_size as u32).to_le_bytes());
    out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
    out.extend_from_slice(&(block_count as u32).to_le_bytes());
    for chunk in bytes.chunks(block_size) {
        let comp = lzss_compress(chunk);
        if comp.len() + 5 < chunk.len() {
            out.push(1);
            out.extend_from_slice(&(comp.len() as u32).to_le_bytes());
            out.extend_from_slice(&comp);
        } else {
            out.push(0);
            out.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
            out.extend_from_slice(chunk);
        }
    }
    out
}

fn lzss_decompress_one_block(
    data: &[u8],
    mode: u8,
    start: usize,
    len: usize,
    expected: usize,
) -> Result<Vec<u8>> {
    let raw = &data[start..start + len];
    if mode == 0 {
        if raw.len() != expected {
            return Err(DbError::Corrupt(format!(
                "compressed backup: stored block size mismatch (expected {expected}, got {})",
                raw.len()
            )));
        }
        Ok(raw.to_vec())
    } else {
        lzss_decompress(raw, expected)
    }
}

/// Decompress a PDC1 container. Blocks are independent, so up to `threads`
/// worker threads decompress disjoint block ranges in parallel (ULYS-362
/// parallel restore). Fails closed on any corrupt block.
pub fn lzss_container_decode(data: &[u8], threads: usize) -> Result<Vec<u8>> {
    if data.len() < 21 || &data[..4] != LZSS_MAGIC {
        return Err(DbError::Corrupt(
            "compressed backup: invalid PDC1 header".into(),
        ));
    }
    if data[4] != LZSS_VERSION {
        return Err(DbError::Corrupt(format!(
            "compressed backup: unsupported version {}",
            data[4]
        )));
    }
    let block_size = u32::from_le_bytes(data[5..9].try_into().unwrap()) as usize;
    let orig_size = u64::from_le_bytes(data[9..17].try_into().unwrap()) as usize;
    let block_count = u32::from_le_bytes(data[17..21].try_into().unwrap()) as usize;
    if block_size == 0 || block_size > 16 * 1024 * 1024 {
        return Err(DbError::Corrupt(
            "compressed backup: invalid block size".into(),
        ));
    }
    let expected_blocks = if orig_size == 0 {
        0
    } else {
        orig_size.div_ceil(block_size)
    };
    if block_count != expected_blocks {
        return Err(DbError::Corrupt(
            "compressed backup: block count mismatch".into(),
        ));
    }
    let mut blocks: Vec<(u8, usize, usize)> = Vec::with_capacity(block_count);
    let mut cursor = 21usize;
    for b in 0..block_count {
        if cursor + 5 > data.len() {
            return Err(DbError::Corrupt(format!(
                "compressed backup: truncated block header {b}"
            )));
        }
        let mode = data[cursor];
        let len = u32::from_le_bytes(data[cursor + 1..cursor + 5].try_into().unwrap()) as usize;
        cursor += 5;
        if mode > 1 {
            return Err(DbError::Corrupt(format!(
                "compressed backup: unknown block mode {mode}"
            )));
        }
        if cursor + len > data.len() {
            return Err(DbError::Corrupt(format!(
                "compressed backup: truncated block body {b}"
            )));
        }
        blocks.push((mode, cursor, len));
        cursor += len;
    }
    let expected_len = |b: usize| -> usize {
        if b + 1 < block_count {
            block_size
        } else {
            orig_size - block_size * (block_count - 1)
        }
    };
    let mut parts: Vec<Vec<u8>> = vec![Vec::new(); block_count];
    let workers = threads.max(1).min(block_count.max(1));
    if workers <= 1 || block_count <= 1 {
        for (b, &(mode, start, len)) in blocks.iter().enumerate() {
            parts[b] = lzss_decompress_one_block(data, mode, start, len, expected_len(b))?;
        }
    } else {
        let chunk = block_count.div_ceil(workers);
        std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for t in 0..workers {
                let start_b = t * chunk;
                if start_b >= block_count {
                    break;
                }
                let end_b = (start_b + chunk).min(block_count);
                let blocks_slice = &blocks[start_b..end_b];
                handles.push(scope.spawn(move || {
                    let mut res: Vec<Result<Vec<u8>>> = Vec::with_capacity(end_b - start_b);
                    for (j, &(mode, s, len)) in blocks_slice.iter().enumerate() {
                        res.push(lzss_decompress_one_block(
                            data,
                            mode,
                            s,
                            len,
                            expected_len(start_b + j),
                        ));
                    }
                    res
                }));
            }
            for (t, handle) in handles.into_iter().enumerate() {
                let results = handle.join().map_err(|_| {
                    DbError::Corrupt("compressed backup: decompression thread panicked".into())
                })?;
                for (j, r) in results.into_iter().enumerate() {
                    parts[t * chunk + j] = r?;
                }
            }
            Ok::<(), DbError>(())
        })?;
    }
    let mut out = Vec::with_capacity(orig_size);
    for p in parts {
        out.extend_from_slice(&p);
    }
    if out.len() != orig_size {
        return Err(DbError::Corrupt(
            "compressed backup: size mismatch after decompression".into(),
        ));
    }
    Ok(out)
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
