//! polydb-backup — P5.7 backup / cloud storage / PITR CLI (ULYS-357/359/360/361/362).
//!
//! Pure standard library (no crates.io dependencies). Backups are immutable
//! snapshots of a WAL stream plus a manifest; restore is fail-closed: any
//! checksum/size/format mismatch aborts before the target is written.
//!
//! Layout (fs root or S3 key prefix `<backup-dir>`):
//! ```text
//! <backup-dir>/<id>/manifest      key=value metadata
//! <backup-dir>/<id>/wal.bin       raw WAL | PDL4 frame (lz4) | PDC1 container (lzss) | PDE1 envelope
//! <backup-dir>/<id>/sha256.txt    sha256 of the *raw* WAL
//! <backup-dir>/<stream>/wal.bin   continuously shipped WAL bytes
//! <backup-dir>/<stream>/index     ship index: ts=<unix> start=<off> end=<off>
//! <backup-dir>/.state/...         failure counters for `metrics`
//! ```
//!
//! Commands:
//! ```text
//! create <wal> <backup-dir> [--compress none|lz4|lzss] [--encrypt --kms-key-file F
//!        --key-id ID] [--now RFC3339]
//! list <backup-dir>
//! verify <backup-dir> <id> [--kms-key-file F]
//! verify-all <backup-dir> [--kms-key-file F]
//! restore <backup-dir> <id> <target> [--parallel N] [--kms-key-file F]
//! delete <backup-dir> <id>
//! ship <wal> <backup-dir> <stream> [--now RFC3339]
//! replay <backup-dir> <stream> <target> [--to-offset N | --to-timestamp T]
//! retention <backup-dir> [--keep-last N] [--keep-within-days D] [--gfs]
//!        [--dry-run] [--now RFC3339]   (alias: retain)
//! schedule <wal> <backup-dir> <stream> [--interval-secs N | --cron "m h dom mon dow"]
//!        [--duration-secs S] [--max-runs K] [--base-every C] [--lag-alert-bytes B]
//! metrics <backup-dir> [--wal <path>]
//! ```
//! Cloud flags (all commands): `--storage s3 --endpoint http://host:port
//! --bucket B [--region R]`. With `--storage s3`, `<backup-dir>` is the key
//! prefix inside the bucket. Credentials come from the environment only:
//! `POLYDB_S3_ACCESS_KEY_ID`, `POLYDB_S3_SECRET_ACCESS_KEY`.
//!
//! Encryption (V1): envelope AES-256-GCM with a stub KMS. The master key is
//! read from `--kms-key-file` (32 raw bytes or 64 hex chars). The per-backup
//! DEK and nonce are derived deterministically via SHA-256 from
//! master||backup-id||created_at (unique per backup; a production KMS would
//! supply fresh random DEKs — tracked under ULYS-360/P2.5). AAD binds the
//! envelope to backup id, creation time and source checksum.

use polydb::backup_codec::{self, Algo};
use polydb::kms::{EnvelopeEncryption, StubKms};
use polydb::object_store::{CloudObjectStore, ObjectStore};
use polydb::pg_crypto::{hex_encode, sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

type Result<T> = std::result::Result<T, String>;

const WAL_MAGIC: &[u8; 4] = b"PDB1";
const MAX_PAYLOAD: u64 = 4 * 1024 * 1024;

fn err<E: std::fmt::Display>(e: E) -> String {
    e.to_string()
}

// ---------------------------------------------------------------------------
// Backend abstraction (fs root or cloud key prefix)
// ---------------------------------------------------------------------------

enum Backend {
    Fs(PathBuf),
    Cloud(CloudObjectStore, String), // store, key prefix (the <backup-dir> arg)
}

impl Backend {
    fn parse(backup_dir: &str, cloud: &CloudFlags) -> Result<Self> {
        if cloud.storage == "s3" {
            let endpoint = cloud
                .endpoint
                .as_deref()
                .ok_or("--storage s3 requires --endpoint http://host:port")?;
            let bucket = cloud
                .bucket
                .as_deref()
                .ok_or("--storage s3 requires --bucket")?;
            let region = cloud.region.as_deref().unwrap_or("us-east-1");
            let store = CloudObjectStore::from_env("s3", bucket, region, endpoint).map_err(err)?;
            Ok(Self::Cloud(store, backup_dir.trim_matches('/').to_string()))
        } else if cloud.storage == "fs" {
            Ok(Self::Fs(PathBuf::from(backup_dir)))
        } else {
            Err(format!("unknown --storage '{}' (fs|s3)", cloud.storage))
        }
    }

    fn rel(&self, key: &str) -> String {
        match self {
            Self::Fs(_) => key.to_string(),
            Self::Cloud(_, prefix) => {
                if prefix.is_empty() {
                    key.to_string()
                } else {
                    format!("{prefix}/{key}")
                }
            }
        }
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        match self {
            Self::Fs(root) => {
                let path = root.join(key);
                if let Some(p) = path.parent() {
                    std::fs::create_dir_all(p).map_err(err)?;
                }
                std::fs::write(&path, bytes).map_err(err)?;
                Ok(())
            }
            Self::Cloud(store, _) => store.put(&self.rel(key), bytes).map_err(err),
        }
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        match self {
            Self::Fs(root) => std::fs::read(root.join(key)).map_err(err),
            Self::Cloud(store, _) => store.get(&self.rel(key)).map_err(err),
        }
    }

    fn get_or_empty(&self, key: &str) -> Result<Vec<u8>> {
        match self.get(key) {
            Ok(b) => Ok(b),
            Err(_) => Ok(Vec::new()),
        }
    }

    fn exists(&self, key: &str) -> Result<bool> {
        match self {
            Self::Fs(root) => Ok(root.join(key).is_file()),
            Self::Cloud(store, _) => store.exists(&self.rel(key)).map_err(err),
        }
    }

    /// Top-level entry names (backup ids and stream names), sorted.
    fn list_entries(&self) -> Result<Vec<String>> {
        match self {
            Self::Fs(root) => {
                let mut out = Vec::new();
                if root.is_dir() {
                    for e in std::fs::read_dir(root).map_err(err)? {
                        let e = e.map_err(err)?;
                        if e.path().is_dir() {
                            if let Some(n) = e.file_name().to_str() {
                                out.push(n.to_string());
                            }
                        }
                    }
                }
                out.sort();
                Ok(out)
            }
            Self::Cloud(store, prefix) => {
                let p = if prefix.is_empty() {
                    String::new()
                } else {
                    format!("{prefix}/")
                };
                let keys = store.list(&p).map_err(err)?;
                let mut names: Vec<String> = keys
                    .iter()
                    .filter_map(|k| k.strip_prefix(&p))
                    .filter_map(|rest| rest.split('/').next())
                    .filter(|n| !n.is_empty())
                    .map(|n| n.to_string())
                    .collect();
                names.sort();
                names.dedup();
                Ok(names)
            }
        }
    }

    fn delete_tree(&self, id: &str) -> Result<()> {
        match self {
            Self::Fs(root) => {
                let dir = root.join(id);
                if dir.is_dir() {
                    std::fs::remove_dir_all(dir).map_err(err)?;
                }
                Ok(())
            }
            Self::Cloud(store, _) => {
                let p = self.rel(&format!("{id}/"));
                for key in store.list(&p).map_err(err)? {
                    store.delete(&key).map_err(err)?;
                }
                Ok(())
            }
        }
    }

    /// Parallel ranged GET (cloud only); fs falls back to a full read slice.
    fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Vec<u8>> {
        match self {
            Self::Fs(root) => {
                let all = std::fs::read(root.join(key)).map_err(err)?;
                let s = start as usize;
                let e = (end_inclusive as usize + 1).min(all.len());
                if s > all.len() || s > e {
                    return Err(format!("range out of bounds for {key}"));
                }
                Ok(all[s..e].to_vec())
            }
            Self::Cloud(store, _) => {
                // CloudObjectStore wraps S3ObjectStore; ranged GET is exposed
                // through the s3 dispatch path via a range-aware helper.
                store_range(store, &self.rel(key), start, end_inclusive)
            }
        }
    }
}

/// Ranged GET through the cloud dispatcher (S3 backend supports Range).
fn store_range(store: &CloudObjectStore, key: &str, start: u64, end: u64) -> Result<Vec<u8>> {
    store.get_range(key, start, end).map_err(err)
}

#[derive(Default)]
struct CloudFlags {
    storage: String, // "fs" (default) | "s3"
    endpoint: Option<String>,
    bucket: Option<String>,
    region: Option<String>,
}

// ---------------------------------------------------------------------------
// Time helpers (UTC, pure std)
// ---------------------------------------------------------------------------

fn now_unix() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_secs()
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 } as i64;
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn rfc3339(unix_secs: u64) -> String {
    let days = (unix_secs / 86400) as i64;
    let s = unix_secs % 86400;
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        s / 3600,
        (s % 3600) / 60,
        s % 60
    )
}

fn parse_rfc3339(s: &str) -> Result<u64> {
    let b = s.as_bytes();
    if b.len() != 20 || b[4] != b'-' || b[7] != b'-' || b[10] != b'T' || b[19] != b'Z' {
        return Err(format!(
            "bad RFC3339 timestamp '{s}' (want YYYY-MM-DDTHH:MM:SSZ)"
        ));
    }
    let num = |r: std::ops::Range<usize>| -> Result<i64> {
        s[r].parse::<i64>()
            .map_err(|_| format!("bad timestamp field in '{s}'"))
    };
    let (y, mo, d) = (num(0..4)?, num(5..7)? as u32, num(8..10)? as u32);
    let (h, mi, sec) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 59 {
        return Err(format!("timestamp out of range: '{s}'"));
    }
    Ok((days_from_civil(y, mo, d) * 86400 + h * 3600 + mi * 60 + sec) as u64)
}

fn parse_now_flag(v: Option<&str>) -> Result<u64> {
    match v {
        Some(s) => parse_rfc3339(s),
        None => Ok(now_unix()),
    }
}

// ---------------------------------------------------------------------------
// WAL frame parsing (shared by create/restore/ship/replay)
// ---------------------------------------------------------------------------

/// Validate every WAL frame; return (record_count, frame_boundaries).
fn parse_wal(bytes: &[u8]) -> Result<(u64, Vec<usize>)> {
    let mut pos = 0usize;
    let mut count = 0u64;
    let mut boundaries = vec![0usize];
    while pos < bytes.len() {
        if pos + 8 > bytes.len() {
            return Err(format!("truncated WAL header at offset {pos}"));
        }
        if &bytes[pos..pos + 4] != WAL_MAGIC {
            return Err(format!("invalid WAL magic at offset {pos}"));
        }
        let len = u32::from_le_bytes(bytes[pos + 4..pos + 8].try_into().unwrap()) as u64;
        if len > MAX_PAYLOAD {
            return Err(format!("oversized WAL record ({len}) at offset {pos}"));
        }
        let end = pos + 8 + len as usize + 4;
        if end > bytes.len() {
            return Err(format!("truncated WAL record at offset {pos}"));
        }
        let payload = &bytes[pos + 8..pos + 8 + len as usize];
        let crc = u32::from_le_bytes(bytes[end - 4..end].try_into().unwrap());
        if backup_codec::crc32(payload) != crc {
            return Err(format!("WAL checksum mismatch at offset {pos}"));
        }
        count += 1;
        pos = end;
        boundaries.push(pos);
    }
    Ok((count, boundaries))
}

/// Verify a contiguous WAL byte range in parallel-restore workers.
fn verify_wal_range(bytes: &[u8]) -> Result<u64> {
    let (count, _) = parse_wal(bytes)?;
    Ok(count)
}

// ---------------------------------------------------------------------------
// Manifest
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Manifest {
    fields: BTreeMap<String, String>,
}

impl Manifest {
    fn parse(text: &str) -> Result<Self> {
        let mut fields = BTreeMap::new();
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (k, v) = line
                .split_once('=')
                .ok_or_else(|| format!("bad manifest line: {line}"))?;
            fields.insert(k.trim().to_string(), v.trim().to_string());
        }
        for required in [
            "id",
            "created_at",
            "source_size",
            "source_sha256",
            "wal_records",
        ] {
            if !fields.contains_key(required) {
                return Err(format!("manifest missing '{required}'"));
            }
        }
        Ok(Self { fields })
    }

    fn get(&self, k: &str) -> Option<&str> {
        self.fields.get(k).map(|s| s.as_str())
    }

    fn require(&self, k: &str) -> Result<&str> {
        self.get(k).ok_or_else(|| format!("manifest missing '{k}'"))
    }

    fn render(&self) -> String {
        let mut out = String::new();
        for (k, v) in &self.fields {
            out.push_str(&format!("{k}={v}\n"));
        }
        out
    }

    fn compression(&self) -> Result<Algo> {
        Algo::parse(self.get("compression").unwrap_or("none")).map_err(err)
    }

    fn encrypted(&self) -> bool {
        self.get("encrypted").unwrap_or("false") == "true"
    }
}

fn load_manifest(backend: &Backend, id: &str) -> Result<Manifest> {
    let text = String::from_utf8(
        backend
            .get(&format!("{id}/manifest"))
            .map_err(|e| format!("backup '{id}' not found: {e}"))?,
    )
    .map_err(|_| "manifest is not UTF-8".to_string())?;
    let m = Manifest::parse(&text)?;
    if m.require("id")? != id {
        return Err(format!("manifest id mismatch (dir '{id}')"));
    }
    Ok(m)
}

// ---------------------------------------------------------------------------
// Encryption helpers
// ---------------------------------------------------------------------------

fn read_master_key(path: &str) -> Result<[u8; 32]> {
    let bytes = std::fs::read(path).map_err(|e| format!("read kms key file: {e}"))?;
    if bytes.len() == 32 {
        return Ok(bytes.try_into().unwrap());
    }
    let text = String::from_utf8(bytes.clone())
        .map_err(|_| "kms key file must be 32 raw bytes or 64 hex chars".to_string())?;
    let text = text.trim();
    if text.len() == 64 && text.chars().all(|c| c.is_ascii_hexdigit()) {
        let mut key = [0u8; 32];
        for i in 0..32 {
            key[i] = u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).unwrap();
        }
        Ok(key)
    } else {
        Err("kms key file must be 32 raw bytes or 64 hex chars".into())
    }
}

/// Deterministic per-backup DEK/nonce derivation (V1 stub-KMS; see module doc).
fn derive_dek_nonce(master: &[u8; 32], id: &str, created_at: &str) -> ([u8; 32], [u8; 12]) {
    let mut material = Vec::new();
    material.extend_from_slice(master);
    material.extend_from_slice(b"|dek|");
    material.extend_from_slice(id.as_bytes());
    material.extend_from_slice(created_at.as_bytes());
    let dek = sha256(&material);
    let mut material2 = Vec::new();
    material2.extend_from_slice(master);
    material2.extend_from_slice(b"|nonce|");
    material2.extend_from_slice(id.as_bytes());
    material2.extend_from_slice(created_at.as_bytes());
    let hash = sha256(&material2);
    let mut nonce = [0u8; 12];
    nonce.copy_from_slice(&hash[..12]);
    (dek, nonce)
}

fn envelope_aad(id: &str, created_at: &str, source_sha256: &str) -> Vec<u8> {
    format!("{id}|{created_at}|{source_sha256}").into_bytes()
}

/// Decode stored wal.bin payload back to raw WAL bytes (decrypt + decompress),
/// verifying stored-artifact integrity, envelope AAD and frame CRC.
fn decode_payload(
    backend: &Backend,
    id: &str,
    m: &Manifest,
    master: Option<[u8; 32]>,
) -> Result<Vec<u8>> {
    let stored = backend.get(&format!("{id}/wal.bin"))?;
    if let Some(expect) = m.get("payload_sha256") {
        if hex_encode(&sha256(&stored)) != expect {
            return Err("stored payload sha256 mismatch (wal.bin tampered)".into());
        }
    }
    let mut data = stored;
    if m.encrypted() {
        let master = master.ok_or("backup is encrypted: pass --kms-key-file")?;
        let key_id = m.require("key_id")?;
        let envelope = backup_codec::envelope_decode(&data).map_err(err)?;
        if envelope.header.key_id != key_id {
            return Err("envelope key_id does not match manifest".into());
        }
        let aad = envelope_aad(id, m.require("created_at")?, m.require("source_sha256")?);
        if envelope.header.aad != aad {
            return Err("envelope AAD does not match manifest (rebound backup?)".into());
        }
        let enc = EnvelopeEncryption::new(StubKms::new(key_id, master));
        data = enc.decrypt(&envelope).map_err(err)?;
    }
    if backup_codec::is_frame(&data) {
        data = backup_codec::frame_decode(&data).map_err(err)?;
    } else if m.compression()? != Algo::None {
        return Err(
            "manifest declares compression but payload is not a compressed frame (PDL4/PDC1)"
                .into(),
        );
    }
    Ok(data)
}

// ---------------------------------------------------------------------------
// Commands
// ---------------------------------------------------------------------------

struct CreateOpts {
    compress: Algo,
    master: Option<[u8; 32]>,
    key_id: Option<String>,
    now: u64,
}

fn cmd_create(backend: &Backend, wal: &str, opts: &CreateOpts) -> Result<String> {
    let raw = std::fs::read(wal).map_err(|e| format!("read wal '{wal}': {e}"))?;
    let (records, _) = parse_wal(&raw)?;
    let source_sha = hex_encode(&sha256(&raw));
    let created_at = rfc3339(opts.now);
    // Unique per (second, source content): timestamp + short content tag.
    let id = format!(
        "{}-{}",
        created_at.replace(['-', ':'], "").trim_end_matches('Z'),
        &source_sha[..8]
    );
    if backend.exists(&format!("{id}/manifest"))? {
        return Err(format!("backup '{id}' already exists (immutable)"));
    }

    let mut payload = raw.clone();
    if opts.compress != Algo::None {
        payload = backup_codec::frame_encode(&payload, opts.compress).map_err(err)?;
    }
    let mut manifest = Manifest {
        fields: BTreeMap::new(),
    };
    let f = &mut manifest.fields;
    f.insert("id".into(), id.clone());
    f.insert("created_at".into(), created_at.clone());
    f.insert("source".into(), wal.to_string());
    f.insert("source_size".into(), raw.len().to_string());
    f.insert("source_sha256".into(), source_sha.clone());
    f.insert("wal_records".into(), records.to_string());
    f.insert("format_version".into(), "1".into());
    f.insert("compression".into(), opts.compress.token().into());
    if let (Some(master), Some(key_id)) = (&opts.master, &opts.key_id) {
        let (dek, nonce) = derive_dek_nonce(master, &id, &created_at);
        let aad = envelope_aad(&id, &created_at, &source_sha);
        let enc = EnvelopeEncryption::new(StubKms::new(key_id, *master));
        let envelope = enc
            .encrypt_with(&dek, &nonce, &aad, &payload)
            .map_err(err)?;
        payload = backup_codec::envelope_encode(&envelope);
        f.insert("encrypted".into(), "true".into());
        f.insert("key_id".into(), key_id.clone());
    } else {
        f.insert("encrypted".into(), "false".into());
    }
    f.insert("payload_sha256".into(), hex_encode(&sha256(&payload)));

    backend.put(&format!("{id}/manifest"), manifest.render().as_bytes())?;
    backend.put(&format!("{id}/wal.bin"), &payload)?;
    backend.put(
        &format!("{id}/sha256.txt"),
        format!("{source_sha}\n").as_bytes(),
    )?;
    Ok(format!(
        "create: OK id={id} records={records} size={} stored={} compress={} encrypted={}",
        raw.len(),
        payload.len(),
        opts.compress.token(),
        opts.master.is_some()
    ))
}

fn cmd_list(backend: &Backend) -> Result<String> {
    let mut out = String::new();
    for id in backend.list_entries()? {
        if id.starts_with('.') {
            continue;
        }
        let Ok(m) = load_manifest(backend, &id) else {
            continue; // stream dirs etc.
        };
        out.push_str(&format!(
            "{} {} size={} records={} compress={} encrypted={}\n",
            id,
            m.require("created_at")?,
            m.require("source_size")?,
            m.require("wal_records")?,
            m.get("compression").unwrap_or("none"),
            m.encrypted()
        ));
    }
    if out.is_empty() {
        out.push_str("(no backups)\n");
    }
    Ok(out)
}

fn cmd_verify(backend: &Backend, id: &str, master: Option<[u8; 32]>) -> Result<String> {
    let m = load_manifest(backend, id)?;
    let raw = decode_payload(backend, id, &m, master)?;
    let expect = m.require("source_sha256")?;
    if hex_encode(&sha256(&raw)) != expect {
        return Err("verify: FAIL source sha256 mismatch".into());
    }
    if raw.len().to_string() != m.require("source_size")? {
        return Err("verify: FAIL source size mismatch".into());
    }
    let (records, _) = parse_wal(&raw)?;
    if records.to_string() != m.require("wal_records")? {
        return Err("verify: FAIL record count mismatch".into());
    }
    let sha_file = backend.get(&format!("{id}/sha256.txt"))?;
    if String::from_utf8_lossy(&sha_file).trim() != expect {
        return Err("verify: FAIL sha256.txt mismatch".into());
    }
    Ok(format!("verify: OK id={id} records={records}"))
}

fn cmd_verify_all(backend: &Backend, master: Option<[u8; 32]>) -> Result<String> {
    let mut out = String::new();
    let mut ok = 0u64;
    let mut fail = 0u64;
    let mut failed_ids: Vec<String> = Vec::new();
    for id in backend.list_entries()? {
        if id.starts_with('.') {
            continue;
        }
        if load_manifest(backend, &id).is_err() {
            continue; // stream dirs etc.
        }
        match cmd_verify(backend, &id, master) {
            Ok(line) => {
                ok += 1;
                out.push_str(&line);
                out.push('\n');
            }
            Err(e) => {
                fail += 1;
                failed_ids.push(id.clone());
                out.push_str(&format!("verify: FAIL id={id} {e}\n"));
            }
        }
    }
    out.push_str(&format!("verify-all: ok={ok} fail={fail}\n"));
    if fail > 0 {
        return Err(format!(
            "{out}verify-all: failed ids: {}",
            failed_ids.join(", ")
        ));
    }
    Ok(out)
}

fn cmd_restore(
    backend: &Backend,
    id: &str,
    target: &str,
    parallel: usize,
    master: Option<[u8; 32]>,
) -> Result<String> {
    let m = load_manifest(backend, id)?;
    let started = std::time::Instant::now();
    let raw = if parallel > 1
        && !m.encrypted()
        && m.compression()? == Algo::None
        && matches!(backend, Backend::Cloud(..))
    {
        // Cloud fast path: download equal byte ranges in parallel, assemble,
        // then verify every frame CRC in parallel workers.
        let total: u64 = m.require("source_size")?.parse().map_err(err)?;
        if total == 0 {
            Vec::new()
        } else {
            let chunk = total.div_ceil(parallel as u64).max(1);
            let ranges: Vec<(u64, u64)> = (0..parallel as u64)
                .map(|i| (i * chunk, (((i + 1) * chunk).min(total)) - 1))
                .filter(|(s, e)| s <= e)
                .collect();
            let key = format!("{id}/wal.bin");
            let parts: Vec<Vec<u8>> = std::thread::scope(|scope| -> Result<Vec<Vec<u8>>> {
                let handles: Vec<_> = ranges
                    .iter()
                    .map(|&(s, e)| {
                        let key = key.clone();
                        scope.spawn(move || backend.get_range(&key, s, e))
                    })
                    .collect();
                let mut out = Vec::new();
                for h in handles {
                    out.push(
                        h.join()
                            .map_err(|_| "restore download worker panicked".to_string())??,
                    );
                }
                Ok(out)
            })?;
            let assembled: Vec<u8> = parts.concat();
            if assembled.len() as u64 != total {
                return Err(format!(
                    "restore: FAIL downloaded {} bytes, manifest says {total}",
                    assembled.len()
                ));
            }
            if let Some(expect) = m.get("payload_sha256") {
                if hex_encode(&sha256(&assembled)) != expect {
                    return Err("stored payload sha256 mismatch (wal.bin tampered)".into());
                }
            }
            parallel_verify_and_assemble(&assembled, parallel)?
        }
    } else {
        let data = decode_payload(backend, id, &m, master)?;
        if parallel > 1 {
            parallel_verify_and_assemble(&data, parallel)?
        } else {
            parse_wal(&data)?;
            data
        }
    };
    let expect = m.require("source_sha256")?;
    if hex_encode(&sha256(&raw)) != expect {
        return Err("restore: FAIL source sha256 mismatch (nothing written)".into());
    }
    if let Some(parent) = Path::new(target).parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(err)?;
        }
    }
    std::fs::write(target, &raw).map_err(|e| format!("write target: {e}"))?;
    let elapsed = started.elapsed();
    let mbps = raw.len() as f64 / elapsed.as_secs_f64().max(1e-9) / 1e6;
    let (records, _) = parse_wal(&raw)?;
    Ok(format!(
        "restore: OK id={id} -> {target} records={records} bytes={} threads={parallel} elapsed_ms={} throughput_mbps={mbps:.1}",
        raw.len(),
        elapsed.as_millis()
    ))
}

/// Split raw WAL at frame boundaries into `n` contiguous chunks, verify each
/// in its own thread (CRC32 over every frame), then reassemble in order.
fn parallel_verify_and_assemble(raw: &[u8], n: usize) -> Result<Vec<u8>> {
    let (_, boundaries) = parse_wal(raw)?;
    let total = raw.len();
    let n = n.max(1);
    // Choose cut points at frame boundaries nearest to ideal splits.
    let mut cuts = vec![0usize];
    for i in 1..n {
        let ideal = total * i / n;
        let cut = boundaries
            .iter()
            .copied()
            .filter(|&b| b >= cuts.last().copied().unwrap_or(0))
            .min_by_key(|&b| (b as isize - ideal as isize).unsigned_abs())
            .unwrap_or(total);
        if cut > *cuts.last().unwrap() && cut < total {
            cuts.push(cut);
        }
    }
    cuts.push(total);
    let chunks: Vec<&[u8]> = cuts.windows(2).map(|w| &raw[w[0]..w[1]]).collect();
    let counts = std::thread::scope(|scope| -> Result<Vec<u64>> {
        let handles: Vec<_> = chunks
            .iter()
            .map(|chunk| scope.spawn(|| verify_wal_range(chunk)))
            .collect();
        let mut out = Vec::new();
        for h in handles {
            out.push(
                h.join()
                    .map_err(|_| "restore worker panicked".to_string())??,
            );
        }
        Ok(out)
    })?;
    let _ = counts;
    Ok(raw.to_vec())
}

fn cmd_delete(backend: &Backend, id: &str) -> Result<String> {
    load_manifest(backend, id)?; // refuse to delete non-backup entries
    backend.delete_tree(id)?;
    Ok(format!("delete: OK id={id}"))
}

// ---- WAL shipping + PITR ----

fn ship_at(backend: &Backend, wal: &str, stream: &str, now: u64) -> Result<String> {
    let raw = std::fs::read(wal).map_err(|e| format!("read wal '{wal}': {e}"))?;
    let (records, _) = parse_wal(&raw)?;
    let key = format!("{stream}/wal.bin");
    let existing = backend.get_or_empty(&key)?;
    if raw.len() < existing.len() {
        return Err(format!(
            "local WAL ({} bytes) is shorter than shipped stream ({} bytes); \
             refusing to ship (WAL truncated/rotated?)",
            raw.len(),
            existing.len()
        ));
    }
    if raw[..existing.len()] != existing[..] {
        return Err("shipped prefix diverges from local WAL (corruption or wrong stream)".into());
    }
    let appended = raw.len() - existing.len();
    if appended > 0 {
        // Verify the new tail parses as frames before appending.
        parse_wal(&raw[existing.len()..])?;
        backend.put(&key, &raw)?;
        let index_key = format!("{stream}/index");
        let mut index = backend.get_or_empty(&index_key)?;
        index.extend_from_slice(
            format!("ts={now} start={} end={}\n", existing.len(), raw.len()).as_bytes(),
        );
        backend.put(&index_key, &index)?;
    }
    Ok(format!(
        "ship: appended {appended} bytes (offset {}..{}) records_total={records} stream={stream}",
        existing.len(),
        raw.len()
    ))
}

enum ReplayTarget {
    Latest,
    Offset(u64),
    Timestamp(u64),
}

fn cmd_replay(backend: &Backend, stream: &str, target: &str, to: &ReplayTarget) -> Result<String> {
    let bytes = backend
        .get(&format!("{stream}/wal.bin"))
        .map_err(|e| format!("stream '{stream}' not found: {e}"))?;
    let (total_records, boundaries) = parse_wal(&bytes)?;
    let cutoff = match to {
        ReplayTarget::Latest => bytes.len(),
        ReplayTarget::Offset(off) => {
            let off = *off as usize;
            if !boundaries.contains(&off) {
                return Err(format!(
                    "--to-offset {off} is not a frame boundary in stream '{stream}'"
                ));
            }
            off
        }
        ReplayTarget::Timestamp(ts) => {
            let index =
                String::from_utf8(backend.get(&format!("{stream}/index")).map_err(|_| {
                    "stream has no ship index; cannot replay to timestamp".to_string()
                })?)
                .map_err(|_| "ship index is not UTF-8".to_string())?;
            let mut best: Option<usize> = None;
            for line in index.lines() {
                let mut t = None;
                let mut e = None;
                for kv in line.split_whitespace() {
                    if let Some(v) = kv.strip_prefix("ts=") {
                        t = v.parse::<u64>().ok();
                    } else if let Some(v) = kv.strip_prefix("end=") {
                        e = v.parse::<usize>().ok();
                    }
                }
                if let (Some(t), Some(e)) = (t, e) {
                    if t <= *ts && e <= bytes.len() && best.map(|b| e > b).unwrap_or(true) {
                        best = Some(e);
                    }
                }
            }
            best.ok_or_else(|| format!("no shipped data at or before timestamp {}", rfc3339(*ts)))?
        }
    };
    let prefix = &bytes[..cutoff];
    let (records, _) = parse_wal(prefix)?;
    if let Some(parent) = Path::new(target).parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).map_err(err)?;
        }
    }
    std::fs::write(target, prefix).map_err(|e| format!("write target: {e}"))?;
    Ok(format!(
        "replay: OK stream={stream} -> {target} bytes={cutoff} records={records}/{total_records}"
    ))
}

// ---- Retention (GFS) ----

struct RetentionOpts {
    keep_last: Option<usize>,
    keep_within_days: Option<u64>,
    gfs: bool,
    dry_run: bool,
    now: u64,
}

fn cmd_retention(backend: &Backend, opts: &RetentionOpts) -> Result<String> {
    if opts.keep_last.is_none() && opts.keep_within_days.is_none() && !opts.gfs {
        return Err("retention needs --keep-last, --keep-within-days or --gfs".into());
    }
    // Collect (id, created_unix), newest first.
    let mut backups: Vec<(String, u64)> = Vec::new();
    for id in backend.list_entries()? {
        if id.starts_with('.') {
            continue;
        }
        if let Ok(m) = load_manifest(backend, &id) {
            let ts = parse_rfc3339(m.require("created_at")?)?;
            backups.push((id, ts));
        }
    }
    backups.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));

    let mut keep: Vec<bool> = vec![false; backups.len()];
    if let Some(n) = opts.keep_last {
        for k in keep.iter_mut().take(n) {
            *k = true;
        }
    }
    if let Some(days) = opts.keep_within_days {
        let horizon = opts.now.saturating_sub(days * 86400);
        for (i, (_, ts)) in backups.iter().enumerate() {
            if *ts >= horizon {
                keep[i] = true;
            }
        }
    }
    if opts.gfs {
        // Daily: newest per day for the last 7 distinct days.
        // Weekly: newest per ISO-ish week (days/7 bucket) for 4 weeks.
        // Monthly: newest per (year,month) for 12 months. Yearly: all years.
        let mut daily: BTreeMap<i64, usize> = BTreeMap::new();
        let mut weekly: BTreeMap<i64, usize> = BTreeMap::new();
        let mut monthly: BTreeMap<(i64, u32), usize> = BTreeMap::new();
        let mut yearly: BTreeMap<i64, usize> = BTreeMap::new();
        for (i, (_, ts)) in backups.iter().enumerate() {
            let days = (*ts / 86400) as i64;
            let (y, mo, _) = civil_from_days(days);
            daily.entry(days).or_insert(i);
            weekly.entry(days / 7).or_insert(i);
            monthly.entry((y, mo)).or_insert(i);
            yearly.entry(y).or_insert(i);
        }
        for map in daily.values().take(7) {
            keep[*map] = true;
        }
        for map in weekly.values().take(4) {
            keep[*map] = true;
        }
        for map in monthly.values().take(12) {
            keep[*map] = true;
        }
        for map in yearly.values() {
            keep[*map] = true;
        }
    }

    let mut out = String::new();
    let mut deleted = 0usize;
    for (i, (id, ts)) in backups.iter().enumerate() {
        if keep[i] {
            out.push_str(&format!("keep   {id} ({})\n", rfc3339(*ts)));
        } else if opts.dry_run {
            out.push_str(&format!("would-delete {id} ({})\n", rfc3339(*ts)));
            deleted += 1;
        } else {
            backend.delete_tree(id)?;
            out.push_str(&format!("delete {id} ({})\n", rfc3339(*ts)));
            deleted += 1;
        }
    }
    out.push_str(&format!(
        "retention: {} kept, {} {} (dry_run={})\n",
        backups.len() - deleted,
        deleted,
        if opts.dry_run {
            "would be deleted"
        } else {
            "deleted"
        },
        opts.dry_run
    ));
    Ok(out)
}

// ---- Scheduling (interval / 5-field cron) ----

#[derive(Debug, Clone)]
struct CronExpr {
    minute: Vec<u32>,
    hour: Vec<u32>,
    dom: Vec<u32>,
    month: Vec<u32>,
    dow: Vec<u32>,
    dom_restricted: bool,
    dow_restricted: bool,
}

fn parse_cron_field(field: &str, min: u32, max: u32) -> Result<Vec<u32>> {
    let mut out = Vec::new();
    for part in field.split(',') {
        let (base, step) = match part.split_once('/') {
            Some((b, s)) => (
                b,
                s.parse::<u32>()
                    .map_err(|_| format!("bad cron step '{s}'"))?,
            ),
            None => (part, 1),
        };
        if step == 0 {
            return Err("cron step must be > 0".into());
        }
        let (lo, hi) = if base == "*" {
            (min, max)
        } else if let Some((a, b)) = base.split_once('-') {
            (
                a.parse::<u32>()
                    .map_err(|_| format!("bad cron range '{part}'"))?,
                b.parse::<u32>()
                    .map_err(|_| format!("bad cron range '{part}'"))?,
            )
        } else {
            let v = base
                .parse::<u32>()
                .map_err(|_| format!("bad cron value '{part}'"))?;
            (v, v)
        };
        if lo < min || hi > max || lo > hi {
            return Err(format!("cron field '{part}' out of range {min}..{max}"));
        }
        let mut v = lo;
        while v <= hi {
            out.push(v);
            v += step;
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

impl CronExpr {
    fn parse(expr: &str) -> Result<Self> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        if fields.len() != 5 {
            return Err("cron expression must have 5 fields: m h dom mon dow".into());
        }
        Ok(Self {
            minute: parse_cron_field(fields[0], 0, 59)?,
            hour: parse_cron_field(fields[1], 0, 23)?,
            dom: parse_cron_field(fields[2], 1, 31)?,
            month: parse_cron_field(fields[3], 1, 12)?,
            dow: parse_cron_field(fields[4], 0, 6)?,
            dom_restricted: fields[2] != "*",
            dow_restricted: fields[4] != "*",
        })
    }

    fn matches(&self, unix_secs: u64) -> bool {
        let days = (unix_secs / 86400) as i64;
        let s = unix_secs % 86400;
        let (_, mo, d) = civil_from_days(days);
        let minute = (s % 3600) / 60;
        let hour = s / 3600;
        let dow = ((days + 4) % 7) as u32; // 1970-01-01 was Thursday (4)
        if !self.minute.contains(&(minute as u32))
            || !self.hour.contains(&(hour as u32))
            || !self.month.contains(&mo)
        {
            return false;
        }
        let dom_ok = self.dom.contains(&d);
        let dow_ok = self.dow.contains(&dow);
        if self.dom_restricted && self.dow_restricted {
            dom_ok || dow_ok // standard cron OR semantics
        } else {
            dom_ok && dow_ok
        }
    }
}

struct ScheduleOpts {
    interval_secs: Option<u64>,
    cron: Option<CronExpr>,
    duration_secs: Option<u64>,
    max_runs: Option<u64>,
    /// Every C cycles take a full base backup instead of shipping (ULYS-362 watch parity).
    base_every: Option<u64>,
    /// Emit a lag alert when local WAL exceeds shipped bytes by B (0 = every cycle).
    lag_alert_bytes: Option<u64>,
}

fn cmd_schedule(backend: &Backend, wal: &str, stream: &str, opts: &ScheduleOpts) -> Result<String> {
    if opts.interval_secs.is_none() && opts.cron.is_none() {
        return Err("schedule needs --interval-secs or --cron".into());
    }
    if opts.base_every == Some(0) {
        return Err("--base-every must be > 0".into());
    }
    let start = now_unix();
    let mut runs = 0u64;
    let mut cycles = 0u64;
    let mut last_ship: Option<u64> = None;
    let mut last_cron_minute: Option<u64> = None;
    let mut out = String::new();
    loop {
        let now = now_unix();
        if let Some(d) = opts.duration_secs {
            if now - start >= d {
                break;
            }
        }
        if let Some(k) = opts.max_runs {
            if runs >= k {
                break;
            }
        }
        let due = if let Some(cron) = &opts.cron {
            let minute = now / 60;
            cron.matches(now) && last_cron_minute != Some(minute)
        } else {
            let iv = opts.interval_secs.unwrap();
            last_ship.map(|t| now - t >= iv).unwrap_or(true)
        };
        if due {
            cycles += 1;
            let base_due = opts
                .base_every
                .map(|c| cycles.is_multiple_of(c))
                .unwrap_or(false);
            if base_due {
                let bopts = CreateOpts {
                    compress: Algo::None,
                    master: None,
                    key_id: None,
                    now,
                };
                let id = cmd_create(backend, wal, &bopts)?;
                out.push_str(&format!("base: created {id}\n"));
            } else {
                let line = ship_at(backend, wal, stream, now)?;
                out.push_str(&line);
                out.push('\n');
            }
            if let Some(threshold) = opts.lag_alert_bytes {
                let local_len = std::fs::metadata(wal).map(|m| m.len()).unwrap_or(0);
                let shipped_len = backend
                    .get(&format!("{stream}/wal.bin"))
                    .map(|b| b.len() as u64)
                    .unwrap_or(0);
                let lag = local_len.saturating_sub(shipped_len);
                if lag >= threshold {
                    out.push_str(&format!(
                        "ALERT backup_lag: local={local_len} shipped={shipped_len} lag={lag} (threshold={threshold})\n"
                    ));
                }
            }
            runs += 1;
            last_ship = Some(now);
            last_cron_minute = Some(now / 60);
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    out.push_str(&format!("schedule: finished runs={runs}\n"));
    Ok(out)
}

// ---- Metrics (Prometheus text exposition) ----

fn cmd_metrics(backend: &Backend, local_wal: Option<&str>) -> Result<String> {
    let mut backups = 0u64;
    let mut last_success: u64 = 0;
    let mut streams: Vec<(String, u64, u64)> = Vec::new(); // name, shipped_bytes, last_ts
    for id in backend.list_entries()? {
        if id.starts_with('.') {
            continue;
        }
        if let Ok(m) = load_manifest(backend, &id) {
            backups += 1;
            if let Ok(ts) = parse_rfc3339(m.require("created_at")?) {
                last_success = last_success.max(ts);
            }
        } else if backend.exists(&format!("{id}/wal.bin"))? {
            let shipped = backend.get(&format!("{id}/wal.bin"))?.len() as u64;
            let mut last_ts = 0u64;
            if let Ok(index) = backend.get(&format!("{id}/index")) {
                let text = String::from_utf8_lossy(&index);
                for line in text.lines() {
                    for kv in line.split_whitespace() {
                        if let Some(v) = kv.strip_prefix("ts=") {
                            if let Ok(t) = v.parse::<u64>() {
                                last_ts = last_ts.max(t);
                            }
                        }
                    }
                }
            }
            streams.push((id, shipped, last_ts));
        }
    }
    let failures: u64 = backend
        .get_or_empty(".state/failures")
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    let last_failure: u64 = backend
        .get_or_empty(".state/last_failure_ts")
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    let local_len = match local_wal {
        Some(p) => std::fs::metadata(p).map(|m| m.len()).unwrap_or(0),
        None => 0,
    };

    let mut out = String::new();
    out.push_str("# HELP polydb_backups_total Number of backup snapshots present.\n");
    out.push_str("# TYPE polydb_backups_total gauge\n");
    out.push_str(&format!("polydb_backups_total {backups}\n"));
    out.push_str(
        "# HELP polydb_backup_last_success_timestamp_seconds Unix time of newest backup.\n",
    );
    out.push_str("# TYPE polydb_backup_last_success_timestamp_seconds gauge\n");
    out.push_str(&format!(
        "polydb_backup_last_success_timestamp_seconds {last_success}\n"
    ));
    out.push_str("# HELP polydb_backup_failures_total Failed backup CLI operations.\n");
    out.push_str("# TYPE polydb_backup_failures_total counter\n");
    out.push_str(&format!("polydb_backup_failures_total {failures}\n"));
    out.push_str(
        "# HELP polydb_backup_last_failure_timestamp_seconds Unix time of last failure.\n",
    );
    out.push_str("# TYPE polydb_backup_last_failure_timestamp_seconds gauge\n");
    out.push_str(&format!(
        "polydb_backup_last_failure_timestamp_seconds {last_failure}\n"
    ));
    out.push_str("# HELP polydb_ship_last_timestamp_seconds Last successful ship per stream.\n");
    out.push_str("# TYPE polydb_ship_last_timestamp_seconds gauge\n");
    for (name, _, ts) in &streams {
        out.push_str(&format!(
            "polydb_ship_last_timestamp_seconds{{stream=\"{name}\"}} {ts}\n"
        ));
    }
    out.push_str("# HELP polydb_ship_lag_bytes Local WAL bytes not yet shipped per stream.\n");
    out.push_str("# TYPE polydb_ship_lag_bytes gauge\n");
    for (name, shipped, _) in &streams {
        let lag = local_len.saturating_sub(*shipped);
        out.push_str(&format!(
            "polydb_ship_lag_bytes{{stream=\"{name}\"}} {lag}\n"
        ));
    }
    Ok(out)
}

fn record_failure(backend: &Backend) {
    let count: u64 = backend
        .get_or_empty(".state/failures")
        .ok()
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0);
    let _ = backend.put(".state/failures", format!("{}\n", count + 1).as_bytes());
    let _ = backend.put(
        ".state/last_failure_ts",
        format!("{}\n", now_unix()).as_bytes(),
    );
}

// ---------------------------------------------------------------------------
// Argument parsing
// ---------------------------------------------------------------------------

struct Args {
    positional: Vec<String>,
    flags: BTreeMap<String, String>,
    bools: Vec<String>,
}

fn parse_args(argv: &[String]) -> Result<Args> {
    let mut positional = Vec::new();
    let mut flags = BTreeMap::new();
    let mut bools = Vec::new();
    let value_flags = [
        "--compress",
        "--kms-key-file",
        "--key-id",
        "--now",
        "--parallel",
        "--to-offset",
        "--to-timestamp",
        "--keep-last",
        "--keep-within-days",
        "--interval-secs",
        "--cron",
        "--duration-secs",
        "--max-runs",
        "--base-every",
        "--lag-alert-bytes",
        "--storage",
        "--endpoint",
        "--bucket",
        "--region",
        "--wal",
    ];
    let bool_flags = ["--encrypt", "--gfs", "--dry-run"];
    let mut i = 0;
    while i < argv.len() {
        let a = &argv[i];
        if value_flags.contains(&a.as_str()) {
            let v = argv
                .get(i + 1)
                .ok_or_else(|| format!("{a} requires a value"))?;
            flags.insert(a.clone(), v.clone());
            i += 2;
        } else if bool_flags.contains(&a.as_str()) {
            bools.push(a.clone());
            i += 1;
        } else if a.starts_with("--") {
            return Err(format!("unknown flag '{a}'"));
        } else {
            positional.push(a.clone());
            i += 1;
        }
    }
    Ok(Args {
        positional,
        flags,
        bools,
    })
}

impl Args {
    fn flag(&self, name: &str) -> Option<&str> {
        self.flags.get(name).map(|s| s.as_str())
    }
    fn has(&self, name: &str) -> bool {
        self.bools.iter().any(|b| b == name)
    }
    fn pos(&self, i: usize) -> Result<&str> {
        self.positional
            .get(i)
            .map(|s| s.as_str())
            .ok_or_else(|| "missing positional argument (see usage)".to_string())
    }
    fn cloud(&self) -> CloudFlags {
        CloudFlags {
            storage: self.flag("--storage").unwrap_or("fs").to_string(),
            endpoint: self.flag("--endpoint").map(|s| s.to_string()),
            bucket: self.flag("--bucket").map(|s| s.to_string()),
            region: self.flag("--region").map(|s| s.to_string()),
        }
    }
    fn master(&self) -> Result<Option<[u8; 32]>> {
        match self.flag("--kms-key-file") {
            Some(p) => Ok(Some(read_master_key(p)?)),
            None => Ok(None),
        }
    }
}

fn usage() -> String {
    "polydb-backup — P5.7 backup / cloud / PITR (pure std)

usage:
  create <wal> <backup-dir> [--compress none|lz4|lzss] [--encrypt --kms-key-file F --key-id ID] [--now RFC3339]
  list <backup-dir>
  verify <backup-dir> <id> [--kms-key-file F]
  verify-all <backup-dir> [--kms-key-file F]
  restore <backup-dir> <id> <target> [--parallel N] [--kms-key-file F]
  delete <backup-dir> <id>
  ship <wal> <backup-dir> <stream> [--now RFC3339]
  replay <backup-dir> <stream> <target> [--to-offset N | --to-timestamp T]
  retention <backup-dir> [--keep-last N] [--keep-within-days D] [--gfs] [--dry-run] [--now RFC3339]  (alias: retain)
  schedule <wal> <backup-dir> <stream> [--interval-secs N | --cron \"m h dom mon dow\"] [--duration-secs S] [--max-runs K] [--base-every C] [--lag-alert-bytes B]
  metrics <backup-dir> [--wal <path>]

cloud flags (any command): --storage s3 --endpoint http://host:port --bucket B [--region R]
  with --storage s3, <backup-dir> is the key prefix in the bucket;
  credentials: env POLYDB_S3_ACCESS_KEY_ID / POLYDB_S3_SECRET_ACCESS_KEY
"
    .to_string()
}

fn run(argv: &[String]) -> Result<String> {
    if argv.is_empty() {
        return Ok(usage());
    }
    let cmd = argv[0].as_str();
    let args = parse_args(&argv[1..])?;
    let cloud = args.cloud();

    // Commands that need a backend first.
    match cmd {
        "create" => {
            let wal = args.pos(0)?;
            let dir = args.pos(1)?;
            let backend = Backend::parse(dir, &cloud)?;
            let compress = Algo::parse(args.flag("--compress").unwrap_or("none")).map_err(err)?;
            let master = args.master()?;
            let key_id = args.flag("--key-id").map(|s| s.to_string());
            if args.has("--encrypt") && (master.is_none() || key_id.is_none()) {
                return Err("--encrypt requires --kms-key-file and --key-id".into());
            }
            if master.is_some() != key_id.is_some() {
                return Err("--kms-key-file and --key-id must be given together".into());
            }
            let opts = CreateOpts {
                compress,
                master: if args.has("--encrypt") { master } else { None },
                key_id: if args.has("--encrypt") { key_id } else { None },
                now: parse_now_flag(args.flag("--now"))?,
            };
            cmd_create(&backend, wal, &opts)
        }
        "list" => {
            let backend = Backend::parse(args.pos(0)?, &cloud)?;
            cmd_list(&backend)
        }
        "verify" => {
            let backend = Backend::parse(args.pos(0)?, &cloud)?;
            cmd_verify(&backend, args.pos(1)?, args.master()?)
        }
        "verify-all" => {
            let backend = Backend::parse(args.pos(0)?, &cloud)?;
            cmd_verify_all(&backend, args.master()?)
        }
        "restore" => {
            let backend = Backend::parse(args.pos(0)?, &cloud)?;
            let parallel: usize = args
                .flag("--parallel")
                .unwrap_or("1")
                .parse()
                .map_err(|_| "--parallel must be a positive integer".to_string())?;
            if parallel == 0 {
                return Err("--parallel must be >= 1".into());
            }
            cmd_restore(
                &backend,
                args.pos(1)?,
                args.pos(2)?,
                parallel,
                args.master()?,
            )
        }
        "delete" => {
            let backend = Backend::parse(args.pos(0)?, &cloud)?;
            cmd_delete(&backend, args.pos(1)?)
        }
        "ship" => {
            let wal = args.pos(0)?;
            let backend = Backend::parse(args.pos(1)?, &cloud)?;
            let stream = args.pos(2)?;
            ship_at(&backend, wal, stream, parse_now_flag(args.flag("--now"))?)
        }
        "replay" => {
            let backend = Backend::parse(args.pos(0)?, &cloud)?;
            let stream = args.pos(1)?;
            let target = args.pos(2)?;
            let to = match (args.flag("--to-offset"), args.flag("--to-timestamp")) {
                (Some(_), Some(_)) => {
                    return Err("--to-offset and --to-timestamp are mutually exclusive".into())
                }
                (Some(off), None) => ReplayTarget::Offset(
                    off.parse()
                        .map_err(|_| "--to-offset must be an integer".to_string())?,
                ),
                (None, Some(ts)) => ReplayTarget::Timestamp(parse_rfc3339(ts)?),
                (None, None) => ReplayTarget::Latest,
            };
            cmd_replay(&backend, stream, target, &to)
        }
        "retention" | "retain" => {
            let backend = Backend::parse(args.pos(0)?, &cloud)?;
            let opts = RetentionOpts {
                keep_last: args
                    .flag("--keep-last")
                    .map(|v| v.parse::<usize>())
                    .transpose()
                    .map_err(|_| "--keep-last must be an integer".to_string())?,
                keep_within_days: args
                    .flag("--keep-within-days")
                    .map(|v| v.parse::<u64>())
                    .transpose()
                    .map_err(|_| "--keep-within-days must be an integer".to_string())?,
                gfs: args.has("--gfs"),
                dry_run: args.has("--dry-run"),
                now: parse_now_flag(args.flag("--now"))?,
            };
            cmd_retention(&backend, &opts)
        }
        "schedule" => {
            let wal = args.pos(0)?;
            let backend = Backend::parse(args.pos(1)?, &cloud)?;
            let stream = args.pos(2)?;
            let opts = ScheduleOpts {
                interval_secs: args
                    .flag("--interval-secs")
                    .map(|v| v.parse::<u64>())
                    .transpose()
                    .map_err(|_| "--interval-secs must be an integer".to_string())?,
                cron: args.flag("--cron").map(CronExpr::parse).transpose()?,
                duration_secs: args
                    .flag("--duration-secs")
                    .map(|v| v.parse::<u64>())
                    .transpose()
                    .map_err(|_| "--duration-secs must be an integer".to_string())?,
                max_runs: args
                    .flag("--max-runs")
                    .map(|v| v.parse::<u64>())
                    .transpose()
                    .map_err(|_| "--max-runs must be an integer".to_string())?,
                base_every: args
                    .flag("--base-every")
                    .map(|v| v.parse::<u64>())
                    .transpose()
                    .map_err(|_| "--base-every must be an integer".to_string())?,
                lag_alert_bytes: args
                    .flag("--lag-alert-bytes")
                    .map(|v| v.parse::<u64>())
                    .transpose()
                    .map_err(|_| "--lag-alert-bytes must be an integer".to_string())?,
            };
            if opts.interval_secs == Some(0) {
                return Err("--interval-secs must be > 0".into());
            }
            cmd_schedule(&backend, wal, stream, &opts)
        }
        "metrics" => {
            let backend = Backend::parse(args.pos(0)?, &cloud)?;
            cmd_metrics(&backend, args.flag("--wal"))
        }
        "help" | "--help" | "-h" => Ok(usage()),
        other => Err(format!("unknown command '{other}'\n\n{}", usage())),
    }
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    // Best-effort failure accounting for `metrics` (fs backend only; cloud
    // failure state would need a known prefix — recorded when parseable).
    let result = run(&argv);
    match result {
        Ok(out) => {
            print!("{out}");
        }
        Err(e) => {
            // Best-effort failure accounting: <backup-dir> is positional 1
            // for create/ship/schedule, positional 0 for the rest.
            if let Ok(args) = parse_args(argv.get(1..).unwrap_or(&[])) {
                let dir_idx = match argv.first().map(|s| s.as_str()) {
                    Some("create" | "ship" | "schedule") => 1,
                    _ => 0,
                };
                if let Ok(dir) = args.pos(dir_idx) {
                    if let Ok(backend) = Backend::parse(dir, &args.cloud()) {
                        record_failure(&backend);
                    }
                }
            }
            eprintln!("error: {e}");
            std::process::exit(1);
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(tag: &str) -> PathBuf {
        let n = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = std::env::temp_dir().join(format!(
            "polydb-backup-test-{tag}-{}-{n}-{}",
            std::process::id(),
            now_unix()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn wal_record(op: u8, ns: &str, key: &str, value: &[u8]) -> Vec<u8> {
        // Mirrors store.rs record(): op[1] ns_len[2] key_len[4] val_len[4] ns key value
        let mut payload = vec![op];
        payload.extend_from_slice(&(ns.len() as u16).to_le_bytes());
        payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
        payload.extend_from_slice(&(value.len() as u32).to_le_bytes());
        payload.extend_from_slice(ns.as_bytes());
        payload.extend_from_slice(key.as_bytes());
        payload.extend_from_slice(value);
        let mut out = Vec::new();
        out.extend_from_slice(WAL_MAGIC);
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&payload);
        out.extend_from_slice(&backup_codec::crc32(&payload).to_le_bytes());
        out
    }

    fn make_wal(path: &Path, records: usize) -> Vec<u8> {
        let mut bytes = Vec::new();
        for i in 0..records {
            bytes.extend(wal_record(
                1,
                "kv",
                &format!("key{i}"),
                &vec![b'v'; 64 + i % 32],
            ));
        }
        std::fs::write(path, &bytes).unwrap();
        bytes
    }

    fn fs_backend(dir: &Path) -> Backend {
        Backend::Fs(dir.to_path_buf())
    }

    fn default_create(now: u64) -> CreateOpts {
        CreateOpts {
            compress: Algo::None,
            master: None,
            key_id: None,
            now,
        }
    }

    fn extract_id(out: &str) -> String {
        out.split_whitespace()
            .find(|t| t.starts_with("id="))
            .unwrap()
            .trim_start_matches("id=")
            .to_string()
    }

    const T0: u64 = 1798210356; // 2026-12-25T14:52:36Z

    #[test]
    fn create_list_verify_restore_delete_roundtrip() {
        let root = temp_dir("roundtrip");
        let wal = root.join("source.wal");
        let raw = make_wal(&wal, 20);
        let b = fs_backend(&root.join("backups"));
        let out = cmd_create(&b, wal.to_str().unwrap(), &default_create(T0)).unwrap();
        let id = extract_id(&out);
        assert!(cmd_list(&b).unwrap().contains(&id));
        assert!(cmd_verify(&b, &id, None).unwrap().contains("verify: OK"));
        let target = root.join("restored.wal");
        let r = cmd_restore(&b, &id, target.to_str().unwrap(), 1, None).unwrap();
        assert!(r.contains("restore: OK"));
        assert_eq!(std::fs::read(&target).unwrap(), raw);
        assert!(cmd_delete(&b, &id).unwrap().contains("delete: OK"));
        assert!(!b.exists(&format!("{id}/manifest")).unwrap());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn tamper_fail_closed() {
        let root = temp_dir("tamper");
        let wal = root.join("source.wal");
        make_wal(&wal, 5);
        let b = fs_backend(&root.join("backups"));
        let id = extract_id(&cmd_create(&b, wal.to_str().unwrap(), &default_create(T0)).unwrap());
        // Flip a byte inside the stored WAL payload.
        let key = root.join("backups").join(&id).join("wal.bin");
        let mut stored = std::fs::read(&key).unwrap();
        let last = stored.len() - 5;
        stored[last] ^= 0xFF;
        std::fs::write(&key, &stored).unwrap();
        assert!(cmd_verify(&b, &id, None).is_err());
        let target = root.join("restored.wal");
        assert!(cmd_restore(&b, &id, target.to_str().unwrap(), 1, None).is_err());
        assert!(!target.exists()); // fail-closed: nothing written
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn compress_lz4_roundtrip_and_ratio() {
        let root = temp_dir("compress");
        let wal = root.join("source.wal");
        // Highly repetitive WAL -> strong compression.
        let mut bytes = Vec::new();
        for i in 0..500 {
            bytes.extend(wal_record(1, "kv", &format!("key{i}"), &[b'x'; 256]));
        }
        std::fs::write(&wal, &bytes).unwrap();
        let b = fs_backend(&root.join("backups"));
        let opts = CreateOpts {
            compress: Algo::Lz4,
            ..default_create(T0)
        };
        let id = extract_id(&cmd_create(&b, wal.to_str().unwrap(), &opts).unwrap());
        let stored = b.get(&format!("{id}/wal.bin")).unwrap();
        assert!(stored.len() < bytes.len() / 4, "expected >4x compression");
        assert!(backup_codec::is_frame(&stored));
        assert!(cmd_verify(&b, &id, None).is_ok());
        let target = root.join("restored.wal");
        cmd_restore(&b, &id, target.to_str().unwrap(), 1, None).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), bytes);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn encrypt_roundtrip_wrong_key_fails() {
        let root = temp_dir("encrypt");
        let wal = root.join("source.wal");
        let raw = make_wal(&wal, 10);
        let key_file = root.join("master.key");
        std::fs::write(&key_file, hex_encode(&[42u8; 32])).unwrap();
        let master = read_master_key(key_file.to_str().unwrap()).unwrap();
        let b = fs_backend(&root.join("backups"));
        let opts = CreateOpts {
            master: Some(master),
            key_id: Some("prod-key-1".into()),
            ..default_create(T0)
        };
        let id = extract_id(&cmd_create(&b, wal.to_str().unwrap(), &opts).unwrap());
        let stored = b.get(&format!("{id}/wal.bin")).unwrap();
        assert!(backup_codec::is_envelope(&stored));
        assert!(
            !stored.windows(raw.len()).any(|w| w == raw),
            "plaintext leaked"
        );
        // Correct key restores byte-exact.
        let target = root.join("restored.wal");
        cmd_restore(&b, &id, target.to_str().unwrap(), 1, Some(master)).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), raw);
        // Missing key fails closed.
        assert!(cmd_verify(&b, &id, None).is_err());
        // Wrong key fails closed.
        assert!(cmd_verify(&b, &id, Some([7u8; 32])).is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn compress_plus_encrypt_roundtrip() {
        let root = temp_dir("both");
        let wal = root.join("source.wal");
        let mut bytes = Vec::new();
        for i in 0..200 {
            bytes.extend(wal_record(1, "kv", &format!("k{i}"), &[b'a'; 128]));
        }
        std::fs::write(&wal, &bytes).unwrap();
        let master = [11u8; 32];
        let b = fs_backend(&root.join("backups"));
        let opts = CreateOpts {
            compress: Algo::Lz4,
            master: Some(master),
            key_id: Some("k".into()),
            ..default_create(T0)
        };
        let id = extract_id(&cmd_create(&b, wal.to_str().unwrap(), &opts).unwrap());
        assert!(cmd_verify(&b, &id, Some(master)).is_ok());
        let target = root.join("restored.wal");
        cmd_restore(&b, &id, target.to_str().unwrap(), 4, Some(master)).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), bytes);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn ship_append_idempotent_and_index() {
        let root = temp_dir("ship");
        let wal = root.join("source.wal");
        make_wal(&wal, 3);
        let b = fs_backend(&root.join("cloud"));
        let out1 = ship_at(&b, wal.to_str().unwrap(), "main", T0).unwrap();
        assert!(out1.contains("appended"));
        let shipped = b.get("main/wal.bin").unwrap();
        assert_eq!(shipped, std::fs::read(&wal).unwrap());
        // Second ship with unchanged WAL appends nothing.
        let out2 = ship_at(&b, wal.to_str().unwrap(), "main", T0 + 10).unwrap();
        assert!(out2.contains("appended 0 bytes"));
        // Append more records, ship again.
        let mut more = std::fs::read(&wal).unwrap();
        more.extend(wal_record(1, "kv", "key99", b"late"));
        std::fs::write(&wal, &more).unwrap();
        let out3 = ship_at(&b, wal.to_str().unwrap(), "main", T0 + 20).unwrap();
        assert!(out3.contains(&format!("appended {}", more.len() - shipped.len())));
        let index = String::from_utf8(b.get("main/index").unwrap()).unwrap();
        assert_eq!(index.lines().count(), 2);
        assert!(index.contains(&format!("ts={T0}")));
        assert!(index.contains(&format!("ts={}", T0 + 20)));
        // Divergent prefix is rejected.
        let mut bad = std::fs::read(&wal).unwrap();
        bad[10] ^= 0xFF;
        std::fs::write(&wal, &bad).unwrap();
        assert!(ship_at(&b, wal.to_str().unwrap(), "main", T0 + 30).is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn replay_offset_and_timestamp_pitr() {
        let root = temp_dir("pitr");
        let wal = root.join("source.wal");
        let batch1 = make_wal(&wal, 4);
        let b = fs_backend(&root.join("cloud"));
        ship_at(&b, wal.to_str().unwrap(), "main", T0).unwrap();
        let mut batch2 = batch1.clone();
        batch2.extend(wal_record(1, "kv", "key-late", b"after"));
        std::fs::write(&wal, &batch2).unwrap();
        ship_at(&b, wal.to_str().unwrap(), "main", T0 + 60).unwrap();

        // Replay to a timestamp between the two ships -> only batch1.
        let t1 = root.join("pitr1.wal");
        let mid = rfc3339(T0 + 30);
        cmd_replay(
            &b,
            "main",
            t1.to_str().unwrap(),
            &ReplayTarget::Timestamp(parse_rfc3339(&mid).unwrap()),
        )
        .unwrap();
        assert_eq!(std::fs::read(&t1).unwrap(), batch1);

        // Replay to offset = end of batch1 (frame boundary).
        let (_, boundaries) = parse_wal(&batch2).unwrap();
        let off = boundaries[4];
        let t2 = root.join("pitr2.wal");
        cmd_replay(
            &b,
            "main",
            t2.to_str().unwrap(),
            &ReplayTarget::Offset(off as u64),
        )
        .unwrap();
        assert_eq!(std::fs::read(&t2).unwrap(), batch1);

        // Latest -> everything.
        let t3 = root.join("pitr3.wal");
        cmd_replay(&b, "main", t3.to_str().unwrap(), &ReplayTarget::Latest).unwrap();
        assert_eq!(std::fs::read(&t3).unwrap(), batch2);

        // Non-boundary offset rejected; timestamp before first ship rejected.
        assert!(cmd_replay(&b, "main", t3.to_str().unwrap(), &ReplayTarget::Offset(3)).is_err());
        assert!(cmd_replay(
            &b,
            "main",
            t3.to_str().unwrap(),
            &ReplayTarget::Timestamp(T0 - 10)
        )
        .is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn replay_rejects_corrupt_stream() {
        let root = temp_dir("corrupt-stream");
        let wal = root.join("source.wal");
        make_wal(&wal, 3);
        let b = fs_backend(&root.join("cloud"));
        ship_at(&b, wal.to_str().unwrap(), "main", T0).unwrap();
        let key = root.join("cloud").join("main").join("wal.bin");
        let mut stored = std::fs::read(&key).unwrap();
        let last = stored.len() - 2;
        stored[last] ^= 0xFF;
        std::fs::write(&key, &stored).unwrap();
        let target = root.join("out.wal");
        assert!(cmd_replay(&b, "main", target.to_str().unwrap(), &ReplayTarget::Latest).is_err());
        assert!(!target.exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    fn fabricate_backup(b: &Backend, id: &str, created_at: &str) {
        let mut m = Manifest {
            fields: BTreeMap::new(),
        };
        let f = &mut m.fields;
        f.insert("id".into(), id.into());
        f.insert("created_at".into(), created_at.into());
        f.insert("source_size".into(), "0".into());
        f.insert("source_sha256".into(), hex_encode(&sha256(b"")));
        f.insert("wal_records".into(), "0".into());
        b.put(&format!("{id}/manifest"), m.render().as_bytes())
            .unwrap();
        b.put(&format!("{id}/wal.bin"), b"").unwrap();
    }

    #[test]
    fn retention_keep_last_and_dry_run() {
        let root = temp_dir("retention");
        let b = fs_backend(&root.join("backups"));
        for day in 1..=10 {
            let ts = T0 - (10 - day) * 86400;
            fabricate_backup(&b, &format!("b{day:02}"), &rfc3339(ts));
        }
        let opts = RetentionOpts {
            keep_last: Some(3),
            keep_within_days: None,
            gfs: false,
            dry_run: true,
            now: T0,
        };
        let out = cmd_retention(&b, &opts).unwrap();
        assert!(out.contains("7 would be deleted"));
        assert_eq!(b.list_entries().unwrap().len(), 10); // dry run deletes nothing
        let opts = RetentionOpts {
            dry_run: false,
            ..opts
        };
        let out = cmd_retention(&b, &opts).unwrap();
        assert!(out.contains("3 kept, 7 deleted"));
        let remaining = b.list_entries().unwrap();
        assert_eq!(remaining, vec!["b08", "b09", "b10"]);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn retention_keep_within_days() {
        let root = temp_dir("retention-days");
        let b = fs_backend(&root.join("backups"));
        fabricate_backup(&b, "old", &rfc3339(T0 - 40 * 86400));
        fabricate_backup(&b, "mid", &rfc3339(T0 - 8 * 86400));
        fabricate_backup(&b, "new", &rfc3339(T0 - 86400));
        let opts = RetentionOpts {
            keep_last: None,
            keep_within_days: Some(7),
            gfs: false,
            dry_run: false,
            now: T0,
        };
        let out = cmd_retention(&b, &opts).unwrap();
        assert!(out.contains("1 kept, 2 deleted"));
        assert_eq!(b.list_entries().unwrap(), vec!["new"]);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn retention_gfs_buckets() {
        let root = temp_dir("retention-gfs");
        let b = fs_backend(&root.join("backups"));
        // 30 daily backups over the last 30 days.
        for i in 0..30 {
            fabricate_backup(&b, &format!("d{i:02}"), &rfc3339(T0 - i * 86400));
        }
        let opts = RetentionOpts {
            keep_last: None,
            keep_within_days: None,
            gfs: true,
            dry_run: false,
            now: T0,
        };
        cmd_retention(&b, &opts).unwrap();
        let remaining = b.list_entries().unwrap();
        // GFS over 30 daily backups keeps 7 daily + 3 extra weekly + 1 extra
        // monthly (yearly overlaps the newest daily) = 11 with overlap.
        assert_eq!(remaining.len(), 11, "got {remaining:?}");
        assert!(remaining.contains(&"d00".to_string())); // newest always kept
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn cron_parser_and_matcher() {
        let every = CronExpr::parse("* * * * *").unwrap();
        assert!(every.matches(T0));
        // 2026-12-25T14:52:36Z is a Friday (dow=5), minute 52, hour 14.
        let c = CronExpr::parse("52 14 25 12 5").unwrap();
        assert!(c.matches(T0));
        assert!(!c.matches(T0 + 60)); // minute 53
        let step = CronExpr::parse("*/15 * * * *").unwrap();
        assert!(step.matches(T0 - T0 % 900)); // on a 15-min boundary
        assert!(!step.matches(T0 - T0 % 900 + 60));
        let range = CronExpr::parse("30-59 9-17 * * 1-5").unwrap();
        assert!(range.matches(T0));
        // dom/dow OR semantics when both restricted.
        let either = CronExpr::parse("0 0 1 * 5").unwrap();
        assert!(either.matches(T0 - T0 % 86400)); // midnight: dow still matches
        assert!(CronExpr::parse("60 * * * *").is_err());
        assert!(CronExpr::parse("* 24 * * *").is_err());
        assert!(CronExpr::parse("* * 0 * *").is_err());
        assert!(CronExpr::parse("* * * 13 *").is_err());
        assert!(CronExpr::parse("* * * * 7").is_err());
        assert!(CronExpr::parse("* * * *").is_err());
        assert!(CronExpr::parse("*/0 * * * *").is_err());
    }

    #[test]
    fn schedule_interval_max_runs() {
        let root = temp_dir("schedule");
        let wal = root.join("source.wal");
        make_wal(&wal, 2);
        let b = fs_backend(&root.join("cloud"));
        let opts = ScheduleOpts {
            interval_secs: Some(1),
            cron: None,
            duration_secs: Some(10),
            max_runs: Some(2),
            base_every: None,
            lag_alert_bytes: None,
        };
        let out = cmd_schedule(&b, wal.to_str().unwrap(), "main", &opts).unwrap();
        assert!(out.contains("schedule: finished runs=2"));
        let index = String::from_utf8(b.get("main/index").unwrap()).unwrap();
        assert_eq!(index.lines().count(), 1); // second run appends 0 bytes
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn parallel_restore_matches_serial() {
        let root = temp_dir("parallel");
        let wal = root.join("source.wal");
        let raw = make_wal(&wal, 400);
        let b = fs_backend(&root.join("backups"));
        let id = extract_id(&cmd_create(&b, wal.to_str().unwrap(), &default_create(T0)).unwrap());
        let t1 = root.join("serial.wal");
        let t4 = root.join("parallel.wal");
        cmd_restore(&b, &id, t1.to_str().unwrap(), 1, None).unwrap();
        let out = cmd_restore(&b, &id, t4.to_str().unwrap(), 4, None).unwrap();
        assert!(out.contains("threads=4"));
        assert_eq!(std::fs::read(&t1).unwrap(), raw);
        assert_eq!(std::fs::read(&t4).unwrap(), raw);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn metrics_exposition() {
        let root = temp_dir("metrics");
        let wal = root.join("source.wal");
        make_wal(&wal, 3);
        let b = fs_backend(&root.join("store"));
        cmd_create(&b, wal.to_str().unwrap(), &default_create(T0)).unwrap();
        ship_at(&b, wal.to_str().unwrap(), "main", T0).unwrap();
        record_failure(&b);
        let out = cmd_metrics(&b, Some(wal.to_str().unwrap())).unwrap();
        assert!(out.contains("polydb_backups_total 1"));
        assert!(out.contains(&format!(
            "polydb_backup_last_success_timestamp_seconds {T0}"
        )));
        assert!(out.contains("polydb_backup_failures_total 1"));
        assert!(out.contains("polydb_ship_last_timestamp_seconds{stream=\"main\"}"));
        assert!(out.contains("polydb_ship_lag_bytes{stream=\"main\"} 0"));
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn legacy_manifest_without_new_fields_still_restores() {
        let root = temp_dir("legacy");
        let wal = root.join("source.wal");
        let raw = make_wal(&wal, 3);
        let b = fs_backend(&root.join("backups"));
        let id = "20260101T000000Z-legacy";
        let mut m = Manifest {
            fields: BTreeMap::new(),
        };
        let f = &mut m.fields;
        f.insert("id".into(), id.into());
        f.insert("created_at".into(), "2026-01-01T00:00:00Z".into());
        f.insert("source_size".into(), raw.len().to_string());
        f.insert("source_sha256".into(), hex_encode(&sha256(&raw)));
        f.insert("wal_records".into(), "3".into());
        b.put(&format!("{id}/manifest"), m.render().as_bytes())
            .unwrap();
        b.put(&format!("{id}/wal.bin"), &raw).unwrap();
        b.put(
            &format!("{id}/sha256.txt"),
            format!("{}\n", hex_encode(&sha256(&raw))).as_bytes(),
        )
        .unwrap();
        assert!(cmd_verify(&b, id, None).is_ok());
        let target = root.join("restored.wal");
        cmd_restore(&b, id, target.to_str().unwrap(), 1, None).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), raw);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn rfc3339_roundtrip() {
        for ts in [0u64, 86399, 1798210356, 1798210356 + 86400 * 400] {
            assert_eq!(parse_rfc3339(&rfc3339(ts)).unwrap(), ts);
        }
        assert_eq!(rfc3339(1798210356), "2026-12-25T14:52:36Z");
        assert!(parse_rfc3339("2026-13-01T00:00:00Z").is_err());
        assert!(parse_rfc3339("not-a-date").is_err());
    }

    // ---- Cloud end-to-end against an in-process mock S3 server ----
    // (SigV4 signature correctness is proven in object_store lib tests; this
    // mock checks protocol plumbing and requires a well-formed Authorization.)

    use std::collections::HashMap;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::{Arc, Mutex};

    struct MiniS3 {
        addr: std::net::SocketAddr,
        stop: Arc<Mutex<bool>>,
    }

    impl MiniS3 {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let stop = Arc::new(Mutex::new(false));
            let objects: Arc<Mutex<HashMap<String, Vec<u8>>>> =
                Arc::new(Mutex::new(HashMap::new()));
            let stop2 = stop.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    if *stop2.lock().unwrap() {
                        break;
                    }
                    let Ok(stream) = stream else { break };
                    let objs = objects.clone();
                    std::thread::spawn(move || {
                        let _ = mini_handle(stream, objs);
                    });
                }
            });
            Self { addr, stop }
        }
        fn endpoint(&self) -> String {
            format!("http://{}", self.addr)
        }
        fn shutdown(&self) {
            *self.stop.lock().unwrap() = true;
            let _ = TcpStream::connect(self.addr);
        }
    }

    fn mini_handle(
        stream: TcpStream,
        objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    ) -> std::io::Result<()> {
        let mut reader = BufReader::new(stream.try_clone()?);
        let mut request_line = String::new();
        reader.read_line(&mut request_line)?;
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        let mut content_length = 0usize;
        let mut auth = String::new();
        loop {
            let mut line = String::new();
            reader.read_line(&mut line)?;
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((n, v)) = line.split_once(':') {
                let n = n.trim().to_lowercase();
                if n == "content-length" {
                    content_length = v.trim().parse().unwrap_or(0);
                } else if n == "authorization" {
                    auth = v.trim().to_string();
                }
            }
        }
        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body)?;
        let mut stream = stream;
        let respond = |s: &mut TcpStream, status: &str, body: &[u8]| -> std::io::Result<()> {
            write!(
                s,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )?;
            s.write_all(body)
        };
        if !auth.starts_with("AWS4-HMAC-SHA256 Credential=")
            || !auth.contains("SignedHeaders=")
            || !auth.contains("Signature=")
        {
            return respond(&mut stream, "403 Forbidden", b"missing sigv4");
        }
        let (path, query) = match target.split_once('?') {
            Some((p, q)) => (p.to_string(), q.to_string()),
            None => (target.clone(), String::new()),
        };
        if path == "/test-bucket" && method == "GET" {
            let prefix = query
                .split('&')
                .find_map(|kv| kv.strip_prefix("prefix="))
                .unwrap_or("")
                .replace("%2F", "/");
            let objs = objects.lock().unwrap();
            let mut keys: Vec<&String> = objs.keys().filter(|k| k.starts_with(&prefix)).collect();
            keys.sort();
            let mut xml = String::from("<ListBucketResult>");
            for k in keys {
                xml.push_str(&format!("<Contents><Key>{k}</Key></Contents>"));
            }
            xml.push_str("<IsTruncated>false</IsTruncated></ListBucketResult>");
            return respond(&mut stream, "200 OK", xml.as_bytes());
        }
        if let Some(key) = path.strip_prefix("/test-bucket/") {
            let key = key.replace("%2F", "/");
            let mut objs = objects.lock().unwrap();
            match method.as_str() {
                "PUT" => {
                    objs.insert(key, body);
                    return respond(&mut stream, "200 OK", b"");
                }
                "GET" => {
                    return match objs.get(&key) {
                        Some(d) => respond(&mut stream, "200 OK", d),
                        None => respond(&mut stream, "404 Not Found", b"nokey"),
                    };
                }
                "HEAD" => {
                    return match objs.get(&key) {
                        Some(d) => {
                            write!(stream, "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", d.len())?;
                            Ok(())
                        }
                        None => respond(&mut stream, "404 Not Found", b""),
                    };
                }
                "DELETE" => {
                    objs.remove(&key);
                    return respond(&mut stream, "204 No Content", b"");
                }
                _ => {}
            }
        }
        respond(&mut stream, "400 Bad Request", b"bad")
    }

    fn cloud_backend(mock: &MiniS3, prefix: &str) -> Backend {
        // Credentials via env for from_env; set them process-wide for tests.
        std::env::set_var("POLYDB_S3_ACCESS_KEY_ID", "AKIATEST");
        std::env::set_var("POLYDB_S3_SECRET_ACCESS_KEY", "secret123");
        let flags = CloudFlags {
            storage: "s3".into(),
            endpoint: Some(mock.endpoint()),
            bucket: Some("test-bucket".into()),
            region: Some("us-east-1".into()),
        };
        Backend::parse(prefix, &flags).unwrap()
    }

    #[test]
    fn cloud_create_verify_restore_delete_roundtrip() {
        let mock = MiniS3::start();
        let root = temp_dir("cloud-e2e");
        let wal = root.join("source.wal");
        let raw = make_wal(&wal, 15);
        let b = cloud_backend(&mock, "backups");
        let opts = CreateOpts {
            compress: Algo::Lz4,
            ..default_create(T0)
        };
        let id = extract_id(&cmd_create(&b, wal.to_str().unwrap(), &opts).unwrap());
        assert!(cmd_list(&b).unwrap().contains(&id));
        assert!(cmd_verify(&b, &id, None).is_ok());
        let target = root.join("restored.wal");
        cmd_restore(&b, &id, target.to_str().unwrap(), 1, None).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), raw);
        cmd_delete(&b, &id).unwrap();
        assert!(!b.exists(&format!("{id}/manifest")).unwrap());
        mock.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn cloud_ship_replay_and_retention() {
        let mock = MiniS3::start();
        let root = temp_dir("cloud-ship");
        let wal = root.join("source.wal");
        let batch1 = make_wal(&wal, 3);
        let b = cloud_backend(&mock, "cloud");
        ship_at(&b, wal.to_str().unwrap(), "main", T0).unwrap();
        let mut batch2 = batch1.clone();
        batch2.extend(wal_record(1, "kv", "late", b"x"));
        std::fs::write(&wal, &batch2).unwrap();
        ship_at(&b, wal.to_str().unwrap(), "main", T0 + 60).unwrap();
        let target = root.join("pitr.wal");
        cmd_replay(
            &b,
            "main",
            target.to_str().unwrap(),
            &ReplayTarget::Timestamp(T0 + 30),
        )
        .unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), batch1);
        // Retention over cloud backups.
        fabricate_backup(&b, "old", &rfc3339(T0 - 40 * 86400));
        fabricate_backup(&b, "new", &rfc3339(T0));
        let opts = RetentionOpts {
            keep_last: Some(1),
            keep_within_days: None,
            gfs: false,
            dry_run: false,
            now: T0,
        };
        let out = cmd_retention(&b, &opts).unwrap();
        assert!(out.contains("1 kept, 1 deleted"));
        mock.shutdown();
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn lzss_create_verify_restore_roundtrip() {
        let root = temp_dir("lzss");
        let wal = root.join("source.wal");
        // Repetitive payload so LZSS actually compresses.
        let mut bytes = Vec::new();
        for i in 0..200 {
            bytes.extend(wal_record(
                1,
                "kv",
                &format!("key{}", i % 7),
                &vec![b'x'; 512],
            ));
        }
        std::fs::write(&wal, &bytes).unwrap();
        let b = fs_backend(&root.join("backups"));
        let opts = CreateOpts {
            compress: Algo::Lzss,
            master: None,
            key_id: None,
            now: T0,
        };
        let id = extract_id(&cmd_create(&b, wal.to_str().unwrap(), &opts).unwrap());
        let stored = b.get(&format!("{id}/wal.bin")).unwrap();
        assert_eq!(&stored[..4], backup_codec::LZSS_MAGIC);
        assert!(
            stored.len() < bytes.len(),
            "lzss should compress repetitive WAL"
        );
        assert!(cmd_verify(&b, &id, None).unwrap().contains("verify: OK"));
        let target = root.join("restored.wal");
        cmd_restore(&b, &id, target.to_str().unwrap(), 4, None).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), bytes);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn lzss_parallel_decompress_matches_serial() {
        let mut data = Vec::new();
        for i in 0..4000 {
            data.extend_from_slice(
                format!("record-{i:06}-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n").as_bytes(),
            );
        }
        let framed = backup_codec::frame_encode(&data, Algo::Lzss).unwrap();
        let serial = backup_codec::lzss_container_decode(&framed, 1).unwrap();
        let parallel = backup_codec::lzss_container_decode(&framed, 8).unwrap();
        assert_eq!(serial, data);
        assert_eq!(parallel, data);
    }

    #[test]
    fn lzss_corrupt_container_fails_closed() {
        let data = vec![b'a'; 200_000];
        let mut framed = backup_codec::frame_encode(&data, Algo::Lzss).unwrap();
        let last = framed.len() - 1;
        framed[last] ^= 0xFF;
        assert!(backup_codec::lzss_container_decode(&framed, 4).is_err());
    }

    #[test]
    fn verify_all_reports_corruption() {
        let root = temp_dir("verifyall");
        let wal = root.join("source.wal");
        make_wal(&wal, 3);
        let b = fs_backend(&root.join("backups"));
        let id1 = extract_id(&cmd_create(&b, wal.to_str().unwrap(), &default_create(T0)).unwrap());
        let _id2 =
            extract_id(&cmd_create(&b, wal.to_str().unwrap(), &default_create(T0 + 1)).unwrap());
        assert!(cmd_verify_all(&b, None)
            .unwrap()
            .contains("verify-all: ok=2 fail=0"));
        // Corrupt one backup's WAL payload.
        let key = format!("{id1}/wal.bin");
        let mut blob = b.get(&key).unwrap();
        let last = blob.len() - 1;
        blob[last] ^= 0xFF;
        b.put(&key, &blob).unwrap();
        let err = cmd_verify_all(&b, None).unwrap_err();
        assert!(err.contains("fail=1"), "{err}");
        assert!(err.contains(&id1), "{err}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn schedule_base_every_creates_full_backups() {
        let root = temp_dir("baseevery");
        let wal = root.join("source.wal");
        make_wal(&wal, 2);
        let b = fs_backend(&root.join("cloud"));
        let opts = ScheduleOpts {
            interval_secs: Some(1),
            cron: None,
            duration_secs: Some(10),
            max_runs: Some(2),
            base_every: Some(1),
            lag_alert_bytes: None,
        };
        let out = cmd_schedule(&b, wal.to_str().unwrap(), "main", &opts).unwrap();
        assert_eq!(out.matches("base: created").count(), 2);
        assert!(out.contains("schedule: finished runs=2"));
        // Two full backups exist (no stream shipping when base_every=1).
        assert!(b.get("main/wal.bin").is_err());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn schedule_lag_alert_fires() {
        let root = temp_dir("lagalert");
        let wal = root.join("source.wal");
        make_wal(&wal, 2);
        let b = fs_backend(&root.join("cloud"));
        // Ship once so the stream exists, then grow the local WAL beyond it.
        ship_at(&b, wal.to_str().unwrap(), "main", T0).unwrap();
        let mut grown = std::fs::read(&wal).unwrap();
        grown.extend(wal_record(1, "kv", "extra", &vec![b'z'; 4096]));
        std::fs::write(&wal, &grown).unwrap();
        let opts = ScheduleOpts {
            interval_secs: Some(1),
            cron: None,
            duration_secs: Some(10),
            max_runs: Some(1),
            base_every: None,
            lag_alert_bytes: Some(0),
        };
        let out = cmd_schedule(&b, wal.to_str().unwrap(), "main", &opts).unwrap();
        assert!(out.contains("ALERT backup_lag"), "{out}");
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn retain_alias_matches_retention() {
        let root = temp_dir("retainalias");
        let b = fs_backend(&root.join("backups"));
        fabricate_backup(&b, "old", &rfc3339(T0 - 40 * 86400));
        fabricate_backup(&b, "new", &rfc3339(T0));
        let out = run(&[
            "retain".to_string(),
            root.join("backups").to_str().unwrap().to_string(),
            "--keep-last".to_string(),
            "1".to_string(),
            "--now".to_string(),
            rfc3339(T0),
        ])
        .unwrap();
        assert!(out.contains("1 kept, 1 deleted"), "{out}");
        let _ = std::fs::remove_dir_all(&root);
    }
}
