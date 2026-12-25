//! `polydb-backup` — base backup / verify / list / restore / delete for PolyDB WAL storage,
//! plus V2 incremental WAL shipping and PITR replay (ULYS-361).
//!
//! Pure standard library (no crates.io dependencies).
//!
//!   create   — snapshot a WAL file + SHA-256 manifest (base backup)
//!   list     — list completed backups in a backup directory
//!   verify   — recompute SHA-256 and compare against the recorded manifest
//!   restore  — copy a backed-up WAL file to an output directory
//!   delete   — remove a completed backup
//!   ship     — incrementally ship newly appended WAL bytes to a backup stream
//!   replay   — PITR: replay a shipped stream up to a byte offset (LSN analog)
//!   cloud    — create/list/get/delete base backups on an object store (ULYS-359)
//!
//! V1 (create/list/verify/restore/delete) is the skeleton for ULYS-357.
//! `ship`/`replay` deliver ULYS-361: incremental WAL shipping and point-in-time
//! recovery on the local filesystem. Cloud object-store (S3/GCS/Azure) is ULYS-359,
//! KMS envelope encryption is ULYS-360; both can wrap this stream format later.
//!
//! V2-cloud (ULYS-359): `cloud create/list/get/delete` store base backups on the
//! polydb::object_store abstraction with the same <id>/{wal.bin,manifest,sha256.txt}
//! layout. Backends: fs (bucket = root dir) and memory (process-local, tests/demos)
//! work offline; s3/gcs/azure fail closed until the cloud adapter + P2.5 credentials
//! land (tracked as a follow-up under ULYS-357).
//!
//! WAL format (src/store.rs): frames of [MAGIC "PDB1"][len u32 LE][payload][crc32 u32 LE].
//! `ship` copies only bytes appended since the last shipment (position tracked in a
//! `.ship/<stream-id>/state` sidecar). `replay` parses frames with CRC validation
//! (fail-closed on torn/corrupt tail) and stops at --to-offset, which is the precise
//! PITR control. WAL frames carry no timestamp, so `--to-timestamp` PITR requires a
//! per-record timestamp format change (P3) and is intentionally not implemented here.
//!
//! Backup layout: `<backup-dir>/<id>/{manifest, wal.bin, sha256.txt}`.
//! Stream layout: `<backup-dir>/.ship/<stream-id>/{state, wal.bin}` where
//! stream-id = SHA-256 of the source WAL's canonical path.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use polydb::object_store::{CloudObjectStore, FsObjectStore, MemoryObjectStore, ObjectStore};

const BACKUP_FORMAT: &str = "base_backup_v1";
const STREAM_FORMAT: &str = "wal_ship_v1";
const WAL_MAGIC: &[u8; 4] = b"PDB1";
const MANIFEST_NAME: &str = "manifest";
const WAL_COPY_NAME: &str = "wal.bin";
const CHECKSUM_NAME: &str = "sha256.txt";
const SHIP_DIR_NAME: &str = ".ship";
const SHIP_WAL_NAME: &str = "wal.bin";
const SHIP_STATE_NAME: &str = "state";

type Result<T> = std::result::Result<T, String>;

fn usage() -> &'static str {
    "Usage:\n  polydb-backup create <wal-path> <backup-dir>\n  polydb-backup list <backup-dir>\n  polydb-backup verify <backup-dir> <backup-id>\n  polydb-backup restore <backup-dir> <backup-id> <out-dir>\n  polydb-backup delete <backup-dir> <backup-id>\n  polydb-backup ship <wal-path> <backup-dir>\n  polydb-backup replay <backup-dir> <stream-id> <out-dir> [--to-offset N]\n  polydb-backup cloud create --storage <fs|memory|s3|gcs|azure> --bucket <name> --wal <path>\n  polydb-backup cloud list   --storage <fs|memory|s3|gcs|azure> --bucket <name>\n  polydb-backup cloud get    --storage <fs|memory|s3|gcs|azure> --bucket <name> --key <key> --out <path>\n  polydb-backup cloud delete --storage <fs|memory|s3|gcs|azure> --bucket <name> --key <key>\n\ncloud backends: fs treats --bucket as the root directory; memory is process-local\n(tests/demos only). s3/gcs/azure fail closed until the cloud adapter and P2.5\ncredentials are available.\n"
}

// ---------- SHA-256 (pure std, FIPS 180-4) ----------

const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

fn rotr(x: u32, n: u32) -> u32 {
    x.rotate_right(n)
}

struct Sha256 {
    h: [u32; 8],
    buffer: [u8; 64],
    buffer_len: usize,
    total_len: u64,
}

impl Sha256 {
    fn new() -> Self {
        Sha256 {
            h: [
                0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
                0x5be0cd19,
            ],
            buffer: [0; 64],
            buffer_len: 0,
            total_len: 0,
        }
    }

    fn update(&mut self, data: &[u8]) {
        self.total_len = self.total_len.wrapping_add(data.len() as u64);
        let mut data = data;
        if self.buffer_len > 0 && self.buffer_len + data.len() >= 64 {
            let take = 64 - self.buffer_len;
            self.buffer[self.buffer_len..][..take].copy_from_slice(&data[..take]);
            let block = self.buffer; // [u8; 64] is Copy; compress borrows the local, not self
            self.compress(&block);
            self.buffer_len = 0;
            data = &data[take..];
        }
        while data.len() >= 64 {
            let (block, rest) = data.split_at(64);
            self.compress(block.try_into().unwrap());
            data = rest;
        }
        self.buffer[self.buffer_len..][..data.len()].copy_from_slice(data);
        self.buffer_len += data.len();
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = rotr(w[i - 15], 7) ^ rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
            let s1 = rotr(w[i - 2], 17) ^ rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.h;
        for i in 0..64 {
            let s1 = rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);
            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }
        self.h[0] = self.h[0].wrapping_add(a);
        self.h[1] = self.h[1].wrapping_add(b);
        self.h[2] = self.h[2].wrapping_add(c);
        self.h[3] = self.h[3].wrapping_add(d);
        self.h[4] = self.h[4].wrapping_add(e);
        self.h[5] = self.h[5].wrapping_add(f);
        self.h[6] = self.h[6].wrapping_add(g);
        self.h[7] = self.h[7].wrapping_add(h);
    }

    fn finalize(mut self) -> [u8; 32] {
        let bit_len = self.total_len.wrapping_mul(8);
        self.update(&[0x80]);
        if self.buffer_len > 56 {
            self.update(&[0u8; 64][..64 - self.buffer_len]);
        }
        while self.buffer_len < 56 {
            self.update(&[0]);
        }
        self.update(&bit_len.to_be_bytes());
        let mut out = [0u8; 32];
        for i in 0..8 {
            out[i * 4..i * 4 + 4].copy_from_slice(&self.h[i].to_be_bytes());
        }
        out
    }
}

fn sha256_of(bytes: &[u8]) -> [u8; 32] {
    let mut s = Sha256::new();
    s.update(bytes);
    s.finalize()
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push_str(&format!("{:02x}", b));
    }
    s
}

// ---------- time ----------

fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as u32, d as u32)
}

fn rfc3339(secs: u64, nanos: u32) -> String {
    let days = secs / 86400;
    let rem = secs % 86400;
    let (y, m, d) = civil_from_days(days as i64);
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:09}Z",
        y, m, d, hh, mm, ss, nanos
    )
}

fn compact_ts(secs: u64) -> String {
    let days = secs / 86400;
    let rem = secs % 86400;
    let (y, m, d) = civil_from_days(days as i64);
    let hh = rem / 3600;
    let mm = (rem % 3600) / 60;
    let ss = rem % 60;
    format!("{:04}{:02}{:02}T{:02}{:02}{:02}Z", y, m, d, hh, mm, ss)
}

fn backup_id() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    format!("{}-{}", compact_ts(now.as_secs()), now.subsec_nanos())
}

// ---------- manifest ----------

fn manifest_string(fields: &BTreeMap<String, String>) -> String {
    let mut content = String::new();
    for (k, v) in fields {
        content.push_str(k);
        content.push('=');
        content.push_str(v);
        content.push('\n');
    }
    content
}

fn parse_manifest(content: &str) -> BTreeMap<String, String> {
    let mut fields = BTreeMap::new();
    for line in content.lines() {
        if let Some((k, v)) = line.split_once('=') {
            fields.insert(k.to_string(), v.to_string());
        }
    }
    fields
}

fn checksum_string(digest_hex: &str) -> String {
    format!("{digest_hex}  {WAL_COPY_NAME}\n")
}

fn write_manifest(dir: &Path, fields: &BTreeMap<String, String>) -> Result<()> {
    fs::write(dir.join(MANIFEST_NAME), manifest_string(fields))
        .map_err(|e| format!("write manifest: {e}"))
}

fn read_manifest(dir: &Path) -> Result<BTreeMap<String, String>> {
    let content =
        fs::read_to_string(dir.join(MANIFEST_NAME)).map_err(|e| format!("read manifest: {e}"))?;
    Ok(parse_manifest(&content))
}

fn backup_subdir(backup_dir: &Path, id: &str) -> PathBuf {
    backup_dir.join(id)
}

fn wal_path_display(p: &Path) -> String {
    match p.to_str() {
        Some(s) => s.to_string(),
        None => p.to_string_lossy().to_string(),
    }
}

// ---------- commands ----------

struct BackupPayload {
    id: String,
    created_at: String,
    bytes: Vec<u8>,
    digest_hex: String,
    fields: BTreeMap<String, String>,
}

/// Read + hash a source WAL and build the base-backup metadata. Shared by the
/// local `create` and the object-store `cloud create` so both write the same
/// manifest/checksum layout.
fn build_backup_payload(wal_path: &Path) -> Result<BackupPayload> {
    if !wal_path.is_file() {
        return Err(format!("source WAL not found: {}", wal_path.display()));
    }
    let mut file = File::open(wal_path).map_err(|e| format!("open source WAL: {e}"))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|e| format!("read source WAL: {e}"))?;
    let digest_hex = hex_encode(&sha256_of(&bytes));

    let magic = if bytes.len() >= 4 {
        String::from_utf8_lossy(&bytes[..4]).to_string()
    } else {
        "<short>".to_string()
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let id = backup_id();
    let created_at = rfc3339(now.as_secs(), now.subsec_nanos());

    let mut fields = BTreeMap::new();
    fields.insert("id".into(), id.clone());
    fields.insert("created_at".into(), created_at.clone());
    fields.insert("format".into(), BACKUP_FORMAT.into());
    fields.insert("source".into(), wal_path_display(wal_path));
    fields.insert("source_sha256".into(), digest_hex.clone());
    fields.insert("source_size".into(), bytes.len().to_string());
    fields.insert("magic".into(), magic);
    Ok(BackupPayload {
        id,
        created_at,
        bytes,
        digest_hex,
        fields,
    })
}

fn cmd_create(wal_path: &Path, backup_dir: &Path) -> Result<()> {
    let p = build_backup_payload(wal_path)?;
    let dest = backup_subdir(backup_dir, &p.id);
    fs::create_dir_all(&dest).map_err(|e| format!("create backup dir: {e}"))?;
    fs::write(dest.join(WAL_COPY_NAME), &p.bytes).map_err(|e| format!("write wal.bin: {e}"))?;
    fs::write(dest.join(CHECKSUM_NAME), checksum_string(&p.digest_hex))
        .map_err(|e| format!("write checksums: {e}"))?;
    write_manifest(&dest, &p.fields)?;
    println!(
        "backup created: id={} created_at={} source={} size={} sha256={}",
        p.id,
        p.created_at,
        wal_path.display(),
        p.bytes.len(),
        p.digest_hex
    );
    Ok(())
}

fn cmd_list(backup_dir: &Path) -> Result<()> {
    if !backup_dir.is_dir() {
        return Err(format!("backup dir not found: {}", backup_dir.display()));
    }
    let mut backups: BTreeMap<String, PathBuf> = BTreeMap::new();
    for entry in fs::read_dir(backup_dir).map_err(|e| format!("read backup dir: {e}"))? {
        let entry = entry.map_err(|e| format!("read backup entry: {e}"))?;
        let path = entry.path();
        if path.is_dir() {
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                if name.starts_with('.') {
                    continue; // internal stream dir, not a backup
                }
                backups.insert(name.to_string(), path);
            }
        }
    }
    if backups.is_empty() {
        println!("no backups");
        return Ok(());
    }
    println!(
        "{:<28} {:<28} {:<10} {}",
        "id", "created_at", "size", "source"
    );
    println!("{}", "-".repeat(90));
    for (id, path) in &backups {
        let fields = read_manifest(path).map_err(|e| format!("read manifest for {id}: {e}"))?;
        let created_at = fields.get("created_at").map(|s| s.as_str()).unwrap_or("-");
        let size = fields.get("source_size").map(|s| s.as_str()).unwrap_or("-");
        let source = fields.get("source").map(|s| s.as_str()).unwrap_or("-");
        println!("{:<28} {:<28} {:<10} {}", id, created_at, size, source);
    }
    Ok(())
}

fn cmd_verify(backup_dir: &Path, id: &str) -> Result<()> {
    let dest = backup_subdir(backup_dir, id);
    if !dest.is_dir() {
        return Err(format!("backup not found: {}", dest.display()));
    }
    let fields = read_manifest(&dest)?;
    let expected_sha = fields
        .get("source_sha256")
        .ok_or_else(|| format!("manifest missing source_sha256 for {id}"))?;
    let expected_size: usize = fields
        .get("source_size")
        .ok_or_else(|| format!("manifest missing source_size for {id}"))?
        .parse()
        .map_err(|e| format!("invalid source_size in manifest: {e}"))?;

    let wal_path = dest.join(WAL_COPY_NAME);
    let bytes = fs::read(&wal_path).map_err(|e| format!("read wal.bin: {e}"))?;
    if bytes.len() != expected_size {
        return Err(format!(
            "size mismatch for {id}: manifest={} actual={}",
            expected_size,
            bytes.len()
        ));
    }
    let actual = hex_encode(&sha256_of(&bytes));
    if actual != *expected_sha {
        return Err(format!(
            "sha256 mismatch for {id}: manifest={expected_sha} actual={actual}"
        ));
    }

    let sidecar = fs::read_to_string(dest.join(CHECKSUM_NAME)).ok();
    let sidecar_ok = sidecar.as_ref().map_or(false, |s| {
        s.starts_with(&format!("{expected_sha}  {WAL_COPY_NAME}"))
    });

    println!(
        "verify OK: id={} sha256={} size={} sidecar={}",
        id,
        actual,
        bytes.len(),
        sidecar_ok
    );
    Ok(())
}

fn cmd_restore(backup_dir: &Path, id: &str, out_dir: &Path) -> Result<()> {
    let dest = backup_subdir(backup_dir, id);
    if !dest.is_dir() {
        return Err(format!("backup not found: {}", dest.display()));
    }
    let _fields = read_manifest(&dest)?;
    let bytes = fs::read(dest.join(WAL_COPY_NAME)).map_err(|e| format!("read wal.bin: {e}"))?;
    fs::create_dir_all(out_dir).map_err(|e| format!("create out dir: {e}"))?;
    let out_path = out_dir.join(format!("{id}.wal"));
    fs::write(&out_path, &bytes).map_err(|e| format!("write restored wal: {e}"))?;
    println!(
        "restore OK: id={} out={} size={}",
        id,
        out_path.display(),
        bytes.len()
    );
    Ok(())
}

fn cmd_delete(backup_dir: &Path, id: &str) -> Result<()> {
    if id.starts_with('.') {
        return Err(format!(
            "refusing to operate on internal stream directory: {id}"
        ));
    }
    let dest = backup_subdir(backup_dir, id);
    if !dest.is_dir() {
        return Err(format!("backup not found: {}", dest.display()));
    }
    fs::remove_dir_all(&dest).map_err(|e| format!("delete backup: {e}"))?;
    println!("delete OK: id={}", id);
    Ok(())
}

// ---------- V2: incremental WAL shipping ----------

fn stream_id(wal_path: &Path) -> Result<String> {
    // Canonicalize without fs::canonicalize: it can hang on some mount points
    // (e.g. scratch temp dirs); a normalized absolute path is sufficient for a
    // stable, deterministic stream id.
    let abs = if wal_path.is_absolute() {
        wal_path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| format!("current dir: {e}"))?
            .join(wal_path)
    };
    let mut norm = PathBuf::new();
    for c in abs.components() {
        match c {
            std::path::Component::ParentDir => {
                norm.pop();
            }
            std::path::Component::CurDir => {}
            c => norm.push(c.as_os_str()),
        }
    }
    Ok(hex_encode(&sha256_of(norm.to_string_lossy().as_bytes())))
}

fn ship_stream_dir(backup_dir: &Path, stream_id: &str) -> PathBuf {
    backup_dir.join(SHIP_DIR_NAME).join(stream_id)
}

fn read_ship_state(dir: &Path) -> usize {
    let mut offset: usize = 0;
    if let Ok(content) = fs::read_to_string(dir.join(SHIP_STATE_NAME)) {
        for line in content.lines() {
            if let Some((k, v)) = line.split_once('=') {
                if k == "offset" {
                    offset = v.parse().unwrap_or(0);
                }
            }
        }
    }
    offset
}

fn write_ship_state(dir: &Path, offset: usize, sha256: &str, source: &Path) -> Result<()> {
    let mut content = String::new();
    content.push_str(&format!("format={}\n", STREAM_FORMAT));
    content.push_str(&format!("offset={}\n", offset));
    content.push_str(&format!("sha256={}\n", sha256));
    content.push_str(&format!("source={}\n", source.display()));
    fs::create_dir_all(dir).map_err(|e| format!("create ship state dir: {e}"))?;
    fs::write(dir.join(SHIP_STATE_NAME), content).map_err(|e| format!("write ship state: {e}"))
}

fn append_ship(wal_bytes: &[u8], stream_dir: &Path, offset: usize) -> Result<(usize, String)> {
    fs::create_dir_all(stream_dir).map_err(|e| format!("create ship dir: {e}"))?;
    let wal_path = stream_dir.join(SHIP_WAL_NAME);
    let mut file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&wal_path)
        .map_err(|e| format!("open ship wal: {e}"))?;
    file.write_all(&wal_bytes[offset..])
        .map_err(|e| format!("append ship wal: {e}"))?;
    file.sync_all().map_err(|e| format!("sync ship wal: {e}"))?;
    drop(file);
    let shipped = fs::read(&wal_path).map_err(|e| format!("read shipped wal: {e}"))?;
    let digest = hex_encode(&sha256_of(&shipped));
    Ok((shipped.len(), digest))
}

fn cmd_ship(wal_path: &Path, backup_dir: &Path) -> Result<()> {
    if !wal_path.is_file() {
        return Err(format!("source WAL not found: {}", wal_path.display()));
    }
    let mut file = File::open(wal_path).map_err(|e| format!("open source WAL: {e}"))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|e| format!("read source WAL: {e}"))?;
    let id = stream_id(wal_path)?;
    let stream_dir = ship_stream_dir(backup_dir, &id);
    let offset = read_ship_state(&stream_dir);
    if bytes.len() < offset {
        return Err(format!(
            "source WAL truncated since last shipment: source={} shipped_offset={}",
            bytes.len(),
            offset
        ));
    }
    if bytes.len() == offset {
        println!("ship up to date: stream={id} offset={offset} new_bytes=0");
        return Ok(());
    }
    let (total, digest) = append_ship(&bytes, &stream_dir, offset)?;
    write_ship_state(&stream_dir, total, &digest, wal_path)?;
    println!(
        "ship OK: stream={id} offset={offset}->{total} new_bytes={} sha256={digest}",
        total - offset
    );
    Ok(())
}

// ---------- V2: PITR replay ----------

fn crc32(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &b in bytes {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB88320 & mask);
        }
    }
    !crc
}

fn parse_wal_frames(bytes: &[u8], limit: Option<usize>) -> Result<(Vec<u8>, usize)> {
    let mut cursor = 0usize;
    let mut out = Vec::new();
    let mut records = 0usize;
    while cursor < bytes.len() {
        if let Some(limit) = limit {
            if cursor >= limit {
                break;
            }
        }
        if bytes.len() - cursor < 12 {
            return Err(format!(
                "replay fail-closed: truncated frame header at offset {cursor}"
            ));
        }
        if &bytes[cursor..cursor + 4] != WAL_MAGIC {
            return Err(format!(
                "replay fail-closed: invalid WAL magic at offset {cursor}"
            ));
        }
        let n = u32::from_le_bytes(bytes[cursor + 4..cursor + 8].try_into().unwrap()) as usize;
        let frame_end = cursor
            .checked_add(8)
            .and_then(|v| v.checked_add(n))
            .and_then(|v| v.checked_add(4))
            .ok_or_else(|| {
                format!("replay fail-closed: frame length overflow at offset {cursor}")
            })?;
        if let Some(limit) = limit {
            if frame_end > limit {
                break; // PITR point reached mid-frame: fail closed, do not apply a partial frame
            }
        }
        if n > 4 * 1024 * 1024 || bytes.len() < frame_end {
            return Err(format!(
                "replay fail-closed: truncated or oversized frame at offset {cursor}"
            ));
        }
        let payload = &bytes[cursor + 8..cursor + 8 + n];
        let checksum = u32::from_le_bytes(
            bytes[cursor + 8 + n..cursor + 8 + n + 4]
                .try_into()
                .unwrap(),
        );
        if checksum != crc32(payload) {
            return Err(format!(
                "replay fail-closed: CRC mismatch at offset {cursor}"
            ));
        }
        out.extend_from_slice(&bytes[cursor..frame_end]);
        cursor = frame_end;
        records += 1;
    }
    Ok((out, records))
}

fn cmd_replay(
    backup_dir: &Path,
    stream_id: &str,
    out_dir: &Path,
    to_offset: Option<usize>,
) -> Result<()> {
    let stream_dir = ship_stream_dir(backup_dir, stream_id);
    if !stream_dir.is_dir() {
        return Err(format!(
            "backup stream not found: {} (run ship first)",
            stream_dir.display()
        ));
    }
    let bytes =
        fs::read(stream_dir.join(SHIP_WAL_NAME)).map_err(|e| format!("read shipped wal: {e}"))?;
    let stop = to_offset.unwrap_or(bytes.len()).min(bytes.len());
    let (applied, records) = parse_wal_frames(&bytes, Some(stop))?;
    fs::create_dir_all(out_dir).map_err(|e| format!("create out dir: {e}"))?;
    let out_path = out_dir.join(format!("{stream_id}.wal"));
    fs::write(&out_path, &applied).map_err(|e| format!("write replayed wal: {e}"))?;
    println!(
        "replay OK: stream={stream_id} records={records} bytes={} stopped_at_offset={stop}/{}",
        applied.len(),
        bytes.len()
    );
    Ok(())
}

// ---------- V2-cloud: object-store backends (ULYS-359) ----------

/// Process-wide shared memory backend so separate `cloud` calls within one
/// process (e.g. create then list in tests) see the same objects. Memory is
/// ephemeral by design: it never persists across CLI invocations.
struct SharedMemoryStore(&'static MemoryObjectStore);

impl ObjectStore for SharedMemoryStore {
    fn name(&self) -> &str {
        "memory"
    }
    fn put(&self, key: &str, bytes: &[u8]) -> polydb::error::Result<()> {
        self.0.put(key, bytes)
    }
    fn get(&self, key: &str) -> polydb::error::Result<Vec<u8>> {
        self.0.get(key)
    }
    fn exists(&self, key: &str) -> polydb::error::Result<bool> {
        self.0.exists(key)
    }
    fn delete(&self, key: &str) -> polydb::error::Result<()> {
        self.0.delete(key)
    }
    fn list(&self, prefix: &str) -> polydb::error::Result<Vec<String>> {
        self.0.list(prefix)
    }
}

fn shared_memory_store() -> Box<dyn ObjectStore> {
    static MEMORY: std::sync::OnceLock<MemoryObjectStore> = std::sync::OnceLock::new();
    Box::new(SharedMemoryStore(
        MEMORY.get_or_init(MemoryObjectStore::new),
    ))
}

/// A bucket-scoped view over an ObjectStore. For `fs` the bucket is the root
/// directory and keys pass through unchanged; for other backends the bucket
/// name is a key prefix (`<bucket>/`).
struct BucketStore {
    store: Box<dyn ObjectStore>,
    prefix: String,
}

impl BucketStore {
    fn full_key(&self, key: &str) -> String {
        format!("{}{}", self.prefix, key)
    }
    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        self.store
            .put(&self.full_key(key), bytes)
            .map_err(|e| e.to_string())
    }
    fn get(&self, key: &str) -> Result<Vec<u8>> {
        self.store
            .get(&self.full_key(key))
            .map_err(|e| e.to_string())
    }
    fn delete(&self, key: &str) -> Result<()> {
        self.store
            .delete(&self.full_key(key))
            .map_err(|e| e.to_string())
    }
    /// Bucket-relative keys, sorted.
    fn list(&self) -> Result<Vec<String>> {
        let keys = self.store.list(&self.prefix).map_err(|e| e.to_string())?;
        Ok(keys
            .into_iter()
            .map(|k| match k.strip_prefix(&self.prefix) {
                Some(rest) => rest.to_string(),
                None => k,
            })
            .collect())
    }
}

fn bucket_store(storage: &str, bucket: &str) -> Result<BucketStore> {
    if bucket.is_empty() {
        return Err("bucket must not be empty".into());
    }
    let (store, prefix): (Box<dyn ObjectStore>, String) = match storage {
        "fs" => (Box::new(FsObjectStore::new(bucket)), String::new()),
        "memory" => (shared_memory_store(), format!("{bucket}/")),
        "s3" | "gcs" | "azure" => (
            Box::new(CloudObjectStore::new(storage)),
            format!("{bucket}/"),
        ),
        other => {
            return Err(format!(
                "unknown storage provider: {other} (expected fs|memory|s3|gcs|azure)"
            ))
        }
    };
    Ok(BucketStore { store, prefix })
}

struct CloudFlags {
    storage: String,
    bucket: String,
    wal: Option<String>,
    key: Option<String>,
    out: Option<String>,
}

fn parse_cloud_flags(args: &[String]) -> Result<CloudFlags> {
    let mut storage = None;
    let mut bucket = None;
    let mut wal = None;
    let mut key = None;
    let mut out = None;
    let mut i = 0;
    while i < args.len() {
        let flag = args[i].as_str();
        let value = args.get(i + 1).cloned();
        match (flag, value) {
            ("--storage", Some(v)) => storage = Some(v),
            ("--bucket", Some(v)) => bucket = Some(v),
            ("--wal", Some(v)) => wal = Some(v),
            ("--key", Some(v)) => key = Some(v),
            ("--out", Some(v)) => out = Some(v),
            (f, Some(_)) => return Err(format!("unknown cloud flag: {f}")),
            (f, None) => return Err(format!("cloud flag {f} requires a value")),
        }
        i += 2;
    }
    Ok(CloudFlags {
        storage: storage.ok_or("cloud requires --storage <fs|memory|s3|gcs|azure>")?,
        bucket: bucket.ok_or("cloud requires --bucket <name>")?,
        wal,
        key,
        out,
    })
}

fn cloud_create(flags: &CloudFlags) -> Result<()> {
    let wal = flags
        .wal
        .as_ref()
        .ok_or("cloud create requires --wal <path>")?;
    let store = bucket_store(&flags.storage, &flags.bucket)?;
    let p = build_backup_payload(Path::new(wal))?;
    store.put(&format!("{}/{WAL_COPY_NAME}", p.id), &p.bytes)?;
    store.put(
        &format!("{}/{MANIFEST_NAME}", p.id),
        manifest_string(&p.fields).as_bytes(),
    )?;
    store.put(
        &format!("{}/{CHECKSUM_NAME}", p.id),
        checksum_string(&p.digest_hex).as_bytes(),
    )?;
    println!(
        "cloud backup created: storage={} bucket={} id={} created_at={} size={} sha256={}",
        flags.storage,
        flags.bucket,
        p.id,
        p.created_at,
        p.bytes.len(),
        p.digest_hex
    );
    Ok(())
}

/// Backup id -> manifest fields, discovered from `<id>/manifest` objects.
fn cloud_backup_entries(store: &BucketStore) -> Result<BTreeMap<String, BTreeMap<String, String>>> {
    let mut entries = BTreeMap::new();
    for key in store.list()? {
        if let Some((id, rest)) = key.split_once('/') {
            if rest == MANIFEST_NAME {
                let bytes = store.get(&key)?;
                let content = String::from_utf8_lossy(&bytes);
                entries.insert(id.to_string(), parse_manifest(&content));
            }
        }
    }
    Ok(entries)
}

fn cloud_list(flags: &CloudFlags) -> Result<()> {
    let store = bucket_store(&flags.storage, &flags.bucket)?;
    let entries = cloud_backup_entries(&store)?;
    if entries.is_empty() {
        println!("no backups");
        return Ok(());
    }
    println!(
        "{:<28} {:<28} {:<10} {}",
        "id", "created_at", "size", "source"
    );
    println!("{}", "-".repeat(90));
    for (id, fields) in &entries {
        let created_at = fields.get("created_at").map(|s| s.as_str()).unwrap_or("-");
        let size = fields.get("source_size").map(|s| s.as_str()).unwrap_or("-");
        let source = fields.get("source").map(|s| s.as_str()).unwrap_or("-");
        println!("{:<28} {:<28} {:<10} {}", id, created_at, size, source);
    }
    Ok(())
}

fn cloud_get(flags: &CloudFlags) -> Result<()> {
    let key = flags
        .key
        .as_ref()
        .ok_or("cloud get requires --key <object-key>")?;
    let out = flags
        .out
        .as_ref()
        .ok_or("cloud get requires --out <path>")?;
    let store = bucket_store(&flags.storage, &flags.bucket)?;
    let bytes = store.get(key)?;
    let out_path = Path::new(out);
    if let Some(parent) = out_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("create out dir: {e}"))?;
    }
    fs::write(out_path, &bytes).map_err(|e| format!("write object: {e}"))?;
    println!(
        "cloud get OK: storage={} bucket={} key={} out={} size={}",
        flags.storage,
        flags.bucket,
        key,
        out_path.display(),
        bytes.len()
    );
    Ok(())
}

fn cloud_delete(flags: &CloudFlags) -> Result<()> {
    let key = flags
        .key
        .as_ref()
        .ok_or("cloud delete requires --key <object-key>")?;
    let store = bucket_store(&flags.storage, &flags.bucket)?;
    store.delete(key)?;
    println!(
        "cloud delete OK: storage={} bucket={} key={}",
        flags.storage, flags.bucket, key
    );
    Ok(())
}

// ---------- entry ----------

fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 2 {
        return Err(usage().into());
    }
    match args[1].as_str() {
        "create" if args.len() == 4 => cmd_create(Path::new(&args[2]), Path::new(&args[3])),
        "list" if args.len() == 3 => cmd_list(Path::new(&args[2])),
        "verify" if args.len() == 4 => cmd_verify(Path::new(&args[2]), &args[3]),
        "restore" if args.len() == 5 => {
            cmd_restore(Path::new(&args[2]), &args[3], Path::new(&args[4]))
        }
        "delete" if args.len() == 4 => cmd_delete(Path::new(&args[2]), &args[3]),
        "ship" if args.len() == 4 => cmd_ship(Path::new(&args[2]), Path::new(&args[3])),
        "replay" if args.len() == 5 => {
            cmd_replay(Path::new(&args[2]), &args[3], Path::new(&args[4]), None)
        }
        "replay" if args.len() == 7 && args[5] == "--to-offset" => {
            let offset = args[6]
                .parse::<usize>()
                .map_err(|e| format!("invalid --to-offset: {e}"))?;
            cmd_replay(
                Path::new(&args[2]),
                &args[3],
                Path::new(&args[4]),
                Some(offset),
            )
        }
        "cloud" if args.len() >= 3 => {
            let flags = parse_cloud_flags(&args[3..])?;
            match args[2].as_str() {
                "create" => cloud_create(&flags),
                "list" => cloud_list(&flags),
                "get" => cloud_get(&flags),
                "delete" => cloud_delete(&flags),
                other => Err(format!("unknown cloud subcommand: {other}")),
            }
        }
        _ => Err(usage().into()),
    }
}

fn main() {
    if let Err(error) = run() {
        eprintln!("ERROR: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(op: u8, ns: &str, key: &str, value: &[u8]) -> Vec<u8> {
        let mut payload = Vec::new();
        payload.push(op);
        payload.extend_from_slice(&(ns.len() as u16).to_le_bytes());
        payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
        payload.extend_from_slice(&(value.len() as u32).to_le_bytes());
        payload.extend_from_slice(ns.as_bytes());
        payload.extend_from_slice(key.as_bytes());
        payload.extend_from_slice(value);
        let crc = crc32(&payload);
        let mut out = Vec::new();
        out.extend_from_slice(WAL_MAGIC);
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&payload);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    fn wal_with(records: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        for r in records {
            out.extend_from_slice(r);
        }
        out
    }

    fn tempdir() -> PathBuf {
        static NEXT_DIR: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = NEXT_DIR.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("polydb-backup-test-{}-{}", std::process::id(), n));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn stream_id_of(wal: &Path) -> String {
        // Must match production `stream_id` (canonicalize returns \\?\ verbatim-prefixed
        // paths in this environment and can fail with NotFound on fresh temp files).
        stream_id(wal).expect("stream id")
    }

    #[test]
    fn sha256_empty_string() {
        let digest = sha256_of(b"");
        assert_eq!(
            hex_encode(&digest),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn sha256_abc() {
        let digest = sha256_of(b"abc");
        assert_eq!(
            hex_encode(&digest),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn create_list_verify_restore_delete_roundtrip() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        {
            let mut f = File::create(&wal).unwrap();
            f.write_all(b"PDB1fake-wal-content-for-backup-test")
                .unwrap();
        }
        let backup_dir = root.join("backups");

        cmd_create(&wal, &backup_dir).unwrap();
        let mut ids: Vec<String> = fs::read_dir(&backup_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(ids.len(), 1);
        let id = ids.pop().unwrap();

        cmd_list(&backup_dir).unwrap();
        cmd_verify(&backup_dir, &id).unwrap();

        let out_dir = root.join("restored");
        cmd_restore(&backup_dir, &id, &out_dir).unwrap();
        let restored = fs::read(out_dir.join(format!("{id}.wal"))).unwrap();
        assert_eq!(restored, b"PDB1fake-wal-content-for-backup-test");

        {
            let mut f = File::create(backup_dir.join(&id).join(WAL_COPY_NAME)).unwrap();
            f.write_all(b"tampered").unwrap();
        }
        assert!(cmd_verify(&backup_dir, &id).is_err());

        cmd_delete(&backup_dir, &id).unwrap();
        assert!(backup_dir.read_dir().unwrap().next().is_none());
    }

    #[test]
    fn ship_increments_only_new_bytes() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        let backup_dir = root.join("backups");
        let part1 = wal_with(&[frame(1, "ns", "k1", b"v1")]);
        fs::write(&wal, &part1).unwrap();
        cmd_ship(&wal, &backup_dir).unwrap();

        let id = stream_id_of(&wal);
        let stream_dir = backup_dir.join(SHIP_DIR_NAME).join(&id);
        let shipped = fs::read(stream_dir.join(SHIP_WAL_NAME)).unwrap();
        assert_eq!(shipped, part1);

        let part2 = wal_with(&[frame(1, "ns", "k2", b"v2")]);
        let all: Vec<u8> = [part1.as_slice(), part2.as_slice()].concat();
        fs::write(&wal, &all).unwrap();

        cmd_ship(&wal, &backup_dir).unwrap();
        let shipped2 = fs::read(stream_dir.join(SHIP_WAL_NAME)).unwrap();
        assert_eq!(shipped2, all);

        let state = fs::read_to_string(stream_dir.join(SHIP_STATE_NAME)).unwrap();
        assert!(state.contains(&format!("offset={}", all.len())));
    }

    #[test]
    fn ship_up_to_date_is_noop() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        let backup_dir = root.join("backups");
        let part1 = wal_with(&[frame(1, "ns", "k1", b"v1")]);
        fs::write(&wal, &part1).unwrap();
        cmd_ship(&wal, &backup_dir).unwrap();
        cmd_ship(&wal, &backup_dir).unwrap(); // second shipment: nothing new
        let id = stream_id_of(&wal);
        let stream_dir = backup_dir.join(SHIP_DIR_NAME).join(&id);
        let shipped = fs::read(stream_dir.join(SHIP_WAL_NAME)).unwrap();
        assert_eq!(shipped, part1);
    }

    #[test]
    fn ship_truncated_source_errors() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        let backup_dir = root.join("backups");
        let part1 = wal_with(&[frame(1, "ns", "k1", b"v1")]);
        fs::write(&wal, &part1).unwrap();
        cmd_ship(&wal, &backup_dir).unwrap();
        fs::write(&wal, b"PDB1short").unwrap();
        assert!(cmd_ship(&wal, &backup_dir).is_err());
    }

    #[test]
    fn replay_pitr_full_and_to_offset() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        let backup_dir = root.join("backups");
        let r1 = frame(1, "ns", "k1", b"v1");
        let r2 = frame(1, "ns", "k2", b"v2");
        let all = wal_with(&[r1.clone(), r2.clone()]);
        fs::write(&wal, &all).unwrap();
        cmd_ship(&wal, &backup_dir).unwrap();

        let id = stream_id_of(&wal);
        let out = root.join("out");
        cmd_replay(&backup_dir, &id, &out, None).unwrap();
        let replayed = fs::read(out.join(format!("{id}.wal"))).unwrap();
        assert_eq!(replayed, all);

        // PITR stop right before r2: only r1 applied
        let r2_start = r1.len();
        cmd_replay(&backup_dir, &id, &root.join("out2"), Some(r2_start)).unwrap();
        let partial = fs::read(root.join("out2").join(format!("{id}.wal"))).unwrap();
        assert_eq!(partial, r1);

        // PITR stop mid-frame: fail closed, partial frame not applied
        let mid = r2_start + 3;
        cmd_replay(&backup_dir, &id, &root.join("out3"), Some(mid)).unwrap();
        let partial2 = fs::read(root.join("out3").join(format!("{id}.wal"))).unwrap();
        assert_eq!(partial2, r1);
    }

    #[test]
    fn replay_tampered_shipped_wal_fails() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        let backup_dir = root.join("backups");
        let all = wal_with(&[frame(1, "ns", "k1", b"v1")]);
        fs::write(&wal, &all).unwrap();
        cmd_ship(&wal, &backup_dir).unwrap();

        let id = stream_id_of(&wal);
        let stream_dir = backup_dir.join(SHIP_DIR_NAME).join(&id);
        let mut shipped = fs::read(stream_dir.join(SHIP_WAL_NAME)).unwrap();
        shipped[8] ^= 0xFF; // corrupt inside first payload
        fs::write(stream_dir.join(SHIP_WAL_NAME), &shipped).unwrap();

        assert!(cmd_replay(&backup_dir, &id, &root.join("out"), None).is_err());
    }

    #[test]
    fn replay_missing_stream_errors() {
        let root = tempdir();
        let backup_dir = root.join("backups");
        assert!(cmd_replay(&backup_dir, "nonexistent-stream", &root.join("out"), None).is_err());
    }

    #[test]
    fn rfc3339_roundtrip_shape() {
        let s = rfc3339(1734593400, 123456789);
        assert!(s.ends_with("Z"));
        assert_eq!(s.len(), 30); // YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ
    }

    fn cloud_args(pairs: &[(&str, &str)]) -> Vec<String> {
        pairs
            .iter()
            .flat_map(|(k, v)| [k.to_string(), v.to_string()])
            .collect()
    }

    #[test]
    fn cloud_fs_create_list_get_delete_roundtrip() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        let content = b"PDB1cloud-fs-wal-bytes";
        fs::write(&wal, content).unwrap();
        let bucket = root.join("cloudroot");
        let bucket_str = bucket.to_str().unwrap();

        cloud_create(
            &parse_cloud_flags(&cloud_args(&[
                ("--storage", "fs"),
                ("--bucket", bucket_str),
                ("--wal", wal.to_str().unwrap()),
            ]))
            .unwrap(),
        )
        .unwrap();

        let store = bucket_store("fs", bucket_str).unwrap();
        let entries = cloud_backup_entries(&store).unwrap();
        assert_eq!(entries.len(), 1);
        let (id, fields) = entries.iter().next().unwrap();
        assert_eq!(
            fields.get("source_size").unwrap(),
            &content.len().to_string()
        );
        assert!(fields.get("created_at").unwrap().ends_with('Z'));
        assert_eq!(
            fields.get("source_sha256").unwrap(),
            &hex_encode(&sha256_of(content))
        );

        cloud_list(
            &parse_cloud_flags(&cloud_args(&[
                ("--storage", "fs"),
                ("--bucket", bucket_str),
            ]))
            .unwrap(),
        )
        .unwrap();

        let out = root.join("out").join("downloaded.wal");
        let key = format!("{id}/{WAL_COPY_NAME}");
        cloud_get(
            &parse_cloud_flags(&cloud_args(&[
                ("--storage", "fs"),
                ("--bucket", bucket_str),
                ("--key", key.as_str()),
                ("--out", out.to_str().unwrap()),
            ]))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(fs::read(&out).unwrap(), content);

        for name in [WAL_COPY_NAME, MANIFEST_NAME, CHECKSUM_NAME] {
            let key = format!("{id}/{name}");
            cloud_delete(
                &parse_cloud_flags(&cloud_args(&[
                    ("--storage", "fs"),
                    ("--bucket", bucket_str),
                    ("--key", key.as_str()),
                ]))
                .unwrap(),
            )
            .unwrap();
        }
        assert!(cloud_backup_entries(&store).unwrap().is_empty());
        assert!(store.list().unwrap().is_empty());
    }

    #[test]
    fn cloud_memory_create_list_get_delete_roundtrip() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        let content = b"PDB1cloud-memory-wal-bytes";
        fs::write(&wal, content).unwrap();
        let bucket = "cloud-memory-roundtrip-bucket";

        cloud_create(
            &parse_cloud_flags(&cloud_args(&[
                ("--storage", "memory"),
                ("--bucket", bucket),
                ("--wal", wal.to_str().unwrap()),
            ]))
            .unwrap(),
        )
        .unwrap();

        // A second call in the same process sees the same shared memory store.
        let store = bucket_store("memory", bucket).unwrap();
        let entries = cloud_backup_entries(&store).unwrap();
        assert_eq!(entries.len(), 1);
        let id = entries.keys().next().unwrap().clone();

        cloud_list(
            &parse_cloud_flags(&cloud_args(&[
                ("--storage", "memory"),
                ("--bucket", bucket),
            ]))
            .unwrap(),
        )
        .unwrap();

        let out = root.join("downloaded.wal");
        let key = format!("{id}/{WAL_COPY_NAME}");
        cloud_get(
            &parse_cloud_flags(&cloud_args(&[
                ("--storage", "memory"),
                ("--bucket", bucket),
                ("--key", key.as_str()),
                ("--out", out.to_str().unwrap()),
            ]))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(fs::read(&out).unwrap(), content);

        // Bucket isolation within the shared store.
        let other = bucket_store("memory", "cloud-memory-other-bucket").unwrap();
        assert!(other.list().unwrap().is_empty());

        for name in [WAL_COPY_NAME, MANIFEST_NAME, CHECKSUM_NAME] {
            let key = format!("{id}/{name}");
            cloud_delete(
                &parse_cloud_flags(&cloud_args(&[
                    ("--storage", "memory"),
                    ("--bucket", bucket),
                    ("--key", key.as_str()),
                ]))
                .unwrap(),
            )
            .unwrap();
        }
        assert!(cloud_backup_entries(&store).unwrap().is_empty());
        assert!(store.list().unwrap().is_empty());
    }

    #[test]
    fn cloud_real_providers_fail_closed() {
        let root = tempdir();
        let wal = root.join("kv.wal");
        fs::write(&wal, b"PDB1x").unwrap();
        for provider in ["s3", "gcs", "azure"] {
            let store = bucket_store(provider, "my-bucket").unwrap();
            assert!(
                store.put("k", b"v").is_err(),
                "{provider} put must fail closed"
            );
            assert!(store.get("k").is_err(), "{provider} get must fail closed");
            assert!(store.list().is_err(), "{provider} list must fail closed");
            assert!(
                store.delete("k").is_err(),
                "{provider} delete must fail closed"
            );
            let err = cloud_create(
                &parse_cloud_flags(&cloud_args(&[
                    ("--storage", provider),
                    ("--bucket", "my-bucket"),
                    ("--wal", wal.to_str().unwrap()),
                ]))
                .unwrap(),
            )
            .unwrap_err();
            assert!(err.contains("Unsupported"), "{provider}: {err}");
        }
    }

    #[test]
    fn cloud_flag_validation() {
        let s = |v: &[&str]| -> Vec<String> { v.iter().map(|x| x.to_string()).collect() };
        assert!(parse_cloud_flags(&s(&["--bucket", "b"])).is_err()); // missing --storage
        assert!(parse_cloud_flags(&s(&["--storage", "fs"])).is_err()); // missing --bucket
        assert!(parse_cloud_flags(&s(&["--storage"])).is_err()); // flag without value
        assert!(
            parse_cloud_flags(&s(&["--storage", "fs", "--bucket", "b", "--bogus", "x"])).is_err()
        );
        assert!(bucket_store("ftp", "b").is_err()); // unknown provider
        assert!(bucket_store("fs", "").is_err()); // empty bucket
        let f = parse_cloud_flags(&s(&["--storage", "fs", "--bucket", "b"])).unwrap();
        assert!(cloud_create(&f).is_err()); // missing --wal
        assert!(cloud_get(&f).is_err()); // missing --key/--out
        assert!(cloud_delete(&f).is_err()); // missing --key
        let f = parse_cloud_flags(&s(&[
            "--storage",
            "fs",
            "--bucket",
            "b",
            "--wal",
            "/nonexistent/kv.wal",
        ]))
        .unwrap();
        assert!(cloud_create(&f).is_err()); // missing source WAL
    }
}
