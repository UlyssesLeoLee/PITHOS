//! P5.7: Cloud object storage abstraction (ULYS-359 / ULYS-357 part 2).
//!
//! Unified object-store interface so backups can target local filesystem,
//! S3, GCS, Azure Blob, or any S3-compatible backend (MinIO) through one
//! abstraction. Pure standard library — no crates.io dependencies.
//!
//!   FsObjectStore        — local directory backend (dev, offline, tests)
//!   MemoryObjectStore    — in-memory backend (tests, offline)
//!   S3ObjectStore        — real S3-compatible backend over HTTP (SigV4);
//!                          works with MinIO and any `http://` S3 endpoint
//!   CloudObjectStore     — provider dispatcher; `s3` + `http://` endpoint is
//!                          live, GCS/Azure/HTTPS return `Unsupported`
//!                          because TLS cannot be implemented in pure std.
//!
//! Object layout: `<prefix>/<key>` stored as a single object. No multipart,
//! no versioning, no lifecycle — those are v2 concerns.
//!
//! Credentials are read from the environment only (design rule: secrets never
//! live in config files): `POLYDB_S3_ACCESS_KEY_ID`,
//! `POLYDB_S3_SECRET_ACCESS_KEY`.

use crate::pg_crypto::{hex_encode, hmac_sha256, sha256};
use crate::{DbError, Result};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn io_err(msg: String) -> std::io::Error {
    std::io::Error::other(msg)
}

/// Unified object store.  Implementations are `Send + Sync` so a single store
/// can be shared across backup / ship / replay workers.
pub trait ObjectStore: Send + Sync {
    /// Human-readable backend name (for logs / audit).
    fn name(&self) -> &str;

    /// Upload `bytes` at `key`, overwriting any existing object.
    fn put(&self, key: &str, bytes: &[u8]) -> Result<()>;

    /// Download the object at `key`.  Err if missing.
    fn get(&self, key: &str) -> Result<Vec<u8>>;

    /// Whether `key` exists.
    fn exists(&self, key: &str) -> Result<bool>;

    /// Delete `key`.  Idempotent — missing key is not an error.
    fn delete(&self, key: &str) -> Result<()>;

    /// List keys under `prefix` (empty string = all), sorted.
    fn list(&self, prefix: &str) -> Result<Vec<String>>;
}

/// Local filesystem backend.  Root directory is created on first `put`.
#[derive(Debug, Clone)]
pub struct FsObjectStore {
    root: PathBuf,
}

impl FsObjectStore {
    pub fn new(root: impl AsRef<Path>) -> Self {
        Self {
            root: root.as_ref().to_path_buf(),
        }
    }

    fn object_path(&self, key: &str) -> PathBuf {
        // Sanitize: reject path traversal.  Keys may contain '/', which maps
        // to subdirectories; '..' components are dropped.
        let mut safe = self.root.clone();
        for comp in Path::new(key).components() {
            match comp {
                std::path::Component::ParentDir => {
                    // Reject traversal outright.
                    continue;
                }
                std::path::Component::CurDir => {}
                c => safe.push(c.as_os_str()),
            }
        }
        safe
    }
}

impl ObjectStore for FsObjectStore {
    fn name(&self) -> &str {
        "fs"
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        let path = self.object_path(key);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| DbError::Io(io_err(format!("create dirs: {e}"))))?;
        }
        let mut file =
            File::create(&path).map_err(|e| DbError::Io(io_err(format!("create object: {e}"))))?;
        file.write_all(bytes)
            .map_err(|e| DbError::Io(io_err(format!("write object: {e}"))))?;
        file.sync_all()
            .map_err(|e| DbError::Io(io_err(format!("sync object: {e}"))))?;
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        let path = self.object_path(key);
        if !path.is_file() {
            return Err(DbError::NotFound(format!("object not found: {key}")));
        }
        fs::read(&path).map_err(|e| DbError::Io(io_err(format!("read object: {e}"))))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        Ok(self.object_path(key).is_file())
    }

    fn delete(&self, key: &str) -> Result<()> {
        let path = self.object_path(key);
        if path.is_file() {
            fs::remove_file(&path)
                .map_err(|e| DbError::Io(io_err(format!("delete object: {e}"))))?;
        }
        // Best-effort: remove now-empty parent dirs up to root.
        if let Some(parent) = path.parent() {
            let mut cur = parent.to_path_buf();
            while cur != self.root {
                if cur.read_dir().map(|d| d.count()).unwrap_or(0) == 0 {
                    let _ = fs::remove_dir(&cur);
                } else {
                    break;
                }
                match cur.parent() {
                    Some(p) => cur = p.to_path_buf(),
                    None => break,
                }
            }
        }
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = BTreeMap::new();
        let prefix_path = self.object_path(prefix);
        if prefix_path.is_file() {
            keys.insert(prefix.to_string(), ());
        } else if prefix_path.is_dir() {
            collect_keys(&prefix_path, &self.root, &mut keys)?;
        } else if prefix.is_empty() && self.root.is_dir() {
            collect_keys(&self.root, &self.root, &mut keys)?;
        }
        Ok(keys.into_keys().collect())
    }
}

fn collect_keys(dir: &Path, root: &Path, keys: &mut BTreeMap<String, ()>) -> Result<()> {
    for entry in fs::read_dir(dir).map_err(|e| DbError::Io(io_err(format!("read dir: {e}"))))? {
        let entry = entry.map_err(|e| DbError::Io(io_err(format!("read entry: {e}"))))?;
        let path = entry.path();
        let rel = path
            .strip_prefix(root)
            .map_err(|_| DbError::Io(io_err("strip prefix failed".to_string())))?;
        if path.is_dir() {
            collect_keys(&path, root, keys)?;
        } else if let Some(s) = rel.to_str() {
            keys.insert(s.replace('\\', "/"), ());
        }
    }
    Ok(())
}

/// In-memory backend.  Useful for tests and offline development.
#[derive(Debug, Default)]
pub struct MemoryObjectStore {
    objects: std::sync::RwLock<BTreeMap<String, Vec<u8>>>,
}

impl MemoryObjectStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ObjectStore for MemoryObjectStore {
    fn name(&self) -> &str {
        "memory"
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        self.objects
            .write()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?
            .insert(key.to_string(), bytes.to_vec());
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        let objects = self
            .objects
            .read()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?;
        objects
            .get(key)
            .cloned()
            .ok_or_else(|| DbError::NotFound(format!("object not found: {key}")))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        Ok(self
            .objects
            .read()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?
            .contains_key(key))
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.objects
            .write()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?
            .remove(key);
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let objects = self
            .objects
            .read()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?;
        Ok(objects
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
}

// ---------------------------------------------------------------------------
// S3-compatible backend (SigV4 over HTTP, pure std)
// ---------------------------------------------------------------------------

/// Configuration for an S3-compatible endpoint.
#[derive(Debug, Clone)]
pub struct S3Config {
    /// `http://host:port` — HTTPS is unsupported in pure std (no TLS).
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
}

/// Real S3-compatible object store: path-style requests signed with AWS
/// Signature Version 4. Works against MinIO and S3-compatible HTTP endpoints;
/// validated end-to-end against an in-process mock S3 server in the tests.
#[derive(Debug, Clone)]
pub struct S3ObjectStore {
    cfg: S3Config,
    host: String,
    port: u16,
}

struct HttpResponse {
    status: u16,
    body: Vec<u8>,
}

impl S3ObjectStore {
    pub fn new(cfg: S3Config) -> Result<Self> {
        let rest = cfg.endpoint.strip_prefix("http://").ok_or_else(|| {
            DbError::Unsupported(format!(
                "S3 endpoint '{}' must be http:// (pure-std build has no TLS; \
                     use an http MinIO/gateway endpoint)",
                cfg.endpoint
            ))
        })?;
        let hostport = rest.split('/').next().unwrap_or("");
        if hostport.is_empty() {
            return Err(DbError::Invalid("empty S3 endpoint host".into()));
        }
        let (host, port) = match hostport.rsplit_once(':') {
            Some((h, p)) => (
                h.to_string(),
                p.parse::<u16>()
                    .map_err(|_| DbError::Invalid(format!("bad S3 endpoint port: {p}")))?,
            ),
            None => (hostport.to_string(), 80),
        };
        if cfg.bucket.is_empty() {
            return Err(DbError::Invalid("S3 bucket must not be empty".into()));
        }
        Ok(Self { cfg, host, port })
    }

    /// Build from environment credentials (secrets never live in files).
    pub fn from_env(endpoint: &str, bucket: &str, region: &str) -> Result<Self> {
        let access_key = std::env::var("POLYDB_S3_ACCESS_KEY_ID").map_err(|_| {
            DbError::Invalid("POLYDB_S3_ACCESS_KEY_ID not set (credentials come from env)".into())
        })?;
        let secret_key = std::env::var("POLYDB_S3_SECRET_ACCESS_KEY").map_err(|_| {
            DbError::Invalid(
                "POLYDB_S3_SECRET_ACCESS_KEY not set (credentials come from env)".into(),
            )
        })?;
        Self::new(S3Config {
            endpoint: endpoint.to_string(),
            bucket: bucket.to_string(),
            region: region.to_string(),
            access_key,
            secret_key,
        })
    }

    fn object_uri(&self, key: &str) -> String {
        format!(
            "/{}/{}",
            uri_encode(&self.cfg.bucket, false),
            uri_encode(key, true)
        )
    }

    /// GET a byte range of an object (used by parallel restore).
    pub fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Vec<u8>> {
        let range = format!("bytes={start}-{end_inclusive}");
        let resp = self.request(
            "GET",
            &self.object_uri(key),
            &[],
            None,
            &[("range", &range)],
        )?;
        match resp.status {
            200 | 206 => Ok(resp.body),
            404 => Err(DbError::NotFound(format!("object not found: {key}"))),
            403 => Err(DbError::Invalid(
                "S3 access denied (check credentials/bucket policy)".into(),
            )),
            s => Err(DbError::Invalid(format!(
                "S3 GET range returned {s}: {}",
                snippet(&resp.body)
            ))),
        }
    }

    fn request(
        &self,
        method: &str,
        canonical_uri: &str,
        query: &[(&str, &str)],
        body: Option<&[u8]>,
        extra_headers: &[(&str, &str)],
    ) -> Result<HttpResponse> {
        let payload = body.unwrap_or(&[]);
        let payload_hash = hex_encode(&sha256(payload));
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|e| DbError::Invalid(format!("system clock: {e}")))?
            .as_secs();
        let amz_date = amz_timestamp(now);
        let date_stamp = &amz_date[..8];

        // Canonical query: sorted by encoded name.
        let mut q: Vec<(String, String)> = query
            .iter()
            .map(|(k, v)| (uri_encode(k, false), uri_encode(v, false)))
            .collect();
        q.sort();
        let canonical_query = q
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");

        // Headers (lowercase names, sorted).
        let mut headers: Vec<(String, String)> = vec![
            ("host".into(), format!("{}:{}", self.host, self.port)),
            ("x-amz-content-sha256".into(), payload_hash.clone()),
            ("x-amz-date".into(), amz_date.clone()),
        ];
        if body.is_some() {
            headers.push(("content-length".into(), payload.len().to_string()));
        }
        for (k, v) in extra_headers {
            headers.push((k.to_lowercase(), v.trim().to_string()));
        }
        headers.sort_by(|a, b| a.0.cmp(&b.0));
        let canonical_headers = headers
            .iter()
            .map(|(k, v)| format!("{k}:{v}\n"))
            .collect::<String>();
        let signed_headers = headers
            .iter()
            .map(|(k, _)| k.as_str())
            .collect::<Vec<_>>()
            .join(";");

        let authorization = sign_request(
            method,
            canonical_uri,
            &canonical_query,
            &canonical_headers,
            &signed_headers,
            &payload_hash,
            &amz_date,
            date_stamp,
            &self.cfg.region,
            "s3",
            &self.cfg.access_key,
            &self.cfg.secret_key,
        );

        // Wire request.
        let target = if canonical_query.is_empty() {
            canonical_uri.to_string()
        } else {
            format!("{canonical_uri}?{canonical_query}")
        };
        let mut req = format!("{method} {target} HTTP/1.1\r\n");
        for (k, v) in &headers {
            req.push_str(&format!("{k}: {v}\r\n"));
        }
        req.push_str(&format!("authorization: {authorization}\r\n"));
        req.push_str("connection: close\r\n\r\n");

        let addr = format!("{}:{}", self.host, self.port);
        let stream = TcpStream::connect(&addr)
            .map_err(|e| DbError::Io(io_err(format!("connect {addr}: {e}"))))?;
        stream
            .set_read_timeout(Some(Duration::from_secs(30)))
            .map_err(|e| DbError::Io(io_err(format!("set read timeout: {e}"))))?;
        stream
            .set_write_timeout(Some(Duration::from_secs(30)))
            .map_err(|e| DbError::Io(io_err(format!("set write timeout: {e}"))))?;
        let mut stream = stream;
        stream
            .write_all(req.as_bytes())
            .and_then(|_| stream.write_all(payload))
            .and_then(|_| stream.flush())
            .map_err(|e| DbError::Io(io_err(format!("send request: {e}"))))?;
        read_response(stream, method == "HEAD")
    }
}

impl ObjectStore for S3ObjectStore {
    fn name(&self) -> &str {
        "s3"
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        let resp = self.request("PUT", &self.object_uri(key), &[], Some(bytes), &[])?;
        match resp.status {
            200 => Ok(()),
            403 => Err(DbError::Invalid(
                "S3 access denied (check credentials/bucket policy)".into(),
            )),
            s => Err(DbError::Invalid(format!(
                "S3 PUT returned {s}: {}",
                snippet(&resp.body)
            ))),
        }
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        let resp = self.request("GET", &self.object_uri(key), &[], None, &[])?;
        match resp.status {
            200 => Ok(resp.body),
            404 => Err(DbError::NotFound(format!("object not found: {key}"))),
            403 => Err(DbError::Invalid(
                "S3 access denied (check credentials/bucket policy)".into(),
            )),
            s => Err(DbError::Invalid(format!(
                "S3 GET returned {s}: {}",
                snippet(&resp.body)
            ))),
        }
    }

    fn exists(&self, key: &str) -> Result<bool> {
        let resp = self.request("HEAD", &self.object_uri(key), &[], None, &[])?;
        match resp.status {
            200 => Ok(true),
            404 => Ok(false),
            403 => Err(DbError::Invalid(
                "S3 access denied (check credentials/bucket policy)".into(),
            )),
            s => Err(DbError::Invalid(format!(
                "S3 HEAD returned {s}: {}",
                snippet(&resp.body)
            ))),
        }
    }

    fn delete(&self, key: &str) -> Result<()> {
        let resp = self.request("DELETE", &self.object_uri(key), &[], None, &[])?;
        match resp.status {
            200 | 204 | 404 => Ok(()),
            403 => Err(DbError::Invalid(
                "S3 access denied (check credentials/bucket policy)".into(),
            )),
            s => Err(DbError::Invalid(format!(
                "S3 DELETE returned {s}: {}",
                snippet(&resp.body)
            ))),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut query: Vec<(&str, &str)> = vec![("list-type", "2"), ("prefix", prefix)];
            let token_ref;
            if let Some(t) = &token {
                token_ref = t.clone();
                query.push(("continuation-token", &token_ref));
            }
            let uri = format!("/{}", uri_encode(&self.cfg.bucket, false));
            let resp = self.request("GET", &uri, &query, None, &[])?;
            if resp.status != 200 {
                return Err(DbError::Invalid(format!(
                    "S3 LIST returned {}: {}",
                    resp.status,
                    snippet(&resp.body)
                )));
            }
            let xml = String::from_utf8_lossy(&resp.body);
            keys.extend(extract_xml_values(&xml, "Key"));
            if extract_xml_values(&xml, "IsTruncated")
                .first()
                .map(|s| s == "true")
                .unwrap_or(false)
            {
                token = extract_xml_values(&xml, "NextContinuationToken")
                    .into_iter()
                    .next();
                if token.is_none() {
                    return Err(DbError::Corrupt(
                        "S3 LIST truncated without continuation token".into(),
                    ));
                }
            } else {
                break;
            }
        }
        keys.sort();
        keys.dedup();
        Ok(keys)
    }
}

fn snippet(body: &[u8]) -> String {
    let s = String::from_utf8_lossy(body);
    s.chars().take(200).collect()
}

/// RFC 3986 percent-encoding; `/` optionally preserved (object keys).
fn uri_encode(s: &str, keep_slash: bool) -> String {
    let mut out = String::new();
    for &b in s.as_bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            b'/' if keep_slash => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// AWS SigV4 signing (shared by the client and the mock-server verifier).
#[allow(clippy::too_many_arguments)]
fn sign_request(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    canonical_headers: &str,
    signed_headers: &str,
    payload_hash: &str,
    amz_date: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
    access_key: &str,
    secret_key: &str,
) -> String {
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date_stamp}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
        hex_encode(&sha256(canonical_request.as_bytes()))
    );
    let k_date = hmac_sha256(
        format!("AWS4{secret_key}").as_bytes(),
        date_stamp.as_bytes(),
    );
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex_encode(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, \
         SignedHeaders={signed_headers}, Signature={signature}"
    )
}

/// `YYYYMMDDTHHMMSSZ` from unix seconds (UTC).
fn amz_timestamp(unix_secs: u64) -> String {
    let days = (unix_secs / 86400) as i64;
    let secs_of_day = unix_secs % 86400;
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
        secs_of_day / 3600,
        (secs_of_day % 3600) / 60,
        secs_of_day % 60
    )
}

/// Howard Hinnant's civil-from-days algorithm (inverse of days-from-civil).
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

/// Read one HTTP/1.1 response (Content-Length or chunked bodies).
/// HEAD responses carry headers only — never read a body for them.
fn read_response(stream: TcpStream, head_only: bool) -> Result<HttpResponse> {
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader
        .read_line(&mut status_line)
        .map_err(|e| DbError::Io(io_err(format!("read status: {e}"))))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| DbError::Corrupt(format!("bad HTTP status line: {status_line:?}")))?;
    let mut content_length: Option<usize> = None;
    let mut chunked = false;
    loop {
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .map_err(|e| DbError::Io(io_err(format!("read header: {e}"))))?;
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim().to_lowercase();
            let value = value.trim();
            if name == "content-length" {
                content_length = value.parse().ok();
            } else if name == "transfer-encoding" && value.to_lowercase().contains("chunked") {
                chunked = true;
            }
        }
    }
    let body = if head_only {
        Vec::new()
    } else if chunked {
        let mut body = Vec::new();
        loop {
            let mut size_line = String::new();
            reader
                .read_line(&mut size_line)
                .map_err(|e| DbError::Io(io_err(format!("read chunk size: {e}"))))?;
            let size = usize::from_str_radix(size_line.trim().split(';').next().unwrap_or("0"), 16)
                .map_err(|_| DbError::Corrupt("bad chunk size".into()))?;
            if size == 0 {
                // Trailers until blank line.
                loop {
                    let mut t = String::new();
                    reader
                        .read_line(&mut t)
                        .map_err(|e| DbError::Io(io_err(format!("read trailer: {e}"))))?;
                    if t.trim_end().is_empty() {
                        break;
                    }
                }
                break;
            }
            let mut chunk = vec![0u8; size];
            reader
                .read_exact(&mut chunk)
                .map_err(|e| DbError::Io(io_err(format!("read chunk: {e}"))))?;
            body.extend_from_slice(&chunk);
            let mut crlf = [0u8; 2];
            reader
                .read_exact(&mut crlf)
                .map_err(|e| DbError::Io(io_err(format!("read chunk terminator: {e}"))))?;
        }
        body
    } else if let Some(len) = content_length {
        let mut body = vec![0u8; len];
        reader
            .read_exact(&mut body)
            .map_err(|e| DbError::Io(io_err(format!("read body: {e}"))))?;
        body
    } else {
        let mut body = Vec::new();
        reader
            .read_to_end(&mut body)
            .map_err(|e| DbError::Io(io_err(format!("read body: {e}"))))?;
        body
    };
    Ok(HttpResponse { status, body })
}

/// Extract `<tag>value</tag>` occurrences from XML, decoding basic entities.
/// Sufficient for S3 list responses (no attributes/namespaces on these tags).
fn extract_xml_values(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else { break };
        out.push(xml_unescape(&after[..end]));
        rest = &after[end + close.len()..];
    }
    out
}

fn xml_unescape(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

/// Provider dispatcher. `s3` with an `http://` endpoint is fully functional
/// (MinIO / S3-compatible gateways). GCS/Azure and any HTTPS endpoint return
/// `Unsupported`: they require TLS (and OAuth for GCS/Azure), which cannot be
/// implemented in pure std — tracked as the remaining cloud blocker.
#[derive(Debug, Clone)]
pub struct CloudObjectStore {
    provider: String,
    inner: Option<S3ObjectStore>,
}

impl CloudObjectStore {
    /// Legacy constructor: no endpoint/credentials -> unsupported operations.
    pub fn new(provider: &str) -> Self {
        Self {
            provider: provider.to_string(),
            inner: None,
        }
    }

    /// Live backend with explicit credentials (tests / programmatic use).
    pub fn with_credentials(
        provider: &str,
        bucket: &str,
        region: &str,
        endpoint: &str,
        access_key: &str,
        secret_key: &str,
    ) -> Result<Self> {
        if provider != "s3" {
            return Err(DbError::Unsupported(format!(
                "provider '{provider}' requires TLS/OAuth (GCS/Azure); pure-std V1 \
                 supports s3-compatible http endpoints only"
            )));
        }
        let inner = S3ObjectStore::new(S3Config {
            endpoint: endpoint.to_string(),
            bucket: bucket.to_string(),
            region: region.to_string(),
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
        })?;
        Ok(Self {
            provider: provider.to_string(),
            inner: Some(inner),
        })
    }

    /// Live backend with credentials from the environment.
    pub fn from_env(provider: &str, bucket: &str, region: &str, endpoint: &str) -> Result<Self> {
        if provider != "s3" {
            return Err(DbError::Unsupported(format!(
                "provider '{provider}' requires TLS/OAuth (GCS/Azure); pure-std V1 \
                 supports s3-compatible http endpoints only"
            )));
        }
        Ok(Self {
            provider: provider.to_string(),
            inner: Some(S3ObjectStore::from_env(endpoint, bucket, region)?),
        })
    }

    fn unsupported(&self) -> DbError {
        DbError::Unsupported(format!(
            "cloud provider '{}' not configured for pure-std operation: use \
             --storage s3 with an http:// endpoint (MinIO) and env credentials; \
             GCS/Azure/HTTPS need TLS support",
            self.provider
        ))
    }
}

impl CloudObjectStore {
    /// Ranged GET (parallel restore). S3 uses HTTP Range; unconfigured
    /// dispatchers fail closed.
    pub fn get_range(&self, key: &str, start: u64, end_inclusive: u64) -> Result<Vec<u8>> {
        match &self.inner {
            Some(s3) => s3.get_range(key, start, end_inclusive),
            None => Err(DbError::Unsupported(format!(
                "cloud provider '{}' not configured for pure-std operation",
                self.provider
            ))),
        }
    }
}

impl ObjectStore for CloudObjectStore {
    fn name(&self) -> &str {
        &self.provider
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        match &self.inner {
            Some(s) => s.put(key, bytes),
            None => Err(self.unsupported()),
        }
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        match &self.inner {
            Some(s) => s.get(key),
            None => Err(self.unsupported()),
        }
    }

    fn exists(&self, key: &str) -> Result<bool> {
        match &self.inner {
            Some(s) => s.exists(key),
            None => Err(self.unsupported()),
        }
    }

    fn delete(&self, key: &str) -> Result<()> {
        match &self.inner {
            Some(s) => s.delete(key),
            None => Err(self.unsupported()),
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        match &self.inner {
            Some(s) => s.list(prefix),
            None => Err(self.unsupported()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip<T: ObjectStore>(store: &T) {
        let key = "backups/20261225T145236Z/wal.bin";
        let bytes = b"PDB1fake-wal-object-content";
        assert!(!store.exists(key).unwrap());
        store.put(key, bytes).unwrap();
        assert!(store.exists(key).unwrap());
        let got = store.get(key).unwrap();
        assert_eq!(got.as_slice(), bytes);
        // List with prefix.
        let listed = store.list("backups/").unwrap();
        assert!(listed.iter().any(|k| k == key));
        // Delete.
        store.delete(key).unwrap();
        assert!(!store.exists(key).unwrap());
        assert!(store.get(key).is_err());
    }

    fn temp_root(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "polydb-object-store-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }

    #[test]
    fn fs_object_store_roundtrip() {
        let root = temp_root("roundtrip");
        let _ = fs::remove_dir_all(&root);
        let store = FsObjectStore::new(&root);
        roundtrip(&store);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn fs_object_store_rejects_traversal() {
        let root = temp_root("traversal");
        let _ = fs::remove_dir_all(&root);
        let store = FsObjectStore::new(&root);
        // A key with '..' must not escape the root.
        let res = store.put("../escape.txt", b"nope");
        assert!(res.is_ok()); // put succeeds but writes under root (sanitized)
        let outside = root.parent().unwrap().join("escape.txt");
        assert!(!outside.is_file());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn memory_object_store_roundtrip() {
        let store = MemoryObjectStore::new();
        roundtrip(&store);
        assert_eq!(store.list("").unwrap().len(), 0); // all deleted
        assert_eq!(store.list("backups/").unwrap().len(), 0);
    }

    #[test]
    fn cloud_object_store_unconfigured_is_unsupported() {
        let store = CloudObjectStore::new("s3");
        assert_eq!(store.name(), "s3");
        assert!(store.put("k", b"v").is_err());
        assert!(store.get("k").is_err());
        assert!(store.list("").is_err());
        // GCS/Azure are explicit about the TLS/OAuth blocker.
        let gcs =
            CloudObjectStore::with_credentials("gcs", "b", "r", "http://localhost:1", "a", "s");
        assert!(gcs.is_err());
        // HTTPS endpoint is rejected with a clear reason.
        let https = CloudObjectStore::with_credentials(
            "s3",
            "b",
            "r",
            "https://s3.amazonaws.com",
            "a",
            "s",
        );
        assert!(https.is_err());
    }

    #[test]
    fn fs_list_sorted_and_prefix() {
        let root = temp_root("list");
        let _ = fs::remove_dir_all(&root);
        let store = FsObjectStore::new(&root);
        store.put("zebra/wal.bin", b"z").unwrap();
        store.put("alpha/manifest", b"a").unwrap();
        store.put("alpha/checksum", b"c").unwrap();
        let all = store.list("").unwrap();
        assert_eq!(
            all,
            vec!["alpha/checksum", "alpha/manifest", "zebra/wal.bin"]
        );
        let pref = store.list("alpha/").unwrap();
        assert_eq!(pref, vec!["alpha/checksum", "alpha/manifest"]);
        let _ = fs::remove_dir_all(&root);
    }

    // ---- Mock S3 server (verifies SigV4 signatures server-side) ----

    use std::collections::HashMap;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    struct MockS3 {
        addr: std::net::SocketAddr,
        #[allow(dead_code)] // handle kept alive; server thread owns its clone
        objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
        stop: Arc<Mutex<bool>>,
    }

    impl MockS3 {
        fn start(page_size: usize) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let addr = listener.local_addr().unwrap();
            let objects: Arc<Mutex<HashMap<String, Vec<u8>>>> =
                Arc::new(Mutex::new(HashMap::new()));
            let stop = Arc::new(Mutex::new(false));
            let objs = objects.clone();
            let stop2 = stop.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    if *stop2.lock().unwrap() {
                        break;
                    }
                    let Ok(stream) = stream else { break };
                    let objs = objs.clone();
                    std::thread::spawn(move || {
                        let _ = handle_mock_request(stream, objs, page_size);
                    });
                }
            });
            Self {
                addr,
                objects,
                stop,
            }
        }

        fn endpoint(&self) -> String {
            format!("http://{}", self.addr)
        }

        fn store(&self) -> S3ObjectStore {
            S3ObjectStore::new(S3Config {
                endpoint: self.endpoint(),
                bucket: "test-bucket".into(),
                region: "us-east-1".into(),
                access_key: "AKIATEST".into(),
                secret_key: "secret123".into(),
            })
            .unwrap()
        }

        fn shutdown(&self) {
            *self.stop.lock().unwrap() = true;
            // Wake the accept loop.
            let _ = TcpStream::connect(self.addr);
        }
    }

    fn handle_mock_request(
        stream: TcpStream,
        objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
        page_size: usize,
    ) -> std::io::Result<()> {
        let mut reader = BufReader::new(stream.try_clone()?);
        let mut request_line = String::new();
        reader.read_line(&mut request_line)?;
        let mut parts = request_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_string();
        let target = parts.next().unwrap_or("").to_string();
        let mut headers: Vec<(String, String)> = Vec::new();
        let mut content_length = 0usize;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line)?;
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((n, v)) = line.split_once(':') {
                let n = n.trim().to_lowercase();
                let v = v.trim().to_string();
                if n == "content-length" {
                    content_length = v.parse().unwrap_or(0);
                }
                headers.push((n, v));
            }
        }
        let mut body = vec![0u8; content_length];
        reader.read_exact(&mut body)?;

        let (path, query_str) = match target.split_once('?') {
            Some((p, q)) => (p.to_string(), q.to_string()),
            None => (target.clone(), String::new()),
        };
        let mut query: Vec<(String, String)> = query_str
            .split('&')
            .filter(|s| !s.is_empty())
            .map(|kv| match kv.split_once('=') {
                Some((k, v)) => (k.to_string(), v.to_string()),
                None => (kv.to_string(), String::new()),
            })
            .collect();
        query.sort();
        let canonical_query = query
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");

        // Verify the SigV4 signature with the test secret.
        let get_header = |name: &str| -> String {
            headers
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, v)| v.clone())
                .unwrap_or_default()
        };
        let auth = get_header("authorization");
        let signed_headers = auth
            .split("SignedHeaders=")
            .nth(1)
            .and_then(|s| s.split(',').next())
            .unwrap_or("")
            .trim()
            .to_string();
        let canonical_headers = signed_headers
            .split(';')
            .map(|h| format!("{h}:{}\n", get_header(h)))
            .collect::<String>();
        let amz_date = get_header("x-amz-date");
        let payload_hash = get_header("x-amz-content-sha256");
        let expected = sign_request(
            &method,
            &path,
            &canonical_query,
            &canonical_headers,
            &signed_headers,
            &payload_hash,
            &amz_date,
            &amz_date[..8.min(amz_date.len())],
            "us-east-1",
            "s3",
            "AKIATEST",
            "secret123",
        );
        let mut stream = stream;
        if auth != expected || payload_hash != hex_encode(&sha256(&body)) {
            let msg = b"<Error><Code>SignatureDoesNotMatch</Code></Error>";
            write!(
                stream,
                "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                msg.len()
            )?;
            stream.write_all(msg)?;
            return Ok(());
        }

        // Dispatch. Bucket path = /test-bucket, object path = /test-bucket/<key>.
        let prefix = "/test-bucket/";
        let respond = |stream: &mut TcpStream, status: &str, body: &[u8]| -> std::io::Result<()> {
            write!(
                stream,
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            )?;
            stream.write_all(body)
        };
        if path == "/test-bucket" && method == "GET" {
            // List objects v2.
            let qget = |name: &str| -> String {
                query
                    .iter()
                    .find(|(k, _)| k == name)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default()
            };
            let prefix_q = uri_decode(&qget("prefix"));
            let token = uri_decode(&qget("continuation-token"));
            let objs = objects.lock().unwrap();
            let mut keys: Vec<&String> = objs.keys().filter(|k| k.starts_with(&prefix_q)).collect();
            keys.sort();
            let start = if token.is_empty() {
                0
            } else {
                token.parse::<usize>().unwrap_or(0)
            };
            let page: Vec<&&String> = keys.iter().skip(start).take(page_size).collect();
            let truncated = start + page.len() < keys.len();
            let mut xml =
                String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
            for k in &page {
                xml.push_str(&format!(
                    "<Contents><Key>{}</Key><Size>{}</Size></Contents>",
                    xml_escape(k),
                    objs[**k].len()
                ));
            }
            xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
            if truncated {
                xml.push_str(&format!(
                    "<NextContinuationToken>{}</NextContinuationToken>",
                    start + page.len()
                ));
            }
            xml.push_str("</ListBucketResult>");
            return respond(&mut stream, "200 OK", xml.as_bytes());
        }
        if let Some(key) = path.strip_prefix(prefix) {
            let key = uri_decode(key);
            let mut objs = objects.lock().unwrap();
            match method.as_str() {
                "PUT" => {
                    objs.insert(key, body);
                    return respond(&mut stream, "200 OK", b"");
                }
                "GET" => {
                    return match objs.get(&key) {
                        Some(data) => {
                            let range = get_header("range");
                            if let Some(r) = range.strip_prefix("bytes=") {
                                if let Some((s, e)) = r.split_once('-') {
                                    let s: usize = s.parse().unwrap_or(0);
                                    let e: usize =
                                        e.parse().unwrap_or(data.len() - 1).min(data.len() - 1);
                                    if s <= e {
                                        return respond(
                                            &mut stream,
                                            "206 Partial Content",
                                            &data[s..=e],
                                        );
                                    }
                                }
                                return respond(&mut stream, "416 Range Not Satisfiable", b"");
                            }
                            respond(&mut stream, "200 OK", data)
                        }
                        None => respond(
                            &mut stream,
                            "404 Not Found",
                            b"<Error><Code>NoSuchKey</Code></Error>",
                        ),
                    };
                }
                "HEAD" => {
                    return match objs.get(&key) {
                        Some(data) => {
                            write!(
                                stream,
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                data.len()
                            )?;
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
        respond(
            &mut stream,
            "400 Bad Request",
            b"<Error><Code>BadRequest</Code></Error>",
        )
    }

    fn uri_decode(s: &str) -> String {
        let bytes = s.as_bytes();
        let mut out = Vec::new();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' && i + 3 <= bytes.len() {
                if let Ok(b) =
                    u8::from_str_radix(std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or(""), 16)
                {
                    out.push(b);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        }
        String::from_utf8_lossy(&out).into_owned()
    }

    fn xml_escape(s: &str) -> String {
        s.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
    }

    #[test]
    fn s3_mock_roundtrip_and_sigv4_verified() {
        let mock = MockS3::start(100);
        let store = mock.store();
        roundtrip(&store);
        // Overwrite + larger payload.
        let big: Vec<u8> = (0..100_000u32).map(|i| (i % 256) as u8).collect();
        store.put("backups/big/wal.bin", &big).unwrap();
        assert_eq!(store.get("backups/big/wal.bin").unwrap(), big);
        // Range GET (parallel restore building block).
        let part = store.get_range("backups/big/wal.bin", 10, 19).unwrap();
        assert_eq!(part, &big[10..=19]);
        // Missing key -> NotFound.
        assert!(matches!(
            store.get("backups/missing"),
            Err(DbError::NotFound(_))
        ));
        assert!(!store.exists("backups/missing").unwrap());
        // Wrong secret -> server rejects the signature (403).
        let bad = S3ObjectStore::new(S3Config {
            endpoint: mock.endpoint(),
            bucket: "test-bucket".into(),
            region: "us-east-1".into(),
            access_key: "AKIATEST".into(),
            secret_key: "wrong-secret".into(),
        })
        .unwrap();
        assert!(bad.put("k", b"v").is_err());
        mock.shutdown();
    }

    #[test]
    fn s3_mock_list_pagination() {
        let mock = MockS3::start(2); // force 3 pages for 5 keys
        let store = mock.store();
        for i in 0..5 {
            store.put(&format!("backups/b{i}/manifest"), b"m").unwrap();
        }
        let listed = store.list("backups/").unwrap();
        assert_eq!(listed.len(), 5);
        assert_eq!(listed[0], "backups/b0/manifest");
        assert_eq!(listed[4], "backups/b4/manifest");
        mock.shutdown();
    }

    #[test]
    fn s3_cloud_dispatch_via_with_credentials() {
        let mock = MockS3::start(100);
        let cloud = CloudObjectStore::with_credentials(
            "s3",
            "test-bucket",
            "us-east-1",
            &mock.endpoint(),
            "AKIATEST",
            "secret123",
        )
        .unwrap();
        assert_eq!(cloud.name(), "s3");
        roundtrip(&cloud);
        mock.shutdown();
    }

    #[test]
    fn amz_timestamp_known_value() {
        // 2026-12-25T14:52:36Z = unix 1798210356 (verified via rfc3339 math).
        assert_eq!(amz_timestamp(0), "19700101T000000Z");
        let ts = amz_timestamp(1798210356);
        assert_eq!(&ts[..8], "20261225");
        assert!(ts.ends_with('Z'));
    }

    #[test]
    fn uri_encode_rules() {
        assert_eq!(uri_encode("a b/c", true), "a%20b/c");
        assert_eq!(uri_encode("a b/c", false), "a%20b%2Fc");
        assert_eq!(uri_encode("AZaz09-._~", false), "AZaz09-._~");
    }

    #[test]
    fn xml_extraction_with_entities() {
        let xml = "<List><Contents><Key>a&amp;b</Key></Contents><Contents><Key>c&lt;d</Key></Contents></List>";
        assert_eq!(extract_xml_values(xml, "Key"), vec!["a&b", "c<d"]);
        assert!(extract_xml_values(xml, "Missing").is_empty());
    }
}
