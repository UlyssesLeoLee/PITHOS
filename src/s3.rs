//! P5.7: S3-compatible object store backend (ULYS-359 / ULYS-357 part 2).
//!
//! Pure standard library: HTTP/1.1 client over `TcpStream` + AWS Signature
//! Version 4 (via `pg_crypto::{sha256, hmac_sha256, hex_encode}`) + minimal
//! ListObjectsV2 XML extraction. No crates.io dependencies.
//!
//! Covers AWS S3 and any S3-compatible service (MinIO, Ceph RGW, ...) using
//! path-style addressing: `http://<endpoint>/<bucket>/<key>`.
//!
//! Limits (deliberate, tracked as follow-ups under ULYS-357):
//! - `http://` only. TLS needs a dependency; `https://` fails closed.
//! - No multipart upload (single PUT, fine for WAL/base-backup objects).
//! - GCS / Azure Blob use different auth schemes and stay stubbed.
//!
//! Credentials come from the environment (P2.5 cloud-credential config):
//!   POLYDB_S3_ENDPOINT   e.g. http://127.0.0.1:9000  (or --endpoint flag)
//!   AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
//!   POLYDB_S3_REGION     (default us-east-1; MinIO accepts any region)

use crate::pg_crypto::{hex_encode, hmac_sha256, sha256};
use crate::{DbError, Result};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Connection + read timeout for every S3 request.
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub struct S3Config {
    /// `http://host:port` — path-style endpoint, no trailing slash.
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
}

/// S3-compatible object store (AWS S3, MinIO, ...). Keys are relative object
/// keys inside `cfg.bucket`; the bucket is part of the URL, not a key prefix.
#[derive(Debug, Clone)]
pub struct S3ObjectStore {
    cfg: S3Config,
}

impl S3ObjectStore {
    pub fn new(cfg: S3Config) -> Result<Self> {
        if cfg.bucket.is_empty() {
            return Err(DbError::Invalid("s3 bucket must not be empty".into()));
        }
        if let Some(rest) = cfg.endpoint.strip_prefix("https://") {
            let _ = rest;
            return Err(DbError::Unsupported(
                "s3 https endpoints need a TLS dependency (follow-up under ULYS-357); \
                 use an http:// endpoint (e.g. local MinIO) for now"
                    .into(),
            ));
        }
        if !cfg.endpoint.starts_with("http://") {
            return Err(DbError::Invalid(format!(
                "s3 endpoint must start with http:// (got {})",
                cfg.endpoint
            )));
        }
        if cfg.access_key.is_empty() || cfg.secret_key.is_empty() {
            return Err(DbError::Invalid(
                "s3 requires AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY (P2.5 credentials)".into(),
            ));
        }
        Ok(Self { cfg })
    }

    /// Build from environment (P2.5). `endpoint_override` comes from the CLI
    /// `--endpoint` flag and wins over `POLYDB_S3_ENDPOINT`.
    pub fn from_env(bucket: &str, endpoint_override: Option<&str>) -> Result<Self> {
        let endpoint = endpoint_override
            .map(|s| s.to_string())
            .or_else(|| std::env::var("POLYDB_S3_ENDPOINT").ok())
            .ok_or_else(|| {
                DbError::Unsupported(
                    "s3 requires --endpoint <http://host:port> or POLYDB_S3_ENDPOINT; \
                     without an endpoint the cloud backend stays fail-closed (P2.5)"
                        .into(),
                )
            })?;
        let region = std::env::var("POLYDB_S3_REGION")
            .or_else(|_| std::env::var("AWS_REGION"))
            .unwrap_or_else(|_| "us-east-1".into());
        Self::new(S3Config {
            endpoint: endpoint.trim_end_matches('/').to_string(),
            bucket: bucket.to_string(),
            region,
            access_key: std::env::var("AWS_ACCESS_KEY_ID").unwrap_or_default(),
            secret_key: std::env::var("AWS_SECRET_ACCESS_KEY").unwrap_or_default(),
        })
    }

    pub fn config(&self) -> &S3Config {
        &self.cfg
    }

    fn object_path(&self, key: &str) -> Result<String> {
        if key.is_empty() {
            return Err(DbError::Invalid("object key must not be empty".into()));
        }
        // Stricter than FsObjectStore: reject (not sanitize) any non-normal
        // segment. In a URL path, ".." can be normalized by the SERVER and
        // escape the bucket prefix, so such keys fail closed. Backslashes
        // are rejected too: component parsing must not be platform-dependent.
        if key.contains('\\') {
            return Err(DbError::Invalid(format!(
                "object key must use '/' separators: {key}"
            )));
        }
        let mut parts = Vec::new();
        for comp in std::path::Path::new(key).components() {
            match comp {
                std::path::Component::Normal(c) => parts.push(c.to_string_lossy().into_owned()),
                _ => {
                    return Err(DbError::Invalid(format!(
                        "object key must be a relative path of normal segments: {key}"
                    )))
                }
            }
        }
        if parts.is_empty() {
            return Err(DbError::Invalid(format!(
                "object key has no usable segments: {key}"
            )));
        }
        Ok(format!(
            "/{}/{}",
            self.cfg.bucket,
            uri_encode(&parts.join("/"), false)
        ))
    }
}

// ---------- SigV4 ----------

/// RFC 3986 percent-encoding. Unreserved chars stay; `/` stays when
/// `encode_slash` is false (canonical URI path segments).
pub fn uri_encode(s: &str, encode_slash: bool) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                out.push(b as char)
            }
            b'/' if !encode_slash => out.push('/'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// UTC `(YYYYMMDD, YYYYMMDDTHHMMSSZ)` for SigV4 (Howard Hinnant civil-from-days).
fn amz_now() -> (String, String) {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let (date, time) = civil_from_secs(secs);
    (
        format!("{:04}{:02}{:02}", date.0, date.1, date.2),
        format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            date.0, date.1, date.2, time.0, time.1, time.2
        ),
    )
}

fn civil_from_secs(secs: u64) -> ((i64, u32, u32), (u32, u32, u32)) {
    let days = (secs / 86400) as i64;
    let rem = (secs % 86400) as u32;
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = if m <= 2 { y + 1 } else { y };
    ((y, m, d), (rem / 3600, (rem % 3600) / 60, rem % 60))
}

fn hmac(key: &[u8], msg: &str) -> [u8; 32] {
    hmac_sha256(key, msg.as_bytes())
}

fn signing_key(secret: &str, date: &str, region: &str, service: &str) -> [u8; 32] {
    let k_date = hmac(format!("AWS4{secret}").as_bytes(), date);
    let k_region = hmac(&k_date, region);
    let k_service = hmac(&k_region, service);
    hmac(&k_service, "aws4_request")
}

/// Canonical-request → string-to-sign → Authorization header value.
/// `headers` must be lowercase-name, trimmed-value, sorted (BTreeMap).
#[allow(clippy::too_many_arguments)]
fn sigv4_authorization(
    method: &str,
    canonical_uri: &str,
    canonical_query: &str,
    headers: &BTreeMap<String, String>,
    payload_hash: &str,
    amzdate: &str,
    date: &str,
    region: &str,
    service: &str,
    access_key: &str,
    secret_key: &str,
) -> String {
    let canonical_headers: String = headers.iter().map(|(k, v)| format!("{k}:{v}\n")).collect();
    let signed_headers: String = headers.keys().cloned().collect::<Vec<_>>().join(";");
    let canonical_request = format!(
        "{method}\n{canonical_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );
    let scope = format!("{date}/{region}/{service}/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{amzdate}\n{scope}\n{}",
        hex_encode(&sha256(canonical_request.as_bytes()))
    );
    let key = signing_key(secret_key, date, region, service);
    let signature = hex_encode(&hmac_sha256(&key, string_to_sign.as_bytes()));
    format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, \
         SignedHeaders={signed_headers}, Signature={signature}"
    )
}

// ---------- HTTP/1.1 ----------

struct HttpResponse {
    status: u16,
    body: Vec<u8>,
}

fn parse_endpoint(endpoint: &str) -> Result<(String, u16)> {
    let hostport = endpoint
        .strip_prefix("http://")
        .ok_or_else(|| DbError::Invalid(format!("bad s3 endpoint: {endpoint}")))?;
    let hostport = hostport.split('/').next().unwrap_or("");
    if let Some((h, p)) = hostport.rsplit_once(':') {
        let port: u16 = p
            .parse()
            .map_err(|_| DbError::Invalid(format!("bad s3 endpoint port: {endpoint}")))?;
        Ok((h.to_string(), port))
    } else {
        Ok((hostport.to_string(), 80))
    }
}

/// One request per connection (`Connection: close`); reads to EOF, then
/// de-chunks if the server used chunked transfer encoding.
fn http_request(
    cfg: &S3Config,
    method: &str,
    path: &str,
    query: &BTreeMap<String, String>,
    body: &[u8],
) -> Result<HttpResponse> {
    let (host, port) = parse_endpoint(&cfg.endpoint)?;
    let (date, amzdate) = amz_now();
    let payload_hash = hex_encode(&sha256(body));
    let host_header = if port == 80 {
        host.clone()
    } else {
        format!("{host}:{port}")
    };

    let mut headers = BTreeMap::new();
    headers.insert("host".to_string(), host_header.clone());
    headers.insert("x-amz-content-sha256".to_string(), payload_hash.clone());
    headers.insert("x-amz-date".to_string(), amzdate.clone());

    let canonical_query: String = query
        .iter()
        .map(|(k, v)| format!("{}={}", uri_encode(k, true), uri_encode(v, true)))
        .collect::<Vec<_>>()
        .join("&");
    let authorization = sigv4_authorization(
        method,
        path,
        &canonical_query,
        &headers,
        &payload_hash,
        &amzdate,
        &date,
        &cfg.region,
        "s3",
        &cfg.access_key,
        &cfg.secret_key,
    );

    let url = if canonical_query.is_empty() {
        path.to_string()
    } else {
        format!("{path}?{canonical_query}")
    };
    let mut req = format!("{method} {url} HTTP/1.1\r\n");
    for (k, v) in &headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str(&format!("authorization: {authorization}\r\n"));
    req.push_str(&format!("content-length: {}\r\n", body.len()));
    req.push_str("connection: close\r\n\r\n");

    let mut stream = TcpStream::connect((host.as_str(), port)).map_err(|e| {
        DbError::Io(std::io::Error::other(format!(
            "s3 connect {host}:{port}: {e}"
        )))
    })?;
    stream
        .set_read_timeout(Some(TIMEOUT))
        .and_then(|_| stream.set_write_timeout(Some(TIMEOUT)))
        .map_err(|e| DbError::Io(std::io::Error::other(format!("s3 socket timeout: {e}"))))?;
    stream
        .write_all(req.as_bytes())
        .and_then(|_| stream.write_all(body))
        .map_err(|e| DbError::Io(std::io::Error::other(format!("s3 write: {e}"))))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|e| DbError::Io(std::io::Error::other(format!("s3 read: {e}"))))?;

    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| DbError::Corrupt("s3 response: no header terminator".into()))?;
    let head = String::from_utf8_lossy(&raw[..split]).into_owned();
    let mut lines = head.split("\r\n");
    let status_line = lines.next().unwrap_or("");
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| DbError::Corrupt(format!("s3 bad status line: {status_line}")))?;
    let mut chunked = false;
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("transfer-encoding")
                && value.trim().eq_ignore_ascii_case("chunked")
            {
                chunked = true;
            }
        }
    }
    let body_raw = &raw[split + 4..];
    let body = if chunked {
        dechunk(body_raw)?
    } else {
        body_raw.to_vec()
    };
    Ok(HttpResponse { status, body })
}

fn dechunk(mut data: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let pos = data
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| DbError::Corrupt("s3 chunked: missing size line".into()))?;
        let size_str = String::from_utf8_lossy(&data[..pos]).into_owned();
        let size = usize::from_str_radix(size_str.split(';').next().unwrap_or("").trim(), 16)
            .map_err(|_| DbError::Corrupt(format!("s3 chunked: bad size {size_str}")))?;
        data = &data[pos + 2..];
        if size == 0 {
            break;
        }
        if data.len() < size + 2 {
            return Err(DbError::Corrupt("s3 chunked: truncated chunk".into()));
        }
        out.extend_from_slice(&data[..size]);
        data = &data[size + 2..];
    }
    Ok(out)
}

fn status_err(op: &str, key: &str, resp: &HttpResponse) -> DbError {
    let snippet = String::from_utf8_lossy(&resp.body);
    let snippet = snippet.chars().take(300).collect::<String>();
    if resp.status == 404 {
        DbError::NotFound(format!("s3 object not found: {key}"))
    } else if resp.status == 403 {
        DbError::Invalid(format!("s3 {op} access denied (403): {snippet}"))
    } else {
        DbError::Io(std::io::Error::other(format!(
            "s3 {op} failed: HTTP {} {snippet}",
            resp.status
        )))
    }
}

// ---------- minimal ListObjectsV2 XML ----------

fn xml_unescape(s: &str) -> String {
    s.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&#x27;", "'")
        .replace("&amp;", "&")
}

/// Extract `<tag>text</tag>` occurrences (flat, non-nested use only).
fn xml_values(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        if let Some(end) = after.find(&close) {
            out.push(xml_unescape(&after[..end]));
            rest = &after[end + close.len()..];
        } else {
            break;
        }
    }
    out
}

impl S3ObjectStore {
    fn list_page(
        &self,
        prefix: &str,
        token: Option<&str>,
    ) -> Result<(Vec<String>, Option<String>)> {
        let mut query = BTreeMap::new();
        query.insert("list-type".to_string(), "2".to_string());
        if !prefix.is_empty() {
            query.insert("prefix".to_string(), prefix.to_string());
        }
        if let Some(t) = token {
            query.insert("continuation-token".to_string(), t.to_string());
        }
        let path = format!("/{}", self.cfg.bucket);
        let resp = http_request(&self.cfg, "GET", &path, &query, &[])?;
        if resp.status != 200 {
            return Err(status_err("list", prefix, &resp));
        }
        let xml = String::from_utf8_lossy(&resp.body).into_owned();
        // Keys live inside <Contents> blocks; <Key> also appears nowhere else
        // in ListObjectsV2 output, so a flat scan is safe here.
        let keys = xml_values(&xml, "Key");
        let truncated = xml_values(&xml, "IsTruncated")
            .first()
            .map(|s| s == "true")
            .unwrap_or(false);
        let next = if truncated {
            xml_values(&xml, "NextContinuationToken").into_iter().next()
        } else {
            None
        };
        Ok((keys, next))
    }
}

impl crate::object_store::ObjectStore for S3ObjectStore {
    fn name(&self) -> &str {
        "s3"
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        let path = self.object_path(key)?;
        let resp = http_request(&self.cfg, "PUT", &path, &BTreeMap::new(), bytes)?;
        if (200..300).contains(&resp.status) {
            Ok(())
        } else {
            Err(status_err("put", key, &resp))
        }
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        let path = self.object_path(key)?;
        let resp = http_request(&self.cfg, "GET", &path, &BTreeMap::new(), &[])?;
        if resp.status == 200 {
            Ok(resp.body)
        } else {
            Err(status_err("get", key, &resp))
        }
    }

    fn exists(&self, key: &str) -> Result<bool> {
        let path = self.object_path(key)?;
        let resp = http_request(&self.cfg, "HEAD", &path, &BTreeMap::new(), &[])?;
        match resp.status {
            200 => Ok(true),
            404 => Ok(false),
            _ => Err(status_err("head", key, &resp)),
        }
    }

    fn delete(&self, key: &str) -> Result<()> {
        let path = self.object_path(key)?;
        let resp = http_request(&self.cfg, "DELETE", &path, &BTreeMap::new(), &[])?;
        // S3 DELETE is idempotent: 204 (and 404 on some compatibles) = success.
        if (200..300).contains(&resp.status) || resp.status == 404 {
            Ok(())
        } else {
            Err(status_err("delete", key, &resp))
        }
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let (page, next) = self.list_page(prefix, token.as_deref())?;
            keys.extend(page);
            match next {
                Some(t) => token = Some(t),
                None => break,
            }
        }
        keys.sort();
        keys.dedup();
        Ok(keys)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_store::ObjectStore;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex};

    /// AWS SigV4 documentation example (GET examplebucket/test.txt,
    /// range bytes=0-9, 20130524T000000Z). Expected signature computed with
    /// an independent HMAC-SHA256 implementation (Python hmac/hashlib); the
    /// canonical-request hash 7344ae5b... matches the published AWS value.
    #[test]
    fn sigv4_aws_documentation_vector() {
        let payload_hash = hex_encode(&sha256(b""));
        let mut headers = BTreeMap::new();
        headers.insert("host".into(), "examplebucket.s3.amazonaws.com".into());
        headers.insert("range".into(), "bytes=0-9".into());
        headers.insert("x-amz-content-sha256".into(), payload_hash.clone());
        headers.insert("x-amz-date".into(), "20130524T000000Z".into());
        let auth = sigv4_authorization(
            "GET",
            "/test.txt",
            "",
            &headers,
            &payload_hash,
            "20130524T000000Z",
            "20130524",
            "us-east-1",
            "s3",
            "AKIDEXAMPLE",
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
        );
        assert!(auth.contains(
            "Signature=67fe34c8530db585abddc51067328adfedb6e42487d2566dc7d927d6e2722900"
        ));
        assert!(auth.contains("Credential=AKIDEXAMPLE/20130524/us-east-1/s3/aws4_request"));
        assert!(auth.contains("SignedHeaders=host;range;x-amz-content-sha256;x-amz-date"));
    }

    #[test]
    fn uri_encode_rules() {
        assert_eq!(uri_encode("a-b_c.d~e", true), "a-b_c.d~e");
        assert_eq!(uri_encode("a b", true), "a%20b");
        assert_eq!(uri_encode("a/b", false), "a/b");
        assert_eq!(uri_encode("a/b", true), "a%2Fb");
        assert_eq!(uri_encode("é", true), "%C3%A9");
        assert_eq!(uri_encode("x=y&z", true), "x%3Dy%26z");
    }

    #[test]
    fn civil_from_secs_known_dates() {
        // 2013-05-24T00:00:00Z = 1369353600
        let (d, t) = civil_from_secs(1369353600);
        assert_eq!(d, (2013, 5, 24));
        assert_eq!(t, (0, 0, 0));
        // 2000-02-29T12:34:56Z = 951827696 (leap day)
        let (d, t) = civil_from_secs(951827696);
        assert_eq!(d, (2000, 2, 29));
        assert_eq!(t, (12, 34, 56));
    }

    #[test]
    fn xml_extraction_and_unescape() {
        let xml = "<ListBucketResult><IsTruncated>false</IsTruncated>\
                   <Contents><Key>a&amp;b.bin</Key><Size>3</Size></Contents>\
                   <Contents><Key>c&lt;d</Key></Contents></ListBucketResult>";
        assert_eq!(xml_values(xml, "Key"), vec!["a&b.bin", "c<d"]);
        assert_eq!(xml_values(xml, "IsTruncated"), vec!["false"]);
    }

    #[test]
    fn config_validation_fail_closed() {
        let base = S3Config {
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "b".into(),
            region: "us-east-1".into(),
            access_key: "AK".into(),
            secret_key: "SK".into(),
        };
        assert!(S3ObjectStore::new(base.clone()).is_ok());
        let mut https = base.clone();
        https.endpoint = "https://s3.amazonaws.com".into();
        assert!(matches!(
            S3ObjectStore::new(https).unwrap_err(),
            DbError::Unsupported(_)
        ));
        let mut nokey = base.clone();
        nokey.secret_key = String::new();
        assert!(matches!(
            S3ObjectStore::new(nokey).unwrap_err(),
            DbError::Invalid(_)
        ));
        let mut empty_bucket = base;
        empty_bucket.bucket = String::new();
        assert!(matches!(
            S3ObjectStore::new(empty_bucket).unwrap_err(),
            DbError::Invalid(_)
        ));
        // Key escape guard.
        let store = S3ObjectStore::new(S3Config {
            endpoint: "http://127.0.0.1:1".into(),
            bucket: "b".into(),
            region: "us-east-1".into(),
            access_key: "AK".into(),
            secret_key: "SK".into(),
        })
        .unwrap();
        assert!(store.object_path("../../etc/passwd").is_err());
        assert!(store.object_path("a/../b").is_err());
        assert!(store.object_path("a\\b").is_err());
        assert!(store.object_path("").is_err());
        assert_eq!(store.object_path("a/b.bin").unwrap(), "/b/a/b.bin");
    }

    // ---------- in-process mock S3 server ----------

    struct MockS3 {
        objects: Mutex<BTreeMap<String, Vec<u8>>>,
        /// Page size for list pagination (0 = single page).
        page_size: usize,
    }

    /// (method, target, headers, body) of one parsed HTTP request.
    type MockRequest = (String, String, BTreeMap<String, String>, Vec<u8>);

    fn read_request(stream: &mut TcpStream) -> Option<MockRequest> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        // Read headers, then content-length body.
        let head_end = loop {
            if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break p;
            }
            let n = stream.read(&mut tmp).ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
        let mut lines = head.split("\r\n");
        let mut first = lines.next()?.split_whitespace();
        let method = first.next()?.to_string();
        let target = first.next()?.to_string();
        let mut headers = BTreeMap::new();
        let mut len = 0usize;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                let k = k.trim().to_ascii_lowercase();
                let v = v.trim().to_string();
                if k == "content-length" {
                    len = v.parse().unwrap_or(0);
                }
                headers.insert(k, v);
            }
        }
        let mut body = buf[head_end + 4..].to_vec();
        while body.len() < len {
            let n = stream.read(&mut tmp).ok()?;
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }
        body.truncate(len);
        Some((method, target, headers, body))
    }

    fn respond(stream: &mut TcpStream, status: u16, reason: &str, body: &[u8]) {
        let head = format!(
            "HTTP/1.1 {status} {reason}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(head.as_bytes());
        let _ = stream.write_all(body);
    }

    /// Verify the client's SigV4 signature by recomputing it server-side.
    fn signature_ok(
        method: &str,
        target: &str,
        headers: &BTreeMap<String, String>,
        body: &[u8],
    ) -> bool {
        let auth = match headers.get("authorization") {
            Some(a) => a.clone(),
            None => return false,
        };
        let sig = match auth.split("Signature=").nth(1) {
            Some(s) => s.trim().to_string(),
            None => return false,
        };
        let (path, query) = match target.split_once('?') {
            Some((p, q)) => (p.to_string(), q.to_string()),
            None => (target.to_string(), String::new()),
        };
        // Canonical query: sorted encoded k=v pairs (client sends them sorted).
        let mut pairs: Vec<(String, String)> = Vec::new();
        if !query.is_empty() {
            for kv in query.split('&') {
                if let Some((k, v)) = kv.split_once('=') {
                    pairs.push((k.to_string(), v.to_string()));
                }
            }
        }
        pairs.sort();
        let canonical_query = pairs
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");
        let signed: Vec<&str> = auth
            .split("SignedHeaders=")
            .nth(1)
            .and_then(|s| s.split(',').next())
            .map(|s| s.trim().split(';').collect())
            .unwrap_or_default();
        let mut canonical_headers = String::new();
        for name in &signed {
            match headers.get(*name) {
                Some(v) => canonical_headers.push_str(&format!("{name}:{v}\n")),
                None => return false,
            }
        }
        let payload_hash = hex_encode(&sha256(body));
        let canonical_request = format!(
            "{method}\n{path}\n{canonical_query}\n{canonical_headers}\n{}\n{payload_hash}",
            signed.join(";")
        );
        let amzdate = match headers.get("x-amz-date") {
            Some(d) => d.clone(),
            None => return false,
        };
        let date = &amzdate[..8];
        let credential = auth
            .split("Credential=")
            .nth(1)
            .and_then(|s| s.split(',').next())
            .unwrap_or("");
        let parts: Vec<&str> = credential.split('/').collect();
        if parts.len() != 5 || parts[1] != date || parts[3] != "s3" || parts[4] != "aws4_request" {
            return false;
        }
        let scope = format!("{date}/{}/s3/aws4_request", parts[2]);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amzdate}\n{scope}\n{}",
            hex_encode(&sha256(canonical_request.as_bytes()))
        );
        let key = signing_key("mock-secret", date, parts[2], "s3");
        hex_encode(&hmac_sha256(&key, string_to_sign.as_bytes())) == sig
    }

    fn spawn_mock(page_size: usize) -> (String, Arc<MockS3>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mock = Arc::new(MockS3 {
            objects: Mutex::new(BTreeMap::new()),
            page_size,
        });
        let m = mock.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = match stream {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                let (method, target, headers, body) = match read_request(&mut stream) {
                    Some(r) => r,
                    None => continue,
                };
                if !signature_ok(&method, &target, &headers, &body) {
                    respond(
                        &mut stream,
                        403,
                        "Forbidden",
                        b"<Error><Code>SignatureDoesNotMatch</Code></Error>",
                    );
                    continue;
                }
                let (path, query) = match target.split_once('?') {
                    Some((p, q)) => (p, q.to_string()),
                    None => (target.as_str(), String::new()),
                };
                // path = /bucket or /bucket/key...
                let seg: Vec<&str> = path.trim_start_matches('/').splitn(2, '/').collect();
                let bucket = seg[0];
                let key = seg.get(1).copied().unwrap_or("");
                let key = percent_decode(key);
                let mut objects = m.objects.lock().unwrap();
                if key.is_empty() && method == "GET" && query.contains("list-type=2") {
                    // ListObjectsV2 with optional prefix + pagination.
                    let prefix = query
                        .split('&')
                        .find(|kv| kv.starts_with("prefix="))
                        .map(|kv| percent_decode(kv.trim_start_matches("prefix=")))
                        .unwrap_or_default();
                    let token = query
                        .split('&')
                        .find(|kv| kv.starts_with("continuation-token="))
                        .map(|kv| kv.trim_start_matches("continuation-token=").to_string());
                    let all: Vec<String> = objects
                        .keys()
                        .filter(|k| k.starts_with(&prefix))
                        .cloned()
                        .collect();
                    let start: usize = token.as_deref().and_then(|t| t.parse().ok()).unwrap_or(0);
                    let page_size = if m.page_size == 0 {
                        all.len().max(1)
                    } else {
                        m.page_size
                    };
                    let end = (start + page_size).min(all.len());
                    let truncated = end < all.len();
                    let mut xml = String::from(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>",
                    );
                    xml.push_str(&format!(
                        "<Name>{bucket}</Name><Prefix>{prefix}</Prefix><IsTruncated>{truncated}</IsTruncated>"
                    ));
                    if truncated {
                        xml.push_str(&format!(
                            "<NextContinuationToken>{end}</NextContinuationToken>"
                        ));
                    }
                    for k in &all[start..end] {
                        let size = objects.get(k).map(|v| v.len()).unwrap_or(0);
                        let escaped = k.replace('&', "&amp;").replace('<', "&lt;");
                        xml.push_str(&format!(
                            "<Contents><Key>{escaped}</Key><Size>{size}</Size></Contents>"
                        ));
                    }
                    xml.push_str("</ListBucketResult>");
                    respond(&mut stream, 200, "OK", xml.as_bytes());
                } else if method == "PUT" {
                    objects.insert(key, body);
                    respond(&mut stream, 200, "OK", b"");
                } else if method == "GET" {
                    match objects.get(&key) {
                        Some(v) => respond(&mut stream, 200, "OK", v),
                        None => respond(
                            &mut stream,
                            404,
                            "Not Found",
                            b"<Error><Code>NoSuchKey</Code></Error>",
                        ),
                    }
                } else if method == "HEAD" {
                    let status = if objects.contains_key(&key) { 200 } else { 404 };
                    respond(&mut stream, status, "X", b"");
                } else if method == "DELETE" {
                    objects.remove(&key);
                    respond(&mut stream, 204, "No Content", b"");
                } else {
                    respond(&mut stream, 400, "Bad Request", b"");
                }
            }
        });
        (format!("http://{addr}"), mock)
    }

    fn percent_decode(s: &str) -> String {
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

    fn mock_store(endpoint: &str) -> S3ObjectStore {
        S3ObjectStore::new(S3Config {
            endpoint: endpoint.into(),
            bucket: "test-bucket".into(),
            region: "us-east-1".into(),
            access_key: "mock-access".into(),
            secret_key: "mock-secret".into(),
        })
        .unwrap()
    }

    /// Full roundtrip against the mock; the mock rejects any request whose
    /// SigV4 signature it cannot recompute, so success proves the client's
    /// canonical request / signing key / authorization are correct.
    #[test]
    fn s3_mock_roundtrip_signature_verified() {
        let (endpoint, mock) = spawn_mock(0);
        let store = mock_store(&endpoint);
        assert_eq!(store.name(), "s3");

        store.put("backups/id1/wal.bin", b"wal-bytes").unwrap();
        store.put("backups/id1/manifest", b"m=1").unwrap();
        store.put("backups/id2/wal.bin", b"other").unwrap();
        assert!(store.exists("backups/id1/wal.bin").unwrap());
        assert!(!store.exists("backups/missing").unwrap());
        assert_eq!(store.get("backups/id1/wal.bin").unwrap(), b"wal-bytes");
        assert!(matches!(
            store.get("backups/missing").unwrap_err(),
            DbError::NotFound(_)
        ));
        let listed = store.list("backups/id1/").unwrap();
        assert_eq!(listed, vec!["backups/id1/manifest", "backups/id1/wal.bin"]);
        let all = store.list("").unwrap();
        assert_eq!(all.len(), 3);
        store.delete("backups/id1/wal.bin").unwrap();
        store.delete("backups/id1/wal.bin").unwrap(); // idempotent
        assert!(!store.exists("backups/id1/wal.bin").unwrap());
        assert_eq!(mock.objects.lock().unwrap().len(), 2);
        // Overwrite semantics.
        store.put("backups/id2/wal.bin", b"new").unwrap();
        assert_eq!(store.get("backups/id2/wal.bin").unwrap(), b"new");
    }

    #[test]
    fn s3_mock_list_pagination() {
        let (endpoint, _mock) = spawn_mock(2);
        let store = mock_store(&endpoint);
        for i in 0..5 {
            store.put(&format!("p/{i}.bin"), b"x").unwrap();
        }
        let keys = store.list("p/").unwrap();
        assert_eq!(keys.len(), 5);
        assert_eq!(keys[0], "p/0.bin");
        assert_eq!(keys[4], "p/4.bin");
    }

    #[test]
    fn s3_mock_special_char_keys() {
        let (endpoint, _mock) = spawn_mock(0);
        let store = mock_store(&endpoint);
        let key = "dir/a b&c=d.bin";
        store.put(key, b"special").unwrap();
        assert_eq!(store.get(key).unwrap(), b"special");
        assert!(store.list("dir/").unwrap().contains(&key.to_string()));
        store.delete(key).unwrap();
        assert!(!store.exists(key).unwrap());
    }

    #[test]
    fn s3_bad_signature_is_rejected() {
        let (endpoint, _mock) = spawn_mock(0);
        let mut cfg = mock_store(&endpoint).config().clone();
        cfg.secret_key = "wrong-secret".into();
        let store = S3ObjectStore::new(cfg).unwrap();
        let err = store.put("k", b"v").unwrap_err();
        assert!(
            matches!(err, DbError::Invalid(_)),
            "expected 403 mapped to Invalid, got {err:?}"
        );
    }
}
