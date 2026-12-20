//! PostgreSQL wire protocol v3 gateway for PolyDB (ULYS-351).
//!
//! Exposes the database via the standard PostgreSQL protocol so that
//! `psql`, pgAdmin, DBeaver, pgbench and PG client libraries can connect.
//! Dependency-free by design (ULYS-341 P1/V1): `std::net` + threads instead
//! of tokio, and [`crate::pg_crypto`] instead of a crypto crate.
//!
//! Implemented protocol surface:
//! - Startup: SSLRequest/GSSENCRequest (declined → plaintext), CancelRequest,
//!   protocol version negotiation, startup parameters
//! - Authentication: trust (default), MD5, SCRAM-SHA-256 (RFC 5802 / RFC 7677)
//! - Simple Query ('Q') incl. EmptyQueryResponse
//! - Extended Query: Parse/Bind/Describe/Execute/Close/Flush/Sync with
//!   prepared-statement and portal state, row-count-limited Execute
//!   (PortalSuspended), and skip-until-Sync error recovery
//! - COPY: `COPY ... TO STDOUT` (CopyOutResponse/CopyData/CopyDone) and
//!   `COPY ... FROM STDIN` (CopyInResponse/CopyData/CopyDone/CopyFail)
//! - ParameterStatus, BackendKeyData, ReadyForQuery, ErrorResponse
//!
//! All integers on the wire are big-endian (network byte order), per the
//! PostgreSQL protocol specification.
//!
//! V1 limitations (tracked on ULYS-351):
//! - TLS is not terminated here yet: SSLRequest is declined with 'N' and
//!   clients fall back to plaintext (`sslmode=prefer`). rustls support is a
//!   follow-up because it would be the project's first third-party dependency.
//! - The SQL backend is a canned engine ([`CannedSqlEngine`]); a real SQL
//!   engine is P3/P3.5 scope. Protocol behaviour, not SQL semantics, is what
//!   this module guarantees.
//! - The nonce/salt random source is not a CSPRNG (see [`crate::pg_crypto`]).

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use crate::model::{Command, DataModel, Descriptor, Engine, Response, PROTOCOL_VERSION};
use crate::pg_crypto;
use crate::registry::PluginManager;

/// Frontend message size cap (bytes, including the length field). Guards
/// against hostile length prefixes causing huge allocations.
const MAX_MESSAGE_LEN: usize = 64 * 1024 * 1024;
/// Startup packet size cap.
const MAX_STARTUP_LEN: usize = 1024 * 1024;
/// SCRAM iteration count advertised to clients.
const SCRAM_ITERATIONS: u32 = 4096;

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Authentication method required of connecting clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMethod {
    /// No password check (V1 default, loopback development).
    Trust,
    /// PostgreSQL MD5 challenge-response.
    Md5,
    /// SCRAM-SHA-256 (RFC 7677), the modern PostgreSQL default.
    ScramSha256,
}

/// Gateway runtime configuration.
#[derive(Debug, Clone)]
pub struct GatewayConfig {
    pub auth: AuthMethod,
    /// Password expected from clients (required for MD5 / SCRAM).
    pub password: String,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            auth: AuthMethod::Trust,
            password: String::new(),
        }
    }
}

// ---------------------------------------------------------------------------
// Canned SQL engine (V1 placeholder for the real SQL engine, P3/P3.5)
// ---------------------------------------------------------------------------

/// A minimal SQL engine that responds to any query with a canned result.
/// The wire protocol is fully implemented; the SQL backend is a placeholder
/// until the real SQL engine lands.
pub struct CannedSqlEngine;

impl Engine for CannedSqlEngine {
    fn descriptor(&self) -> Descriptor {
        Descriptor {
            name: "pg-sql".into(),
            model: DataModel::Relational,
            protocol: PROTOCOL_VERSION,
            storage_id: "canned-sql-v1".into(),
        }
    }

    fn execute(&self, command: Command) -> crate::error::Result<Response> {
        match command {
            Command::SqlQuery { .. } => Ok(Response::Text(
                "PolyDB PostgreSQL gateway (V1 canned engine — real SQL engine is P3 scope)".into(),
            )),
            Command::SqlExec { .. } | Command::Ping => Ok(Response::Ack),
            _ => Ok(Response::Ack),
        }
    }
}

// ---------------------------------------------------------------------------
// Wire primitives — ALL integers are big-endian (network byte order)
// ---------------------------------------------------------------------------

/// Write a framed backend message: tag byte + Int32 length (self-inclusive).
fn write_msg(stream: &mut TcpStream, tag: u8, body: &[u8]) -> io::Result<()> {
    let len = (body.len() + 4) as i32;
    let mut buf = Vec::with_capacity(body.len() + 5);
    buf.push(tag);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(body);
    stream.write_all(&buf)?;
    stream.flush()
}

/// Read exactly `n` bytes. `Ok(None)` on clean EOF before any byte.
fn read_n(stream: &mut TcpStream, n: usize) -> io::Result<Option<Vec<u8>>> {
    let mut buf = vec![0u8; n];
    let mut read = 0;
    while read < n {
        match stream.read(&mut buf[read..]) {
            Ok(0) => {
                if read == 0 {
                    return Ok(None);
                }
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated message",
                ));
            }
            Ok(k) => read += k,
            Err(e) => return Err(e),
        }
    }
    Ok(Some(buf))
}

fn read_u8(stream: &mut TcpStream) -> io::Result<Option<u8>> {
    let mut buf = [0u8; 1];
    match stream.read(&mut buf) {
        Ok(0) => Ok(None),
        Ok(_) => Ok(Some(buf[0])),
        Err(e) => Err(e),
    }
}

fn read_i32_be(stream: &mut TcpStream) -> io::Result<Option<i32>> {
    match read_n(stream, 4)? {
        None => Ok(None),
        Some(b) => Ok(Some(i32::from_be_bytes(b.try_into().unwrap()))),
    }
}

/// Read a framed frontend message: tag + Int32 length + body.
/// Returns `Ok(None)` on clean EOF. Rejects malformed lengths.
fn read_message(stream: &mut TcpStream) -> io::Result<Option<(u8, Vec<u8>)>> {
    let tag = match read_u8(stream)? {
        None => return Ok(None),
        Some(t) => t,
    };
    let length = match read_i32_be(stream)? {
        None => {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated length",
            ))
        }
        Some(l) => l,
    };
    if length < 4 || length as usize > MAX_MESSAGE_LEN {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid message length",
        ));
    }
    let body = read_n(stream, (length as usize) - 4)?
        .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated message body"))?;
    Ok(Some((tag, body)))
}

/// Read a NUL-terminated string from a byte buffer at `offset`.
/// Returns the string and the offset just past the NUL.
fn read_cstring(data: &[u8], offset: usize) -> Option<(String, usize)> {
    let end = data[offset..].iter().position(|&b| b == 0)? + offset;
    let s = String::from_utf8_lossy(&data[offset..end]).into_owned();
    Some((s, end + 1))
}

fn put_i16(buf: &mut Vec<u8>, v: i16) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn put_i32(buf: &mut Vec<u8>, v: i32) {
    buf.extend_from_slice(&v.to_be_bytes());
}

fn get_i16(data: &[u8], offset: usize) -> Option<i16> {
    Some(i16::from_be_bytes(
        data.get(offset..offset + 2)?.try_into().ok()?,
    ))
}

fn get_i32(data: &[u8], offset: usize) -> Option<i32> {
    Some(i32::from_be_bytes(
        data.get(offset..offset + 4)?.try_into().ok()?,
    ))
}

// ---------------------------------------------------------------------------
// Backend message builders
// ---------------------------------------------------------------------------

fn send_auth_ok(stream: &mut TcpStream) -> io::Result<()> {
    write_msg(stream, b'R', &0i32.to_be_bytes())
}

fn send_parameter_status(stream: &mut TcpStream, name: &str, value: &str) -> io::Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
    write_msg(stream, b'S', &body)
}

fn send_backend_key_data(stream: &mut TcpStream, pid: i32, secret: i32) -> io::Result<()> {
    let mut body = Vec::new();
    put_i32(&mut body, pid);
    put_i32(&mut body, secret);
    write_msg(stream, b'K', &body)
}

fn send_ready(stream: &mut TcpStream, tx_status: u8) -> io::Result<()> {
    write_msg(stream, b'Z', &[tx_status])
}

/// ErrorResponse / NoticeResponse field layout.
fn send_error(stream: &mut TcpStream, severity: &str, code: &str, message: &str) -> io::Result<()> {
    let mut body = Vec::new();
    for (field, value) in [
        (b'S', severity),
        (b'V', severity),
        (b'C', code),
        (b'M', message),
    ] {
        body.push(field);
        body.extend_from_slice(value.as_bytes());
        body.push(0);
    }
    body.push(0); // terminator
    write_msg(stream, b'E', &body)
}

/// RowDescription for the V1 canned result shape: one text column.
fn send_row_description(stream: &mut TcpStream, columns: &[&str]) -> io::Result<()> {
    let mut body = Vec::new();
    put_i16(&mut body, columns.len() as i16);
    for name in columns {
        body.extend_from_slice(name.as_bytes());
        body.push(0);
        put_i32(&mut body, 0); // table OID
        put_i16(&mut body, 0); // column attribute number
        put_i32(&mut body, 25); // type OID: text
        put_i16(&mut body, -1); // type size: variable
        put_i32(&mut body, -1); // type modifier
        put_i16(&mut body, 0); // format: text
    }
    write_msg(stream, b'T', &body)
}

fn send_no_data(stream: &mut TcpStream) -> io::Result<()> {
    write_msg(stream, b'n', &[])
}

fn send_data_row(stream: &mut TcpStream, values: &[Option<String>]) -> io::Result<()> {
    let mut body = Vec::new();
    put_i16(&mut body, values.len() as i16);
    for value in values {
        match value {
            None => put_i32(&mut body, -1),
            Some(text) => {
                put_i32(&mut body, text.len() as i32);
                body.extend_from_slice(text.as_bytes());
            }
        }
    }
    write_msg(stream, b'D', &body)
}

fn send_command_complete(stream: &mut TcpStream, tag: &str) -> io::Result<()> {
    let mut body = Vec::from(tag.as_bytes());
    body.push(0);
    write_msg(stream, b'C', &body)
}

fn send_empty_query(stream: &mut TcpStream) -> io::Result<()> {
    write_msg(stream, b'I', &[])
}

// ---------------------------------------------------------------------------
// Startup & authentication
// ---------------------------------------------------------------------------

/// Read the startup packet, declining SSL/GSS encryption requests and
/// swallowing cancel requests. Returns the startup parameter map.
fn read_startup(stream: &mut TcpStream) -> io::Result<Option<HashMap<String, String>>> {
    loop {
        let length = match read_i32_be(stream)? {
            None => return Ok(None),
            Some(l) => l,
        };
        if length < 8 || length as usize > MAX_STARTUP_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid startup length",
            ));
        }
        let code = match read_i32_be(stream)? {
            None => return Ok(None),
            Some(c) => c,
        };
        let body = read_n(stream, (length as usize) - 8)?.ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "truncated startup body")
        })?;

        match code {
            80877103 | 80877104 => {
                // SSLRequest / GSSENCRequest: decline, client falls back to
                // plaintext. TLS termination is a tracked follow-up.
                stream.write_all(b"N")?;
                stream.flush()?;
                continue;
            }
            80877102 => {
                // CancelRequest: V1 has no cancellable backends; acknowledge
                // by closing the connection (libpq opens a fresh one anyway).
                return Ok(None);
            }
            196608 => {
                // Protocol 3.0
                let mut params = HashMap::new();
                let mut offset = 0;
                while offset < body.len() {
                    let (key, next) = match read_cstring(&body, offset) {
                        Some(kv) => kv,
                        None => break,
                    };
                    if key.is_empty() {
                        break;
                    }
                    let (value, next) = match read_cstring(&body, next) {
                        Some(kv) => kv,
                        None => break,
                    };
                    params.insert(key, value);
                    offset = next;
                }
                return Ok(Some(params));
            }
            major if major >> 16 == 3 => {
                // Unknown 3.x minor: negotiate down is not possible; reject.
                send_error(
                    stream,
                    "FATAL",
                    "0A000",
                    "unsupported protocol version (only 3.0)",
                )?;
                return Ok(None);
            }
            _ => {
                send_error(
                    stream,
                    "FATAL",
                    "0A000",
                    "unsupported protocol version (only 3.0)",
                )?;
                return Ok(None);
            }
        }
    }
}

/// Read a frontend password message ('p') body as a NUL-terminated string.
fn read_password_string(stream: &mut TcpStream) -> io::Result<Option<String>> {
    match read_message(stream)? {
        None => Ok(None),
        Some((b'p', body)) => {
            let (password, _) = read_cstring(&body, 0).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "unterminated password")
            })?;
            Ok(Some(password))
        }
        Some((tag, _)) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected password message, got '{tag}'"),
        )),
    }
}

/// MD5 challenge-response: client sends
/// `"md5" + hex(md5(hex(md5(password + user)) + salt))`.
fn authenticate_md5(stream: &mut TcpStream, user: &str, password: &str) -> io::Result<bool> {
    let salt = pg_crypto::random_bytes(4);
    let mut body = Vec::new();
    put_i32(&mut body, 5); // AuthenticationMD5Password
    body.extend_from_slice(&salt);
    write_msg(stream, b'R', &body)?;

    let response = match read_password_string(stream)? {
        None => return Ok(false),
        Some(r) => r,
    };
    let inner = pg_crypto::hex_encode(&pg_crypto::md5(format!("{password}{user}").as_bytes()));
    let mut outer_input = inner.into_bytes();
    outer_input.extend_from_slice(&salt);
    let expected = format!(
        "md5{}",
        pg_crypto::hex_encode(&pg_crypto::md5(&outer_input))
    );
    Ok(response == expected)
}

/// State kept between the SASL round-trips of one SCRAM exchange.
struct ScramState {
    client_nonce: String,
    server_nonce: String,
    client_first_bare: String,
    server_first: String,
    salted_password: [u8; 32],
    gs2_header: String,
}

/// SCRAM-SHA-256 server side (RFC 5802 / RFC 7677).
fn authenticate_scram(stream: &mut TcpStream, password: &str) -> io::Result<bool> {
    // AuthenticationSASL: offer SCRAM-SHA-256 only.
    let mut body = Vec::new();
    put_i32(&mut body, 10);
    body.extend_from_slice(b"SCRAM-SHA-256\0\0");
    write_msg(stream, b'R', &body)?;

    // SASLInitialResponse: mechanism name + Int32 len + client-first-message.
    let (tag, initial) = match read_message(stream)? {
        None => return Ok(false),
        Some(msg) => msg,
    };
    if tag != b'p' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected SASLInitialResponse",
        ));
    }
    let (mechanism, offset) = match read_cstring(&initial, 0) {
        Some(kv) => kv,
        None => return Ok(false),
    };
    if mechanism != "SCRAM-SHA-256" {
        send_error(stream, "FATAL", "28000", "unsupported SASL mechanism")?;
        return Ok(false);
    }
    let client_first_len = match get_i32(&initial, offset) {
        Some(l) if l >= 0 => l as usize,
        _ => return Ok(false),
    };
    let client_first = match initial.get(offset + 4..offset + 4 + client_first_len) {
        Some(b) => String::from_utf8_lossy(b).into_owned(),
        None => return Ok(false),
    };

    // gs2-header: "n,," (no channel binding) or "y,," (client supports CB,
    // server does not). "p=" demands channel binding, which V1 lacks.
    let (gs2_header, client_first_bare) = match client_first.split_once(",,") {
        Some((gs2, bare)) if gs2 == "n" || gs2 == "y" => (format!("{gs2},,"), bare.to_string()),
        _ => {
            send_error(
                stream,
                "FATAL",
                "28000",
                "channel binding not supported by this server",
            )?;
            return Ok(false);
        }
    };
    let mut client_nonce = None;
    for attr in client_first_bare.split(',') {
        if let Some(nonce) = attr.strip_prefix("r=") {
            client_nonce = Some(nonce.to_string());
        }
    }
    let client_nonce = match client_nonce {
        Some(n) if !n.is_empty() => n,
        _ => {
            send_error(stream, "FATAL", "28000", "malformed SCRAM client-first")?;
            return Ok(false);
        }
    };

    let server_nonce = pg_crypto::random_nonce(18);
    let combined_nonce = format!("{client_nonce}{server_nonce}");
    let salt = pg_crypto::random_bytes(16);
    let server_first = format!(
        "r={combined_nonce},s={},i={SCRAM_ITERATIONS}",
        pg_crypto::base64_encode(&salt)
    );
    let salted_password = pg_crypto::hi(password.as_bytes(), &salt, SCRAM_ITERATIONS);

    // AuthenticationSASLContinue.
    let mut body = Vec::new();
    put_i32(&mut body, 11);
    body.extend_from_slice(server_first.as_bytes());
    write_msg(stream, b'R', &body)?;

    let state = ScramState {
        client_nonce,
        server_nonce,
        client_first_bare,
        server_first,
        salted_password,
        gs2_header,
    };

    // SASLResponse: client-final-message.
    let (tag, final_msg) = match read_message(stream)? {
        None => return Ok(false),
        Some(msg) => msg,
    };
    if tag != b'p' {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected SASLResponse",
        ));
    }
    let client_final = String::from_utf8_lossy(&final_msg).into_owned();
    verify_scram_final(stream, &state, &client_final)
}

fn verify_scram_final(
    stream: &mut TcpStream,
    state: &ScramState,
    client_final: &str,
) -> io::Result<bool> {
    let mut channel_binding = None;
    let mut nonce = None;
    let mut proof_b64 = None;
    for attr in client_final.split(',') {
        if let Some(v) = attr.strip_prefix("c=") {
            channel_binding = Some(v.to_string());
        } else if let Some(v) = attr.strip_prefix("r=") {
            nonce = Some(v.to_string());
        } else if let Some(v) = attr.strip_prefix("p=") {
            proof_b64 = Some(v.to_string());
        }
    }
    let fail = |stream: &mut TcpStream, msg: &str| -> io::Result<bool> {
        send_error(stream, "FATAL", "28P01", msg)?;
        Ok(false)
    };

    // Channel binding data must be base64 of the gs2 header we received.
    let expected_c = pg_crypto::base64_encode(state.gs2_header.as_bytes());
    match channel_binding {
        Some(c) if c == expected_c => {}
        _ => return fail(stream, "SCRAM channel binding mismatch"),
    }
    let combined = format!("{}{}", state.client_nonce, state.server_nonce);
    match nonce {
        Some(n) if n == combined => {}
        _ => return fail(stream, "SCRAM nonce mismatch"),
    }
    let proof = match proof_b64.and_then(|p| pg_crypto::base64_decode(&p)) {
        Some(p) if p.len() == 32 => p,
        _ => return fail(stream, "malformed SCRAM proof"),
    };

    let client_final_without_proof = match client_final.rsplit_once(",p=") {
        Some((prefix, _)) => prefix.to_string(),
        None => return fail(stream, "malformed SCRAM client-final"),
    };
    let auth_message = format!(
        "{},{},{}",
        state.client_first_bare, state.server_first, client_final_without_proof
    );

    let client_key = pg_crypto::hmac_sha256(&state.salted_password, b"Client Key");
    let stored_key = pg_crypto::sha256(&client_key);
    let client_signature = pg_crypto::hmac_sha256(&stored_key, auth_message.as_bytes());
    let recovered: Vec<u8> = proof
        .iter()
        .zip(client_signature.iter())
        .map(|(a, b)| a ^ b)
        .collect();
    if pg_crypto::sha256(&recovered) != stored_key {
        return fail(stream, "password authentication failed");
    }

    let server_key = pg_crypto::hmac_sha256(&state.salted_password, b"Server Key");
    let server_signature = pg_crypto::hmac_sha256(&server_key, auth_message.as_bytes());
    let server_final = format!("v={}", pg_crypto::base64_encode(&server_signature));

    // AuthenticationSASLFinal, then AuthenticationOk.
    let mut body = Vec::new();
    put_i32(&mut body, 12);
    body.extend_from_slice(server_final.as_bytes());
    write_msg(stream, b'R', &body)?;
    Ok(true)
}

/// Run the configured authentication exchange. Returns true on success.
fn authenticate(stream: &mut TcpStream, config: &GatewayConfig, user: &str) -> io::Result<bool> {
    match config.auth {
        AuthMethod::Trust => Ok(true),
        AuthMethod::Md5 => {
            let ok = authenticate_md5(stream, user, &config.password)?;
            if !ok {
                send_error(stream, "FATAL", "28P01", "password authentication failed")?;
            }
            Ok(ok)
        }
        AuthMethod::ScramSha256 => authenticate_scram(stream, &config.password),
    }
}

// ---------------------------------------------------------------------------
// Query execution (canned engine) + result shaping
// ---------------------------------------------------------------------------

/// One result row: a list of nullable text columns.
type Row = Vec<Option<String>>;

/// Shape an engine response into (column names, rows).
fn response_shape(response: &Response) -> (Vec<String>, Vec<Row>) {
    match response {
        Response::Text(t) => (vec!["result".into()], vec![vec![Some(t.clone())]]),
        Response::Value(Some(bytes)) => (
            vec!["result".into()],
            vec![vec![Some(String::from_utf8_lossy(bytes).into_owned())]],
        ),
        Response::Value(None) => (vec!["result".into()], vec![vec![None]]),
        Response::Items(items) => (
            vec!["key".into(), "value".into()],
            items
                .iter()
                .map(|(k, v)| {
                    vec![
                        Some(k.clone()),
                        Some(String::from_utf8_lossy(v).into_owned()),
                    ]
                })
                .collect(),
        ),
        Response::Ack => (Vec::new(), Vec::new()),
    }
}

/// CommandComplete tag for a statement.
fn command_tag(sql: &str, row_count: usize) -> String {
    let first = sql
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    match first.as_str() {
        "SELECT" | "SHOW" | "VALUES" | "TABLE" | "EXPLAIN" => format!("SELECT {row_count}"),
        "INSERT" => format!("INSERT 0 {row_count}"),
        "UPDATE" | "DELETE" | "MERGE" => format!("{first} {row_count}"),
        "COPY" => format!("COPY {row_count}"),
        "CREATE" => {
            let second = sql
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .to_ascii_uppercase();
            if second.is_empty() {
                "CREATE".into()
            } else {
                format!("CREATE {second}")
            }
        }
        "DROP" => {
            let second = sql
                .split_whitespace()
                .nth(1)
                .unwrap_or("")
                .to_ascii_uppercase();
            if second.is_empty() {
                "DROP".into()
            } else {
                format!("DROP {second}")
            }
        }
        "" => String::new(),
        other => other.to_string(),
    }
}

fn is_select_like(sql: &str) -> bool {
    let upper = sql.trim_start().to_ascii_uppercase();
    upper.starts_with("SELECT")
        || upper.starts_with("SHOW")
        || upper.starts_with("VALUES")
        || upper.starts_with("TABLE")
        || upper.starts_with("EXPLAIN")
        || upper.starts_with("WITH")
}

/// Route a SQL statement through the plugin manager and shape the result.
fn execute_sql(
    manager: &Arc<Mutex<PluginManager>>,
    route: &str,
    sql: &str,
) -> io::Result<(String, Vec<String>, Vec<Row>)> {
    let command = if is_select_like(sql) {
        Command::SqlQuery { sql: sql.into() }
    } else {
        Command::SqlExec { sql: sql.into() }
    };
    let response = manager
        .lock()
        .map_err(|_| io::Error::other("plugin manager poisoned"))?
        .execute(route, command)
        .map_err(|e| io::Error::other(e.to_string()))?;
    let (columns, rows) = response_shape(&response);
    let tag = command_tag(sql, rows.len());
    Ok((tag, columns, rows))
}

/// Substitute `$n` placeholders with bound parameter literals (V1: textual
/// substitution with SQL quoting; a real parser belongs to the SQL engine).
fn substitute_params(sql: &str, params: &[Option<String>], oids: &[u32]) -> String {
    let mut out = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let mut chars = sql.char_indices().peekable();
    while let Some((i, ch)) = chars.next() {
        if ch == '$' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                j += 1;
            }
            if j > i + 1 {
                let index: usize = sql[i + 1..j].parse().unwrap_or(0);
                if index >= 1 && index <= params.len() {
                    match &params[index - 1] {
                        None => out.push_str("NULL"),
                        Some(value) => {
                            let oid = oids.get(index - 1).copied().unwrap_or(25);
                            let numeric_oid = matches!(oid, 20 | 21 | 23 | 700 | 701 | 1700);
                            let looks_numeric = !value.is_empty()
                                && value.bytes().all(|b| {
                                    b.is_ascii_digit() || b == b'-' || b == b'+' || b == b'.'
                                });
                            if numeric_oid && looks_numeric {
                                out.push_str(value);
                            } else {
                                out.push('\'');
                                for c in value.chars() {
                                    if c == '\'' {
                                        out.push('\'');
                                    }
                                    out.push(c);
                                }
                                out.push('\'');
                            }
                        }
                    }
                    // Skip the placeholder's digits in the char iterator.
                    while let Some(&(k, _)) = chars.peek() {
                        if k < j {
                            chars.next();
                        } else {
                            break;
                        }
                    }
                    continue;
                }
            }
        }
        out.push(ch);
    }
    out
}

// ---------------------------------------------------------------------------
// Extended-query state
// ---------------------------------------------------------------------------

struct Prepared {
    query: String,
    param_oids: Vec<u32>,
}

struct Portal {
    query: String,
    params: Vec<Option<String>>,
    param_oids: Vec<u32>,
    rows: Option<Vec<Row>>,
    tag: String,
    pos: usize,
}

#[derive(Default)]
struct ExtendedState {
    statements: HashMap<String, Prepared>,
    portals: HashMap<String, Portal>,
    /// After an extended-protocol error, skip messages until Sync.
    skip_until_sync: bool,
}

// ---------------------------------------------------------------------------
// Connection handler
// ---------------------------------------------------------------------------

fn handle_connection(
    mut stream: TcpStream,
    manager: Arc<Mutex<PluginManager>>,
    route: String,
    config: GatewayConfig,
) -> io::Result<()> {
    let params = match read_startup(&mut stream)? {
        None => return Ok(()),
        Some(p) => p,
    };
    let user = params.get("user").cloned().unwrap_or_default();

    if !authenticate(&mut stream, &config, &user)? {
        // authenticate() already sent the FATAL error where appropriate.
        return Ok(());
    }
    send_auth_ok(&mut stream)?;

    // ParameterStatus values clients commonly inspect.
    for (name, value) in [
        ("server_version", "14.0 (PolyDB)"),
        ("server_encoding", "UTF8"),
        ("client_encoding", "UTF8"),
        ("DateStyle", "ISO, MDY"),
        ("TimeZone", "UTC"),
        ("integer_datetimes", "on"),
        ("standard_conforming_strings", "on"),
        ("is_superuser", "on"),
    ] {
        send_parameter_status(&mut stream, name, value)?;
    }
    let key = pg_crypto::random_bytes(8);
    let pid = i32::from_be_bytes(key[0..4].try_into().unwrap()) & 0x7FFF_FFFF;
    let secret = i32::from_be_bytes(key[4..8].try_into().unwrap());
    send_backend_key_data(&mut stream, pid, secret)?;
    send_ready(&mut stream, b'I')?;

    let mut ext = ExtendedState::default();

    loop {
        let (tag, body) = match read_message(&mut stream) {
            Ok(Some(msg)) => msg,
            Ok(None) => return Ok(()), // clean disconnect
            Err(e) => return Err(e),
        };

        if tag == b'X' {
            return Ok(()); // Terminate
        }

        // Extended-protocol error recovery: ignore everything until Sync.
        if ext.skip_until_sync && tag != b'S' {
            continue;
        }

        match tag {
            b'Q' => {
                let (sql, _) = match read_cstring(&body, 0) {
                    Some(kv) => kv,
                    None => {
                        send_error(&mut stream, "ERROR", "08P01", "unterminated query")?;
                        send_ready(&mut stream, b'I')?;
                        continue;
                    }
                };
                handle_simple_query(&mut stream, &manager, &route, &sql)?;
            }
            b'P' => handle_parse(&mut stream, &mut ext, &body)?,
            b'B' => handle_bind(&mut stream, &mut ext, &body)?,
            b'D' => handle_describe(&mut stream, &mut ext, &body)?,
            b'E' => handle_execute(&mut stream, &manager, &route, &mut ext, &body)?,
            b'C' => handle_close(&mut stream, &mut ext, &body)?,
            b'H' => {
                stream.flush()?; // Flush: deliver pending output (we flush per message)
            }
            b'S' => {
                ext.skip_until_sync = false;
                send_ready(&mut stream, b'I')?;
            }
            b'd' | b'c' | b'f' => {
                // COPY data outside COPY mode is a protocol violation;
                // PostgreSQL closes the connection.
                send_error(
                    &mut stream,
                    "FATAL",
                    "08P01",
                    "COPY message outside of COPY mode",
                )?;
                return Ok(());
            }
            _ => {
                send_error(
                    &mut stream,
                    "FATAL",
                    "08P01",
                    &format!("invalid frontend message type '{tag}'"),
                )?;
                return Ok(());
            }
        }
    }
}

/// Report an error in the extended protocol and enter skip-until-Sync mode.
fn ext_error(
    stream: &mut TcpStream,
    ext: &mut ExtendedState,
    code: &str,
    message: &str,
) -> io::Result<()> {
    send_error(stream, "ERROR", code, message)?;
    ext.skip_until_sync = true;
    Ok(())
}

// ---------------------------------------------------------------------------
// Simple Query
// ---------------------------------------------------------------------------

fn handle_simple_query(
    stream: &mut TcpStream,
    manager: &Arc<Mutex<PluginManager>>,
    route: &str,
    sql: &str,
) -> io::Result<()> {
    let trimmed = sql.trim();
    if trimmed.is_empty() {
        send_empty_query(stream)?;
        return send_ready(stream, b'I');
    }

    let upper = trimmed.to_ascii_uppercase();
    if upper.starts_with("COPY") {
        if upper.contains("TO STDOUT") {
            return handle_copy_out(stream, manager, route, trimmed);
        }
        if upper.contains("FROM STDIN") {
            return handle_copy_in(stream);
        }
        send_error(
            stream,
            "ERROR",
            "0A000",
            "only COPY TO STDOUT / FROM STDIN is supported",
        )?;
        return send_ready(stream, b'I');
    }

    match execute_sql(manager, route, trimmed) {
        Ok((tag, columns, rows)) => {
            if !columns.is_empty() {
                let names: Vec<&str> = columns.iter().map(|s| s.as_str()).collect();
                send_row_description(stream, &names)?;
                for row in &rows {
                    send_data_row(stream, row)?;
                }
            }
            send_command_complete(stream, &tag)?;
        }
        Err(e) => {
            send_error(stream, "ERROR", "XX000", &e.to_string())?;
        }
    }
    send_ready(stream, b'I')
}

// ---------------------------------------------------------------------------
// COPY subprotocol
// ---------------------------------------------------------------------------

/// COPY ... TO STDOUT: CopyOutResponse, CopyData rows, CopyDone, tag.
fn handle_copy_out(
    stream: &mut TcpStream,
    manager: &Arc<Mutex<PluginManager>>,
    route: &str,
    sql: &str,
) -> io::Result<()> {
    let rows = match execute_sql(manager, route, sql) {
        Ok((_, _, rows)) => rows,
        Err(e) => {
            send_error(stream, "ERROR", "XX000", &e.to_string())?;
            return send_ready(stream, b'I');
        }
    };
    // CopyOutResponse: overall format 0 (text), one column, text format.
    let mut body = Vec::new();
    body.push(0);
    put_i16(&mut body, 1);
    put_i16(&mut body, 0);
    write_msg(stream, b'H', &body)?;
    for row in &rows {
        let text = row
            .iter()
            .map(|v| v.clone().unwrap_or_else(|| "\\N".into()))
            .collect::<Vec<_>>()
            .join("\t");
        let mut data = text.into_bytes();
        data.push(b'\n');
        write_msg(stream, b'd', &data)?;
    }
    write_msg(stream, b'c', &[])?; // CopyDone
    send_command_complete(stream, &format!("COPY {}", rows.len()))?;
    send_ready(stream, b'I')
}

/// COPY ... FROM STDIN: CopyInResponse, then consume CopyData/CopyDone/CopyFail.
fn handle_copy_in(stream: &mut TcpStream) -> io::Result<()> {
    // CopyInResponse: overall format 0 (text), one column, text format.
    let mut body = Vec::new();
    body.push(0);
    put_i16(&mut body, 1);
    put_i16(&mut body, 0);
    write_msg(stream, b'G', &body)?;

    let mut row_count: usize = 0;
    loop {
        let (tag, data) = match read_message(stream)? {
            None => return Ok(()),
            Some(msg) => msg,
        };
        match tag {
            b'd' => {
                row_count += data.iter().filter(|&&b| b == b'\n').count();
            }
            b'c' => {
                // CopyDone: V1 canned engine discards the payload; the real
                // engine (P3) will ingest it.
                send_command_complete(stream, &format!("COPY {row_count}"))?;
                return send_ready(stream, b'I');
            }
            b'f' => {
                let (message, _) =
                    read_cstring(&data, 0).unwrap_or_else(|| ("COPY failed".into(), 0));
                send_error(stream, "ERROR", "57014", &message)?;
                return send_ready(stream, b'I');
            }
            b'X' => return Ok(()),
            _ => {
                send_error(
                    stream,
                    "ERROR",
                    "08P01",
                    "unexpected message during COPY FROM STDIN",
                )?;
                return send_ready(stream, b'I');
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Extended Query protocol
// ---------------------------------------------------------------------------

fn handle_parse(stream: &mut TcpStream, ext: &mut ExtendedState, body: &[u8]) -> io::Result<()> {
    let (name, offset) = match read_cstring(body, 0) {
        Some(kv) => kv,
        None => return ext_error(stream, ext, "08P01", "unterminated statement name"),
    };
    let (query, offset) = match read_cstring(body, offset) {
        Some(kv) => kv,
        None => return ext_error(stream, ext, "08P01", "unterminated query"),
    };
    let count = match get_i16(body, offset) {
        Some(n) if n >= 0 => n as usize,
        _ => return ext_error(stream, ext, "08P01", "invalid parameter count"),
    };
    let mut param_oids = Vec::with_capacity(count);
    for i in 0..count {
        match get_i32(body, offset + 2 + i * 4) {
            Some(oid) => param_oids.push(oid as u32),
            None => return ext_error(stream, ext, "08P01", "truncated parameter types"),
        }
    }
    if !name.is_empty() && ext.statements.contains_key(&name) {
        return ext_error(
            stream,
            ext,
            "42P05",
            &format!("prepared statement \"{name}\" already exists"),
        );
    }
    ext.statements.insert(name, Prepared { query, param_oids });
    write_msg(stream, b'1', &[]) // ParseComplete
}

fn handle_bind(stream: &mut TcpStream, ext: &mut ExtendedState, body: &[u8]) -> io::Result<()> {
    let (portal_name, offset) = match read_cstring(body, 0) {
        Some(kv) => kv,
        None => return ext_error(stream, ext, "08P01", "unterminated portal name"),
    };
    let (stmt_name, mut offset) = match read_cstring(body, offset) {
        Some(kv) => kv,
        None => return ext_error(stream, ext, "08P01", "unterminated statement name"),
    };
    let prepared = match ext.statements.get(&stmt_name) {
        Some(p) => p,
        None => {
            return ext_error(
                stream,
                ext,
                "26000",
                &format!("prepared statement \"{stmt_name}\" does not exist"),
            )
        }
    };
    let query = prepared.query.clone();
    let declared_oids = prepared.param_oids.clone();

    // Parameter format codes.
    let nfmt = match get_i16(body, offset) {
        Some(n) if n >= 0 => n as usize,
        _ => return ext_error(stream, ext, "08P01", "invalid format code count"),
    };
    offset += 2;
    let mut formats = Vec::with_capacity(nfmt);
    for i in 0..nfmt {
        match get_i16(body, offset + i * 2) {
            Some(f) => formats.push(f),
            None => return ext_error(stream, ext, "08P01", "truncated format codes"),
        }
    }
    offset += nfmt * 2;

    // Parameter values.
    let nparams = match get_i16(body, offset) {
        Some(n) if n >= 0 => n as usize,
        _ => return ext_error(stream, ext, "08P01", "invalid parameter count"),
    };
    offset += 2;
    if !declared_oids.is_empty() && nparams != declared_oids.len() {
        return ext_error(
            stream,
            ext,
            "08P01",
            "bind parameter count does not match prepared statement",
        );
    }
    let mut params = Vec::with_capacity(nparams);
    let mut oids = Vec::with_capacity(nparams);
    for i in 0..nparams {
        let len = match get_i32(body, offset) {
            Some(l) => l,
            None => return ext_error(stream, ext, "08P01", "truncated parameter length"),
        };
        offset += 4;
        let oid = declared_oids.get(i).copied().unwrap_or(25);
        oids.push(oid);
        if len == -1 {
            params.push(None);
            continue;
        }
        if len < 0 || offset + len as usize > body.len() {
            return ext_error(stream, ext, "08P01", "truncated parameter value");
        }
        let raw = &body[offset..offset + len as usize];
        offset += len as usize;
        let format = if formats.is_empty() {
            0
        } else if formats.len() == 1 {
            formats[0]
        } else {
            formats.get(i).copied().unwrap_or(0)
        };
        let text = if format == 1 {
            // Binary format: decode the common integer OIDs, else treat as text.
            match (oid, raw.len()) {
                (23, 4) => i32::from_be_bytes(raw.try_into().unwrap()).to_string(),
                (20, 8) => i64::from_be_bytes(raw.try_into().unwrap()).to_string(),
                (21, 2) => i16::from_be_bytes(raw.try_into().unwrap()).to_string(),
                _ => String::from_utf8_lossy(raw).into_owned(),
            }
        } else {
            String::from_utf8_lossy(raw).into_owned()
        };
        params.push(Some(text));
    }

    // Result format codes (validated; V1 canned columns are text, so binary
    // and text encodings coincide).
    let nresult = match get_i16(body, offset) {
        Some(n) if n >= 0 => n as usize,
        _ => return ext_error(stream, ext, "08P01", "invalid result format count"),
    };
    if nresult > 1 {
        return ext_error(
            stream,
            ext,
            "08P01",
            "result format count exceeds column count",
        );
    }

    if !portal_name.is_empty() && ext.portals.contains_key(&portal_name) {
        return ext_error(
            stream,
            ext,
            "42P03",
            &format!("portal \"{portal_name}\" already exists"),
        );
    }
    ext.portals.insert(
        portal_name,
        Portal {
            query,
            params,
            param_oids: oids,
            rows: None,
            tag: String::new(),
            pos: 0,
        },
    );
    write_msg(stream, b'2', &[]) // BindComplete
}

fn handle_describe(stream: &mut TcpStream, ext: &mut ExtendedState, body: &[u8]) -> io::Result<()> {
    if body.is_empty() {
        return ext_error(stream, ext, "08P01", "empty Describe");
    }
    let kind = body[0];
    let (name, _) = match read_cstring(body, 1) {
        Some(kv) => kv,
        None => return ext_error(stream, ext, "08P01", "unterminated Describe name"),
    };
    match kind {
        b'S' => {
            let prepared = match ext.statements.get(&name) {
                Some(p) => p,
                None => {
                    return ext_error(
                        stream,
                        ext,
                        "26000",
                        &format!("prepared statement \"{name}\" does not exist"),
                    )
                }
            };
            // ParameterDescription.
            let mut t_body = Vec::new();
            put_i16(&mut t_body, prepared.param_oids.len() as i16);
            for oid in &prepared.param_oids {
                put_i32(&mut t_body, *oid as i32);
            }
            write_msg(stream, b't', &t_body)?;
            if is_select_like(&prepared.query) && !prepared.query.trim().is_empty() {
                send_row_description(stream, &["result"])?;
            } else {
                send_no_data(stream)?;
            }
            Ok(())
        }
        b'P' => {
            let portal = match ext.portals.get(&name) {
                Some(p) => p,
                None => {
                    return ext_error(
                        stream,
                        ext,
                        "34000",
                        &format!("portal \"{name}\" does not exist"),
                    )
                }
            };
            if is_select_like(&portal.query) && !portal.query.trim().is_empty() {
                send_row_description(stream, &["result"])?;
            } else {
                send_no_data(stream)?;
            }
            Ok(())
        }
        _ => ext_error(stream, ext, "08P01", "invalid Describe target"),
    }
}

fn handle_execute(
    stream: &mut TcpStream,
    manager: &Arc<Mutex<PluginManager>>,
    route: &str,
    ext: &mut ExtendedState,
    body: &[u8],
) -> io::Result<()> {
    let (name, offset) = match read_cstring(body, 0) {
        Some(kv) => kv,
        None => return ext_error(stream, ext, "08P01", "unterminated portal name"),
    };
    let max_rows = match get_i32(body, offset) {
        Some(n) if n >= 0 => n as usize,
        _ => return ext_error(stream, ext, "08P01", "invalid row limit"),
    };
    // Borrow the portal's inputs, then release the borrow before mutating.
    let (query, params, oids) = match ext.portals.get(&name) {
        Some(p) => (p.query.clone(), p.params.clone(), p.param_oids.clone()),
        None => {
            return ext_error(
                stream,
                ext,
                "34000",
                &format!("portal \"{name}\" does not exist"),
            )
        }
    };

    if query.trim().is_empty() {
        send_empty_query(stream)?;
        return Ok(());
    }

    // Materialize rows on first Execute.
    if ext
        .portals
        .get(&name)
        .map(|p| p.rows.is_none())
        .unwrap_or(false)
    {
        let sql = substitute_params(&query, &params, &oids);
        let upper = sql.trim().to_ascii_uppercase();
        if upper.starts_with("COPY") {
            // COPY inside the extended protocol: V1 routes the framing
            // through the simple-query handlers is not possible mid-portal;
            // report unsupported instead of silently misbehaving.
            return ext_error(
                stream,
                ext,
                "0A000",
                "COPY is only supported via the simple query protocol in V1",
            );
        }
        match execute_sql(manager, route, &sql) {
            Ok((tag, _columns, rows)) => {
                if let Some(portal) = ext.portals.get_mut(&name) {
                    portal.rows = Some(rows);
                    portal.tag = tag;
                }
            }
            Err(e) => {
                return ext_error(stream, ext, "XX000", &e.to_string());
            }
        }
    }

    let portal = match ext.portals.get_mut(&name) {
        Some(p) => p,
        None => return ext_error(stream, ext, "34000", "portal disappeared"),
    };
    let rows = portal.rows.as_ref().unwrap();
    let remaining = rows.len() - portal.pos;
    let take = if max_rows == 0 {
        remaining
    } else {
        remaining.min(max_rows)
    };
    for row in &rows[portal.pos..portal.pos + take] {
        send_data_row(stream, row)?;
    }
    portal.pos += take;
    if portal.pos < rows.len() {
        write_msg(stream, b's', &[])?; // PortalSuspended
    } else {
        let tag = if portal.tag.starts_with("SELECT") {
            format!("SELECT {take}")
        } else {
            portal.tag.clone()
        };
        send_command_complete(stream, &tag)?;
    }
    Ok(())
}

fn handle_close(stream: &mut TcpStream, ext: &mut ExtendedState, body: &[u8]) -> io::Result<()> {
    if body.is_empty() {
        return ext_error(stream, ext, "08P01", "empty Close");
    }
    let kind = body[0];
    let (name, _) = match read_cstring(body, 1) {
        Some(kv) => kv,
        None => return ext_error(stream, ext, "08P01", "unterminated Close name"),
    };
    match kind {
        b'S' => {
            let removed = ext.statements.remove(&name);
            if !name.is_empty() && removed.is_none() {
                return ext_error(
                    stream,
                    ext,
                    "26000",
                    &format!("prepared statement \"{name}\" does not exist"),
                );
            }
        }
        b'P' => {
            let removed = ext.portals.remove(&name);
            if !name.is_empty() && removed.is_none() {
                return ext_error(
                    stream,
                    ext,
                    "34000",
                    &format!("portal \"{name}\" does not exist"),
                );
            }
        }
        _ => return ext_error(stream, ext, "08P01", "invalid Close target"),
    }
    write_msg(stream, b'3', &[]) // CloseComplete
}

// ---------------------------------------------------------------------------
// Server entry points
// ---------------------------------------------------------------------------

/// Start the PG gateway on the given listener with default (trust) config.
/// Blocks the calling thread; each connection is handled on its own thread.
pub fn run(
    listener: TcpListener,
    manager: Arc<Mutex<PluginManager>>,
    route: String,
) -> io::Result<()> {
    run_with_config(listener, manager, route, GatewayConfig::default())
}

/// Start the PG gateway with explicit authentication configuration.
/// Fails closed if MD5/SCRAM is requested without a password.
pub fn run_with_config(
    listener: TcpListener,
    manager: Arc<Mutex<PluginManager>>,
    route: String,
    config: GatewayConfig,
) -> io::Result<()> {
    if config.auth != AuthMethod::Trust && config.password.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "MD5/SCRAM authentication requires a password (PG_GATEWAY_PASSWORD)",
        ));
    }
    for stream in listener.incoming() {
        let stream = match stream {
            Ok(s) => s,
            Err(_) => continue,
        };
        let manager = Arc::clone(&manager);
        let route = route.clone();
        let config = config.clone();
        std::thread::spawn(move || {
            if let Err(e) = handle_connection(stream, manager, route, config) {
                eprintln!("pg-gateway: connection error: {e}");
            }
        });
    }
    Ok(())
}
