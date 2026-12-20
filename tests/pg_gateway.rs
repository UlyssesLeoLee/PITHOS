//! Integration tests for the PostgreSQL wire protocol v3 gateway (ULYS-351).
//!
//! All client-side framing here is written independently of the server and
//! uses BIG-ENDIAN integers, as the PostgreSQL protocol requires. The auth
//! tests implement the client side of MD5 / SCRAM-SHA-256 from the RFCs.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use polydb::model::{Command, DataModel, Descriptor, Engine, Response, PROTOCOL_VERSION};
use polydb::pg_crypto;
use polydb::pg_gateway::{AuthMethod, CannedSqlEngine, GatewayConfig};
use polydb::registry::PluginManager;

// ---------------------------------------------------------------------------
// Test harness
// ---------------------------------------------------------------------------

fn start_gateway() -> (u16, std::thread::JoinHandle<()>) {
    start_gateway_with(CannedSqlEngine, GatewayConfig::default())
}

fn start_gateway_with<E: Engine + 'static>(
    engine: E,
    config: GatewayConfig,
) -> (u16, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let manager = PluginManager::new();
    manager.register("test-sql", Arc::new(engine)).unwrap();
    let manager = Arc::new(Mutex::new(manager));
    let handle = std::thread::spawn(move || {
        let _ = polydb::pg_gateway::run_with_config(listener, manager, "test-sql".into(), config);
    });
    (port, handle)
}

fn connect(port: u16) -> TcpStream {
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    stream
}

/// StartupMessage, protocol 3.0, big-endian.
fn send_startup(stream: &mut TcpStream, user: &str, database: &str) {
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    body.extend_from_slice(b"user\0");
    body.extend_from_slice(user.as_bytes());
    body.push(0);
    body.extend_from_slice(b"database\0");
    body.extend_from_slice(database.as_bytes());
    body.push(0);
    body.push(0);
    let len = (body.len() + 4) as i32;
    let mut msg = Vec::new();
    msg.extend_from_slice(&len.to_be_bytes());
    msg.extend_from_slice(&body);
    stream.write_all(&msg).unwrap();
}

/// Read one framed backend message (big-endian length).
fn read_msg(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut tag = [0u8; 1];
    stream.read_exact(&mut tag).unwrap();
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let len = i32::from_be_bytes(len_buf) as usize;
    assert!(len >= 4, "invalid backend message length {len}");
    let mut body = vec![0u8; len - 4];
    stream.read_exact(&mut body).unwrap();
    (tag[0], body)
}

fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        let (tag, body) = read_msg(stream);
        let done = tag == b'Z';
        msgs.push((tag, body));
        if done {
            return msgs;
        }
    }
}

fn send_query(stream: &mut TcpStream, sql: &str) {
    let mut body = Vec::from(sql.as_bytes());
    body.push(0);
    let len = (body.len() + 4) as i32;
    let mut msg = vec![b'Q'];
    msg.extend_from_slice(&len.to_be_bytes());
    msg.extend_from_slice(&body);
    stream.write_all(&msg).unwrap();
}

/// Send a framed frontend message with the given tag and body.
fn send_msg(stream: &mut TcpStream, tag: u8, body: &[u8]) {
    let len = (body.len() + 4) as i32;
    let mut msg = vec![tag];
    msg.extend_from_slice(&len.to_be_bytes());
    msg.extend_from_slice(body);
    stream.write_all(&msg).unwrap();
}

fn cstring(s: &str) -> Vec<u8> {
    let mut v = Vec::from(s.as_bytes());
    v.push(0);
    v
}

fn be_i16(v: i16) -> Vec<u8> {
    v.to_be_bytes().to_vec()
}

fn be_i32(v: i32) -> Vec<u8> {
    v.to_be_bytes().to_vec()
}

/// Complete startup + auth (trust) and consume messages through ReadyForQuery.
fn handshake(stream: &mut TcpStream) {
    send_startup(stream, "testuser", "testdb");
    let msgs = read_until_ready(stream);
    assert_eq!(msgs[0].0, b'R');
    assert_eq!(&msgs[0].1[..4], &0i32.to_be_bytes()); // AuthenticationOk
    assert!(msgs.iter().any(|(t, _)| *t == b'S')); // ParameterStatus
    assert!(msgs.iter().any(|(t, _)| *t == b'K')); // BackendKeyData
    assert_eq!(msgs.last().unwrap().0, b'Z');
}

// ---------------------------------------------------------------------------
// Test engines
// ---------------------------------------------------------------------------

/// Echoes the SQL text back as the result — lets tests observe parameter
/// substitution (quoting, UTF-8, NULL handling).
struct EchoEngine;

impl Engine for EchoEngine {
    fn descriptor(&self) -> Descriptor {
        Descriptor {
            name: "echo".into(),
            model: DataModel::Relational,
            protocol: PROTOCOL_VERSION,
            storage_id: "echo-test".into(),
        }
    }
    fn execute(&self, command: Command) -> polydb::Result<Response> {
        match command {
            Command::SqlQuery { sql } => Ok(Response::Text(sql)),
            _ => Ok(Response::Ack),
        }
    }
}

/// Returns three rows for any query — exercises PortalSuspended.
struct ThreeRowEngine;

impl Engine for ThreeRowEngine {
    fn descriptor(&self) -> Descriptor {
        Descriptor {
            name: "three-rows".into(),
            model: DataModel::Relational,
            protocol: PROTOCOL_VERSION,
            storage_id: "three-rows-test".into(),
        }
    }
    fn execute(&self, command: Command) -> polydb::Result<Response> {
        match command {
            Command::SqlQuery { .. } => Ok(Response::Items(vec![
                ("r1".into(), b"v1".to_vec()),
                ("r2".into(), b"v2".to_vec()),
                ("r3".into(), b"v3".to_vec()),
            ])),
            _ => Ok(Response::Ack),
        }
    }
}

// ---------------------------------------------------------------------------
// Startup & simple query
// ---------------------------------------------------------------------------

#[test]
fn test_handshake_and_simple_query() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);

    send_query(&mut stream, "SELECT 1");
    let msgs = read_until_ready(&mut stream);
    let tags: Vec<u8> = msgs.iter().map(|(t, _)| *t).collect();
    assert!(
        tags.contains(&b'T'),
        "expected RowDescription, got {tags:?}"
    );
    assert!(tags.contains(&b'D'), "expected DataRow, got {tags:?}");
    let complete = msgs.iter().find(|(t, _)| *t == b'C').unwrap();
    assert_eq!(complete.1, b"SELECT 1\0");

    // RowDescription must parse as big-endian: 1 column named "result".
    let row_desc = &msgs.iter().find(|(t, _)| *t == b'T').unwrap().1;
    assert_eq!(i16::from_be_bytes(row_desc[0..2].try_into().unwrap()), 1);
    assert_eq!(&row_desc[2..9], b"result\0");

    send_msg(&mut stream, b'X', &[]);
}

#[test]
fn test_ssl_request_declined_then_plaintext_startup() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    // SSLRequest: length 8, code 80877103 (big-endian).
    let mut ssl = Vec::new();
    ssl.extend_from_slice(&8i32.to_be_bytes());
    ssl.extend_from_slice(&80877103i32.to_be_bytes());
    stream.write_all(&ssl).unwrap();
    let mut reply = [0u8; 1];
    stream.read_exact(&mut reply).unwrap();
    assert_eq!(reply[0], b'N'); // TLS declined; plaintext fallback
    handshake(&mut stream);
    send_query(&mut stream, "SELECT 1");
    let msgs = read_until_ready(&mut stream);
    assert!(msgs.iter().any(|(t, _)| *t == b'D'));
    send_msg(&mut stream, b'X', &[]);
}

#[test]
fn test_empty_query() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);
    send_query(&mut stream, "");
    let msgs = read_until_ready(&mut stream);
    assert_eq!(msgs[0].0, b'I'); // EmptyQueryResponse
    assert_eq!(msgs.last().unwrap().0, b'Z');
    send_msg(&mut stream, b'X', &[]);
}

#[test]
fn test_unsupported_protocol_version() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    let mut body = Vec::new();
    body.extend_from_slice(&0x00020000i32.to_be_bytes()); // protocol 2.0
    body.push(0);
    let len = (body.len() + 4) as i32;
    let mut msg = Vec::new();
    msg.extend_from_slice(&len.to_be_bytes());
    msg.extend_from_slice(&body);
    stream.write_all(&msg).unwrap();
    let (tag, body) = read_msg(&mut stream);
    assert_eq!(tag, b'E');
    assert!(body.windows(6).any(|w| w == b"FATAL\0"));
}

#[test]
fn test_malformed_length_closes_connection() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);
    // 'Q' with length 2 (< 4): invalid framing, server must close.
    let mut msg = vec![b'Q'];
    msg.extend_from_slice(&2i32.to_be_bytes());
    stream.write_all(&msg).unwrap();
    let mut buf = [0u8; 64];
    let closed = match stream.read(&mut buf) {
        Ok(0) => true,
        Ok(_) => false,
        Err(_) => true,
    };
    assert!(closed, "server must close on malformed length");
}

#[test]
fn test_terminate_closes_cleanly() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);
    send_msg(&mut stream, b'X', &[]);
    let mut buf = [0u8; 1];
    assert_eq!(stream.read(&mut buf).unwrap(), 0);
}

// ---------------------------------------------------------------------------
// Extended query protocol
// ---------------------------------------------------------------------------

/// Parse + Bind + Describe(S) + Execute + Sync for `SELECT $1` with an int4
/// parameter sent in binary format.
#[test]
fn test_extended_query_flow() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);

    // Parse: name "", query "SELECT $1", one int4 (OID 23) parameter.
    let mut parse = cstring("");
    parse.extend(cstring("SELECT $1"));
    parse.extend(be_i16(1));
    parse.extend(be_i32(23));
    send_msg(&mut stream, b'P', &parse);
    assert_eq!(read_msg(&mut stream).0, b'1'); // ParseComplete

    // Bind: portal "", statement "", one binary int4 value 42, text results.
    let mut bind = cstring("");
    bind.extend(cstring(""));
    bind.extend(be_i16(1)); // one format code
    bind.extend(be_i16(1)); // binary
    bind.extend(be_i16(1)); // one parameter
    bind.extend(be_i32(4));
    bind.extend(be_i32(42));
    bind.extend(be_i16(0)); // all results text
    send_msg(&mut stream, b'B', &bind);
    assert_eq!(read_msg(&mut stream).0, b'2'); // BindComplete

    // Describe statement: ParameterDescription + RowDescription.
    let mut describe = vec![b'S'];
    describe.extend(cstring(""));
    send_msg(&mut stream, b'D', &describe);
    let (t_tag, t_body) = read_msg(&mut stream);
    assert_eq!(t_tag, b't');
    assert_eq!(i16::from_be_bytes(t_body[0..2].try_into().unwrap()), 1);
    assert_eq!(i32::from_be_bytes(t_body[2..6].try_into().unwrap()), 23);
    let (d_tag, _) = read_msg(&mut stream);
    assert_eq!(d_tag, b'T');

    // Execute: unlimited rows.
    let mut execute = cstring("");
    execute.extend(be_i32(0));
    send_msg(&mut stream, b'E', &execute);
    let (row_tag, _) = read_msg(&mut stream);
    assert_eq!(row_tag, b'D');
    let (c_tag, c_body) = read_msg(&mut stream);
    assert_eq!(c_tag, b'C');
    assert_eq!(c_body, b"SELECT 1\0");

    // Sync → ReadyForQuery.
    send_msg(&mut stream, b'S', &[]);
    let (z_tag, z_body) = read_msg(&mut stream);
    assert_eq!(z_tag, b'Z');
    assert_eq!(z_body, b"I");

    // Close statement + Sync.
    let mut close = vec![b'S'];
    close.extend(cstring(""));
    send_msg(&mut stream, b'C', &close);
    assert_eq!(read_msg(&mut stream).0, b'3'); // CloseComplete
    send_msg(&mut stream, b'S', &[]);
    assert_eq!(read_msg(&mut stream).0, b'Z');

    send_msg(&mut stream, b'X', &[]);
}

/// Parameter substitution: UTF-8 preservation, quote escaping, numeric
/// inlining and NULL — observed through the echo engine.
#[test]
fn test_extended_param_substitution() {
    let (port, _handle) = start_gateway_with(EchoEngine, GatewayConfig::default());
    let mut stream = connect(port);
    handshake(&mut stream);

    let mut parse = cstring("");
    parse.extend(cstring("SELECT '你好', $1, $2, $3"));
    parse.extend(be_i16(3));
    parse.extend(be_i32(25)); // text
    parse.extend(be_i32(23)); // int4
    parse.extend(be_i32(25)); // text (NULL)
    send_msg(&mut stream, b'P', &parse);
    assert_eq!(read_msg(&mut stream).0, b'1');

    let mut bind = cstring("");
    bind.extend(cstring(""));
    bind.extend(be_i16(0)); // all text format
    bind.extend(be_i16(3));
    let p1 = "O'Brien";
    bind.extend(be_i32(p1.len() as i32));
    bind.extend(p1.as_bytes());
    bind.extend(be_i32(2));
    bind.extend(b"42");
    bind.extend(be_i32(-1)); // NULL
    bind.extend(be_i16(0));
    send_msg(&mut stream, b'B', &bind);
    assert_eq!(read_msg(&mut stream).0, b'2');

    let mut execute = cstring("");
    execute.extend(be_i32(0));
    send_msg(&mut stream, b'E', &execute);
    let (d_tag, d_body) = read_msg(&mut stream);
    assert_eq!(d_tag, b'D');
    // DataRow: Int16 ncols=1, Int32 len, bytes.
    let ncols = i16::from_be_bytes(d_body[0..2].try_into().unwrap());
    assert_eq!(ncols, 1);
    let len = i32::from_be_bytes(d_body[2..6].try_into().unwrap()) as usize;
    let text = String::from_utf8(d_body[6..6 + len].to_vec()).unwrap();
    assert_eq!(text, "SELECT '你好', 'O''Brien', 42, NULL");
    assert_eq!(read_msg(&mut stream).0, b'C');

    send_msg(&mut stream, b'S', &[]);
    assert_eq!(read_msg(&mut stream).0, b'Z');
    send_msg(&mut stream, b'X', &[]);
}

/// Row-limited Execute: PortalSuspended, then resume to completion.
#[test]
fn test_portal_suspended_and_resume() {
    let (port, _handle) = start_gateway_with(ThreeRowEngine, GatewayConfig::default());
    let mut stream = connect(port);
    handshake(&mut stream);

    let mut parse = cstring("");
    parse.extend(cstring("SELECT * FROM t"));
    parse.extend(be_i16(0));
    send_msg(&mut stream, b'P', &parse);
    assert_eq!(read_msg(&mut stream).0, b'1');
    let mut bind = cstring("");
    bind.extend(cstring(""));
    bind.extend(be_i16(0));
    bind.extend(be_i16(0));
    bind.extend(be_i16(0));
    send_msg(&mut stream, b'B', &bind);
    assert_eq!(read_msg(&mut stream).0, b'2');

    // Execute with max 2 rows → 2 DataRows + PortalSuspended.
    let mut execute = cstring("");
    execute.extend(be_i32(2));
    send_msg(&mut stream, b'E', &execute);
    assert_eq!(read_msg(&mut stream).0, b'D');
    assert_eq!(read_msg(&mut stream).0, b'D');
    assert_eq!(read_msg(&mut stream).0, b's');

    // Execute again → remaining row + CommandComplete.
    send_msg(&mut stream, b'E', &execute);
    assert_eq!(read_msg(&mut stream).0, b'D');
    let (c_tag, c_body) = read_msg(&mut stream);
    assert_eq!(c_tag, b'C');
    assert_eq!(c_body, b"SELECT 1\0");

    send_msg(&mut stream, b'S', &[]);
    assert_eq!(read_msg(&mut stream).0, b'Z');
    send_msg(&mut stream, b'X', &[]);
}

/// After an extended-protocol error, messages are skipped until Sync.
#[test]
fn test_extended_error_skips_until_sync() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);

    // Bind to a nonexistent statement → ErrorResponse 26000.
    let mut bind = cstring("");
    bind.extend(cstring("nope"));
    bind.extend(be_i16(0));
    bind.extend(be_i16(0));
    bind.extend(be_i16(0));
    send_msg(&mut stream, b'B', &bind);
    let (e_tag, e_body) = read_msg(&mut stream);
    assert_eq!(e_tag, b'E');
    assert!(e_body.windows(6).any(|w| w == b"26000\0"));

    // These must be silently skipped (no responses).
    let mut execute = cstring("");
    execute.extend(be_i32(0));
    send_msg(&mut stream, b'E', &execute);
    send_msg(&mut stream, b'H', &[]); // Flush

    // Sync ends the error state and is the next thing answered.
    send_msg(&mut stream, b'S', &[]);
    let (z_tag, _) = read_msg(&mut stream);
    assert_eq!(z_tag, b'Z');

    // Protocol works again afterwards.
    send_query(&mut stream, "SELECT 1");
    let msgs = read_until_ready(&mut stream);
    assert!(msgs.iter().any(|(t, _)| *t == b'D'));
    send_msg(&mut stream, b'X', &[]);
}

#[test]
fn test_describe_nonexistent_statement_errors() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);
    let mut describe = vec![b'S'];
    describe.extend(cstring("missing"));
    send_msg(&mut stream, b'D', &describe);
    let (e_tag, e_body) = read_msg(&mut stream);
    assert_eq!(e_tag, b'E');
    assert!(e_body.windows(6).any(|w| w == b"26000\0"));
    send_msg(&mut stream, b'S', &[]);
    assert_eq!(read_msg(&mut stream).0, b'Z');
    send_msg(&mut stream, b'X', &[]);
}

// ---------------------------------------------------------------------------
// COPY subprotocol
// ---------------------------------------------------------------------------

#[test]
fn test_copy_to_stdout() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);
    send_query(&mut stream, "COPY t TO STDOUT");
    let msgs = read_until_ready(&mut stream);
    let tags: Vec<u8> = msgs.iter().map(|(t, _)| *t).collect();
    assert_eq!(tags[0], b'H'); // CopyOutResponse
    assert!(tags.contains(&b'c')); // CopyDone
    let complete = msgs.iter().find(|(t, _)| *t == b'C').unwrap();
    assert!(complete.1.starts_with(b"COPY "));
}

#[test]
fn test_copy_from_stdin() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);
    send_query(&mut stream, "COPY t FROM STDIN");
    let (g_tag, g_body) = read_msg(&mut stream);
    assert_eq!(g_tag, b'G'); // CopyInResponse
    assert_eq!(g_body[0], 0); // text format

    send_msg(&mut stream, b'd', b"a\nb\nc\n");
    send_msg(&mut stream, b'c', &[]); // CopyDone
    let msgs = read_until_ready(&mut stream);
    let complete = msgs.iter().find(|(t, _)| *t == b'C').unwrap();
    assert_eq!(complete.1, b"COPY 3\0");
    send_msg(&mut stream, b'X', &[]);
}

#[test]
fn test_copy_fail() {
    let (port, _handle) = start_gateway();
    let mut stream = connect(port);
    handshake(&mut stream);
    send_query(&mut stream, "COPY t FROM STDIN");
    assert_eq!(read_msg(&mut stream).0, b'G');
    send_msg(&mut stream, b'f', &cstring("client aborted"));
    let msgs = read_until_ready(&mut stream);
    let err = msgs.iter().find(|(t, _)| *t == b'E').unwrap();
    assert!(err.1.windows(6).any(|w| w == b"57014\0"));
    assert!(err.1.windows(15).any(|w| w == b"client aborted\0"));
    send_msg(&mut stream, b'X', &[]);
}

// ---------------------------------------------------------------------------
// Authentication
// ---------------------------------------------------------------------------

#[test]
fn test_md5_auth_success_and_failure() {
    let config = GatewayConfig {
        auth: AuthMethod::Md5,
        password: "secret".into(),
    };
    let (port, _handle) = start_gateway_with(CannedSqlEngine, config);

    // Correct password.
    let mut stream = connect(port);
    send_startup(&mut stream, "alice", "testdb");
    let (r_tag, r_body) = read_msg(&mut stream);
    assert_eq!(r_tag, b'R');
    assert_eq!(i32::from_be_bytes(r_body[0..4].try_into().unwrap()), 5);
    let salt = &r_body[4..8];
    let inner = pg_crypto::hex_encode(&pg_crypto::md5(b"secretalice"));
    let mut outer_input = inner.into_bytes();
    outer_input.extend_from_slice(salt);
    let response = format!(
        "md5{}",
        pg_crypto::hex_encode(&pg_crypto::md5(&outer_input))
    );
    send_msg(&mut stream, b'p', &cstring(&response));
    let msgs = read_until_ready(&mut stream);
    assert_eq!(msgs[0].0, b'R');
    assert_eq!(&msgs[0].1[..4], &0i32.to_be_bytes());
    send_msg(&mut stream, b'X', &[]);

    // Wrong password → FATAL 28P01, connection closed.
    let mut stream = connect(port);
    send_startup(&mut stream, "alice", "testdb");
    let (_, r_body) = read_msg(&mut stream);
    let salt = &r_body[4..8];
    let inner = pg_crypto::hex_encode(&pg_crypto::md5(b"wrongalice"));
    let mut outer_input = inner.into_bytes();
    outer_input.extend_from_slice(salt);
    let response = format!(
        "md5{}",
        pg_crypto::hex_encode(&pg_crypto::md5(&outer_input))
    );
    send_msg(&mut stream, b'p', &cstring(&response));
    let (e_tag, e_body) = read_msg(&mut stream);
    assert_eq!(e_tag, b'E');
    assert!(e_body.windows(6).any(|w| w == b"28P01\0"));
}

/// Full SCRAM-SHA-256 client (RFC 5802 / RFC 7677), including verification of
/// the server signature (mutual authentication).
fn scram_client_handshake(stream: &mut TcpStream, user: &str, password: &str) -> bool {
    send_startup(stream, user, "testdb");
    let (r_tag, r_body) = read_msg(stream);
    assert_eq!(r_tag, b'R');
    assert_eq!(i32::from_be_bytes(r_body[0..4].try_into().unwrap()), 10);
    assert!(r_body[4..].starts_with(b"SCRAM-SHA-256\0"));

    let client_nonce = "clientNonce1234567890";
    let client_first_bare = format!("n={user},r={client_nonce}");
    let client_first = format!("n,,{client_first_bare}");
    let mut initial = cstring("SCRAM-SHA-256");
    initial.extend(be_i32(client_first.len() as i32));
    initial.extend(client_first.as_bytes());
    send_msg(stream, b'p', &initial);

    let (r_tag, r_body) = read_msg(stream);
    assert_eq!(r_tag, b'R');
    assert_eq!(i32::from_be_bytes(r_body[0..4].try_into().unwrap()), 11);
    let server_first = String::from_utf8(r_body[4..].to_vec()).unwrap();
    let mut combined_nonce = None;
    let mut salt_b64 = None;
    let mut iterations = None;
    for attr in server_first.split(',') {
        if let Some(v) = attr.strip_prefix("r=") {
            combined_nonce = Some(v.to_string());
        } else if let Some(v) = attr.strip_prefix("s=") {
            salt_b64 = Some(v.to_string());
        } else if let Some(v) = attr.strip_prefix("i=") {
            iterations = Some(v.parse::<u32>().unwrap());
        }
    }
    let combined_nonce = combined_nonce.unwrap();
    assert!(combined_nonce.starts_with(client_nonce));
    assert!(combined_nonce.len() > client_nonce.len());
    let salt = pg_crypto::base64_decode(&salt_b64.unwrap()).unwrap();
    let iterations = iterations.unwrap();
    assert!(iterations >= 4096);

    let salted_password = pg_crypto::hi(password.as_bytes(), &salt, iterations);
    let client_key = pg_crypto::hmac_sha256(&salted_password, b"Client Key");
    let stored_key = pg_crypto::sha256(&client_key);
    let client_final_without_proof = format!("c=biws,r={combined_nonce}");
    let auth_message = format!("{client_first_bare},{server_first},{client_final_without_proof}");
    let client_signature = pg_crypto::hmac_sha256(&stored_key, auth_message.as_bytes());
    let proof: Vec<u8> = client_key
        .iter()
        .zip(client_signature.iter())
        .map(|(a, b)| a ^ b)
        .collect();
    let client_final = format!(
        "{client_final_without_proof},p={}",
        pg_crypto::base64_encode(&proof)
    );
    send_msg(stream, b'p', client_final.as_bytes());

    let (r_tag, r_body) = read_msg(stream);
    if r_tag == b'E' {
        return false; // authentication failed
    }
    assert_eq!(r_tag, b'R');
    assert_eq!(i32::from_be_bytes(r_body[0..4].try_into().unwrap()), 12);
    let server_final = String::from_utf8(r_body[4..].to_vec()).unwrap();
    let server_sig_b64 = server_final.strip_prefix("v=").unwrap();
    let server_key = pg_crypto::hmac_sha256(&salted_password, b"Server Key");
    let expected_server_sig = pg_crypto::hmac_sha256(&server_key, auth_message.as_bytes());
    assert_eq!(
        pg_crypto::base64_decode(server_sig_b64).unwrap(),
        expected_server_sig,
        "server signature must verify (mutual auth)"
    );

    let (ok_tag, ok_body) = read_msg(stream);
    assert_eq!(ok_tag, b'R');
    assert_eq!(&ok_body[..4], &0i32.to_be_bytes());
    true
}

#[test]
fn test_scram_sha256_auth_success() {
    let config = GatewayConfig {
        auth: AuthMethod::ScramSha256,
        password: "pencil".into(),
    };
    let (port, _handle) = start_gateway_with(CannedSqlEngine, config);
    let mut stream = connect(port);
    assert!(scram_client_handshake(&mut stream, "user", "pencil"));
    let msgs = read_until_ready(&mut stream);
    assert_eq!(msgs.last().unwrap().0, b'Z');
    send_query(&mut stream, "SELECT 1");
    let msgs = read_until_ready(&mut stream);
    assert!(msgs.iter().any(|(t, _)| *t == b'D'));
    send_msg(&mut stream, b'X', &[]);
}

#[test]
fn test_scram_sha256_auth_wrong_password() {
    let config = GatewayConfig {
        auth: AuthMethod::ScramSha256,
        password: "pencil".into(),
    };
    let (port, _handle) = start_gateway_with(CannedSqlEngine, config);
    let mut stream = connect(port);
    assert!(!scram_client_handshake(
        &mut stream,
        "user",
        "wrong-password"
    ));
}

#[test]
fn test_md5_without_password_fails_closed() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let manager = Arc::new(Mutex::new(PluginManager::new()));
    let config = GatewayConfig {
        auth: AuthMethod::Md5,
        password: String::new(),
    };
    let result = polydb::pg_gateway::run_with_config(listener, manager, "x".into(), config);
    assert!(result.is_err(), "MD5 without a password must fail closed");
}

// ---------------------------------------------------------------------------
// Concurrency (pgbench-like load at the wire level)
// ---------------------------------------------------------------------------

#[test]
fn test_concurrent_extended_query_load() {
    let (port, _handle) = start_gateway();
    let mut handles = Vec::new();
    for _ in 0..10 {
        handles.push(std::thread::spawn(move || {
            let mut stream = connect(port);
            handshake(&mut stream);
            for _ in 0..25 {
                // pgbench-style: Parse/Bind/Execute/Sync each iteration.
                let mut parse = cstring("");
                parse.extend(cstring("SELECT $1"));
                parse.extend(be_i16(1));
                parse.extend(be_i32(23));
                send_msg(&mut stream, b'P', &parse);
                assert_eq!(read_msg(&mut stream).0, b'1');
                let mut bind = cstring("");
                bind.extend(cstring(""));
                bind.extend(be_i16(0));
                bind.extend(be_i16(1));
                bind.extend(be_i32(4));
                bind.extend(be_i32(7));
                bind.extend(be_i16(0));
                send_msg(&mut stream, b'B', &bind);
                assert_eq!(read_msg(&mut stream).0, b'2');
                let mut execute = cstring("");
                execute.extend(be_i32(0));
                send_msg(&mut stream, b'E', &execute);
                assert_eq!(read_msg(&mut stream).0, b'D');
                assert_eq!(read_msg(&mut stream).0, b'C');
                send_msg(&mut stream, b'S', &[]);
                assert_eq!(read_msg(&mut stream).0, b'Z');
            }
            send_msg(&mut stream, b'X', &[]);
        }));
    }
    for handle in handles {
        handle.join().unwrap();
    }
}
