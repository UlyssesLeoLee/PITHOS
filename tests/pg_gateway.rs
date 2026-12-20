//! End-to-end tests for the PostgreSQL wire protocol v3 gateway.
//!
//! A real PostgreSQL client (psql, pgbench, ...) is not available in this
//! environment, so these tests speak the wire protocol directly over TCP:
//! SSLRequest, StartupMessage, Simple Query, Terminate.

use polydb::{
    pg_gateway::{self, CannedSqlEngine},
    PluginManager,
};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::thread;

const PROTOCOL_VERSION_3: i32 = 196_608;

/// One server message: (tag, payload).
type ServerMessage = (u8, Vec<u8>);

fn read_u8(stream: &mut TcpStream) -> Option<u8> {
    let mut byte = [0u8; 1];
    match stream.read(&mut byte) {
        Ok(0) => None,
        Ok(_) => Some(byte[0]),
        Err(_) => None,
    }
}

fn read_i32(stream: &mut TcpStream) -> Option<i32> {
    let mut bytes = [0u8; 4];
    match stream.read_exact(&mut bytes) {
        Ok(()) => Some(i32::from_le_bytes(bytes)),
        Err(_) => None,
    }
}

/// Read one tagged server message; `None` on clean end-of-stream.
fn read_server_message(stream: &mut TcpStream) -> Option<ServerMessage> {
    let tag = read_u8(stream)?;
    let length = read_i32(stream)? as usize;
    let mut payload = vec![0u8; length.saturating_sub(4)];
    stream.read_exact(&mut payload).ok()?;
    Some((tag, payload))
}

fn write_i32(stream: &mut TcpStream, value: i32) {
    stream.write_all(&value.to_le_bytes()).unwrap();
}

/// Start a gateway on an OS-assigned port and return (port, thread handle).
fn spawn_gateway() -> (u16, thread::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let manager = PluginManager::new();
    let route = "sql".to_string();
    manager.register(&route, Arc::new(CannedSqlEngine)).unwrap();
    let handle = thread::spawn(move || {
        let _ = pg_gateway::run(listener, manager, route);
    });
    (port, handle)
}

fn connect_raw(port: u16) -> TcpStream {
    let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    stream
        .set_write_timeout(Some(std::time::Duration::from_secs(10)))
        .unwrap();
    stream
}

fn send_ssl_request(stream: &mut TcpStream) {
    write_i32(stream, 8);
    write_i32(stream, 80_877_103);
    stream.flush().unwrap();
}

fn send_startup(stream: &mut TcpStream, user: &str, database: &str, version: i32) {
    let body = [
        b"user\0",
        user.as_bytes(),
        b"\0",
        b"database\0",
        database.as_bytes(),
        b"\0",
    ];
    let body_len: i32 = body.iter().map(|b| b.len() as i32).sum::<i32>() + 1;
    let length = 4 + 4 + body_len;
    write_i32(stream, length);
    write_i32(stream, version);
    for part in &body {
        stream.write_all(part).unwrap();
    }
    stream.write_all(&[0]).unwrap();
    stream.flush().unwrap();
}

fn send_simple_query(stream: &mut TcpStream, sql: &str) {
    let mut payload = sql.as_bytes().to_vec();
    payload.push(0);
    let length: i32 = 4 + payload.len() as i32;
    stream.write_all(b"Q").unwrap();
    write_i32(stream, length);
    stream.write_all(&payload).unwrap();
    stream.flush().unwrap();
}

fn send_terminate(stream: &mut TcpStream) {
    stream.write_all(b"X").unwrap();
    write_i32(stream, 4);
    stream.flush().unwrap();
}

/// Perform SSLRequest + StartupMessage, consume handshake messages until
/// `ReadyForQuery` ('Z'), return all observed messages.
fn handshake(port: u16, version: i32) -> Vec<ServerMessage> {
    let mut stream = connect_raw(port);
    send_ssl_request(&mut stream);
    let mut ssl = [0u8; 1];
    stream.read_exact(&mut ssl).unwrap();
    assert_eq!(ssl, *b"N", "gateway must decline SSL in V1");
    send_startup(&mut stream, "postgres", "polydb", version);
    let mut messages = Vec::new();
    while let Some(message) = read_server_message(&mut stream) {
        if message.0 == b'Z' {
            messages.push(message);
            break;
        }
        messages.push(message);
    }
    messages
}

#[test]
fn pg_gateway_handshake_and_simple_query() {
    let (port, _handle) = spawn_gateway();
    let messages = handshake(port, PROTOCOL_VERSION_3);

    // AuthenticationOk (trust), parameter statuses, BackendKeyData, ReadyForQuery.
    assert!(
        messages
            .iter()
            .any(|(tag, payload)| *tag == b'R' && *payload == [0, 0, 0, 0]),
        "expected trust AuthenticationOk, got {messages:?}"
    );
    assert!(
        messages.iter().any(|(tag, _)| *tag == b'S'),
        "expected ParameterStatus messages"
    );
    assert!(
        messages
            .iter()
            .any(|(tag, payload)| *tag == b'K' && payload.len() == 8),
        "expected BackendKeyData"
    );
    assert!(
        messages
            .iter()
            .any(|(tag, payload)| *tag == b'Z' && *payload == *b"I"),
        "expected ReadyForQuery (idle)"
    );

    // Simple query.
    let mut stream = connect_raw(port);
    handshake_stream(&mut stream, PROTOCOL_VERSION_3);
    send_simple_query(&mut stream, "SELECT 1");
    let mut seen = Vec::new();
    while let Some(message) = read_server_message(&mut stream) {
        seen.push(message.0);
        if message.0 == b'Z' {
            break;
        }
    }
    assert!(
        seen.contains(&b'T'),
        "expected RowDescription, got {seen:?}"
    );
    assert!(seen.contains(&b'D'), "expected DataRow, got {seen:?}");
    assert!(
        seen.contains(&b'C'),
        "expected CommandComplete, got {seen:?}"
    );
    assert!(
        seen.contains(&b'Z'),
        "expected ReadyForQuery after query, got {seen:?}"
    );
}

/// Redo the handshake on an already-connected stream.
fn handshake_stream(stream: &mut TcpStream, version: i32) {
    send_ssl_request(stream);
    let mut ssl = [0u8; 1];
    stream.read_exact(&mut ssl).unwrap();
    assert_eq!(ssl, *b"N");
    send_startup(stream, "postgres", "polydb", version);
    while let Some(message) = read_server_message(stream) {
        if message.0 == b'Z' {
            break;
        }
    }
}

#[test]
fn pg_gateway_non_select_query_routes_to_sql_exec() {
    let (port, _handle) = spawn_gateway();
    let mut stream = connect_raw(port);
    handshake_stream(&mut stream, PROTOCOL_VERSION_3);
    send_simple_query(&mut stream, "CREATE TABLE demo (id integer)");
    let mut seen = Vec::new();
    while let Some(message) = read_server_message(&mut stream) {
        seen.push(message.0);
        if message.0 == b'Z' {
            break;
        }
    }
    assert!(
        seen.contains(&b'C'),
        "expected CommandComplete for SqlExec, got {seen:?}"
    );
    assert!(seen.contains(&b'Z'));
}

#[test]
fn pg_gateway_unsupported_protocol_version_is_rejected() {
    let (port, _handle) = spawn_gateway();
    let mut stream = connect_raw(port);
    send_ssl_request(&mut stream);
    let mut ssl = [0u8; 1];
    stream.read_exact(&mut ssl).unwrap();
    assert_eq!(ssl, *b"N");
    send_startup(&mut stream, "postgres", "polydb", 2); // pre-3.0 protocol
    let message = read_server_message(&mut stream);
    assert_eq!(
        message.map(|(tag, _)| tag),
        Some(b'E'),
        "expected ErrorResponse for old protocol"
    );
    // Server closes after the fatal error.
    assert!(read_server_message(&mut stream).is_none());
}

#[test]
fn pg_gateway_terminate_closes_cleanly() {
    let (port, _handle) = spawn_gateway();
    let mut stream = connect_raw(port);
    handshake_stream(&mut stream, PROTOCOL_VERSION_3);
    send_terminate(&mut stream);
    // After Terminate the server closes; no more messages.
    assert!(read_server_message(&mut stream).is_none());
}
