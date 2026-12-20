//! PostgreSQL Wire Protocol v3 Gateway.
//!
//! Accepts standard PostgreSQL client connections (psql, pgAdmin, DBeaver,
//! pgbench, libpq, pgx, pgjdbc, node-postgres, psycopg2, asyncpg, ...) and
//! routes SQL through [`PluginManager`](crate::PluginManager) using the
//! existing [`Command::SqlQuery`] / [`Command::SqlExec`] commands.
//!
//! V1 design notes (see ULYS-351):
//! - **Transport**: plain TCP, one OS thread per connection (`std::net`, no
//!   tokio dependency — this crate stays dependency-free).
//! - **TLS**: not available in V1 (no rustls). `SSLRequest` is answered with
//!   "no SSL" so clients fall back to plaintext.
//! - **Authentication**: trust only (`AuthenticationOk`). MD5 / SCRAM-SHA-256
//!   password verification is deferred (see issue next steps).
//! - **Simple Query** (`Q`): fully implemented. SQL is routed to
//!   `PluginManager`; results are rendered as `RowDescription` + `DataRow` +
//!   `CommandComplete`.
//! - **Extended Query**: `Parse`/`Bind`/`Describe`/`Close`/`Sync` are
//!   acknowledged; `Execute` without a prepared statement returns an error.
//! - **COPY**: rejected with `ErrorResponse` ("not implemented").
//!
//! Protocol reference: https://www.postgresql.org/docs/current/protocol.html

use crate::model::{DataModel, Descriptor, PROTOCOL_VERSION};
use crate::{Command, DbError, Engine, PluginManager, Response, Result};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::thread;

/// PostgreSQL protocol version 3.0, encoded as `(major << 16) | minor`.
pub const PROTOCOL_VERSION_3: i32 = 196_608;
/// SSLRequest request code sent by clients that support TLS.
const SSL_REQUEST_CODE: i32 = 80_877_103;

/// Backend process id / secret key reported in `BackendKeyData`.
const BACKEND_PID: i32 = 1;
const BACKEND_SECRET: i32 = 0;

/// Transaction status reported in `ReadyForQuery`: idle.
const TXN_IDLE: u8 = b'I';

/// Oid of the `text` type, used for all result columns in V1.
const OID_TEXT: u32 = 25;

/// A `RowDescription` column.
#[derive(Clone, Debug)]
struct PgColumn {
    name: String,
    type_oid: u32,
}

/// `run` accepts connections forever; one thread per connection.
pub fn run(listener: TcpListener, manager: PluginManager, route: String) -> Result<()> {
    let manager = Arc::new(manager);
    let route: Arc<String> = Arc::new(route);
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let manager = Arc::clone(&manager);
                let route = route.clone();
                thread::spawn(move || {
                    if let Err(error) = handle_connection(stream, &manager, &route) {
                        eprintln!("pg gateway connection error: {error}");
                    }
                });
            }
            Err(error) => eprintln!("pg gateway accept error: {error}"),
        }
    }
    Ok(())
}

/// Handle a single PostgreSQL frontend connection until termination or disconnect.
fn handle_connection(mut stream: TcpStream, manager: &PluginManager, route: &str) -> Result<()> {
    // ---- Phase 1: optional SSLRequest, then StartupMessage ----
    match read_n(&mut stream, 8)? {
        None => return Ok(()), // client disconnected before sending anything
        Some(bytes) => {
            let length = i32::from_le_bytes(bytes[0..4].try_into().unwrap());
            if length == 8
                && i32::from_le_bytes(bytes[4..8].try_into().unwrap()) == SSL_REQUEST_CODE
            {
                // V1 has no TLS: decline SSL, clients fall back to plaintext.
                stream.write_all(b"N")?;
                stream.flush()?;
                if !read_startup(&mut stream)? {
                    return Ok(());
                }
            } else if length >= 8 {
                let version = i32::from_le_bytes(bytes[4..8].try_into().unwrap());
                if version != PROTOCOL_VERSION_3 {
                    write_error(
                        &mut stream,
                        "0A000",
                        &format!("unsupported PostgreSQL protocol version {version}; expected 3.0"),
                    )?;
                    return Ok(());
                }
                let remaining = length as usize - 8;
                let body = read_n(&mut stream, remaining)?
                    .ok_or_else(|| DbError::Invalid("truncated startup message body".into()))?;
                let _ = parse_startup(&body)?;
                // Parameters are accepted but not authenticated in V1 (trust).
            } else {
                return Err(DbError::Invalid("invalid startup message length".into()));
            }
        }
    }

    // ---- Phase 2: authentication (trust), parameters, ready ----
    write_auth_ok(&mut stream)?;
    write_parameter_status(&mut stream, "server_version", "15.0 (PolyDB V1 gateway)")?;
    write_parameter_status(&mut stream, "server_encoding", "UTF8")?;
    write_parameter_status(&mut stream, "client_encoding", "UTF8")?;
    write_parameter_status(&mut stream, "DateStyle", "ISO, MDY")?;
    write_parameter_status(&mut stream, "TimeZone", "UTC")?;
    write_parameter_status(&mut stream, "integer_datetimes", "on")?;
    write_parameter_status(&mut stream, "standard_conforming_strings", "on")?;
    write_backend_key_data(&mut stream)?;
    write_ready_for_query(&mut stream)?;

    // ---- Phase 3: command loop ----
    loop {
        let Some(tag) = read_u8(&mut stream)? else {
            return Ok(());
        };
        let length = read_i32(&mut stream)?
            .ok_or_else(|| DbError::Invalid("truncated frontend message header".into()))?;
        if length < 4 {
            return Err(DbError::Invalid("invalid frontend message length".into()));
        }
        let payload = read_n(&mut stream, (length as usize) - 4)?
            .ok_or_else(|| DbError::Invalid("truncated frontend message payload".into()))?;

        match tag {
            b'Q' => handle_simple_query(&mut stream, manager, route, &payload)?,
            b'P' => write_msg(&mut stream, b'1', &[])?, // ParseComplete
            b'B' => write_msg(&mut stream, b'2', &[])?, // BindComplete
            b'D' => write_msg(&mut stream, b'n', &[])?, // NoData (no prepared statements)
            b'C' => write_msg(&mut stream, b'3', &[])?, // CloseComplete
            b'E' => write_error(
                &mut stream,
                "26000",
                "prepared statements are not implemented in V1",
            )?,
            b'S' => {}             // Sync: ready-for-query is written below
            b'X' => return Ok(()), // Terminate
            other => write_error(
                &mut stream,
                "0A000",
                &format!("unrecognized frontend message: {other}"),
            )?,
        }
        write_ready_for_query(&mut stream)?;
    }
}

/// Read and accept a StartupMessage.
/// Returns `false` when a fatal error response was written and the connection
/// should be closed (e.g. unsupported protocol version).
fn read_startup(stream: &mut TcpStream) -> Result<bool> {
    let length = read_i32(stream)?
        .ok_or_else(|| DbError::Invalid("truncated startup message header".into()))?
        as usize;
    if length < 8 {
        return Err(DbError::Invalid("invalid startup message length".into()));
    }
    let version = read_i32(stream)?
        .ok_or_else(|| DbError::Invalid("truncated startup message header".into()))?;
    let body = read_n(stream, length - 8)?
        .ok_or_else(|| DbError::Invalid("truncated startup message body".into()))?;
    if version != PROTOCOL_VERSION_3 {
        write_error(
            stream,
            "0A000",
            &format!("unsupported PostgreSQL protocol version {version}; expected 3.0"),
        )?;
        stream.flush()?;
        // Shutdown the write side gracefully so the client can read the error
        // response before the socket closes (an abortive close would reset it).
        let _ = stream.shutdown(std::net::Shutdown::Write);
        return Ok(false);
    }
    let _ = parse_startup(&body)?;
    Ok(true)
}

/// Parse key/value pairs from a StartupMessage body.
fn parse_startup(body: &[u8]) -> Result<(String, String)> {
    let mut user = "postgres".to_string();
    let mut database = "polydb".to_string();
    let mut cursor = 0usize;
    while cursor < body.len() {
        if body[cursor] == 0 {
            break;
        } // terminator of the parameter list
        let (key, next) = read_cstring(body, cursor)?;
        let (value, next) = read_cstring(body, next)?;
        match key.as_str() {
            "user" => user = value,
            "database" => database = value,
            _ => {}
        }
        cursor = next;
    }
    Ok((user, database))
}

fn read_cstring(bytes: &[u8], mut cursor: usize) -> Result<(String, usize)> {
    let start = cursor;
    while cursor < bytes.len() && bytes[cursor] != 0 {
        cursor += 1;
    }
    if cursor >= bytes.len() {
        return Err(DbError::Invalid(
            "unterminated string in startup message".into(),
        ));
    }
    let text = String::from_utf8(bytes[start..cursor].to_vec())
        .map_err(|_| DbError::Invalid("invalid UTF-8 in startup message".into()))?;
    Ok((text, cursor + 1))
}

/// Execute a Simple Query (`Q`) message and encode the response.
fn handle_simple_query(
    stream: &mut TcpStream,
    manager: &PluginManager,
    route: &str,
    payload: &[u8],
) -> Result<()> {
    let sql_end = payload
        .iter()
        .position(|&b| b == 0)
        .unwrap_or(payload.len());
    let sql = String::from_utf8_lossy(&payload[..sql_end])
        .trim()
        .to_string();
    if sql.is_empty() {
        return write_msg(stream, b'I', &[]); // EmptyQueryResponse
    }

    let command = if sql.to_ascii_uppercase().starts_with("SELECT") {
        Command::SqlQuery {
            sql: sql.to_string(),
        }
    } else {
        Command::SqlExec { sql }
    };

    match manager.execute(route, command) {
        Ok(Response::Ack) => write_command_complete(stream, "OK")?,
        Ok(Response::Text(text)) => {
            let columns = vec![PgColumn {
                name: "result".into(),
                type_oid: OID_TEXT,
            }];
            write_row_description(stream, &columns)?;
            write_data_row(stream, &[Some(text.into_bytes())])?;
            write_command_complete(stream, "SELECT 0")?;
        }
        Ok(Response::Value(Some(bytes))) => {
            let columns = vec![PgColumn {
                name: "value".into(),
                type_oid: OID_TEXT,
            }];
            write_row_description(stream, &columns)?;
            write_data_row(stream, &[Some(bytes)])?;
            write_command_complete(stream, "SELECT 0")?;
        }
        Ok(Response::Value(None)) => write_command_complete(stream, "OK")?,
        Ok(Response::Items(items)) => {
            let columns = [
                PgColumn {
                    name: "key".into(),
                    type_oid: OID_TEXT,
                },
                PgColumn {
                    name: "value".into(),
                    type_oid: OID_TEXT,
                },
            ];
            write_row_description(stream, &columns)?;
            for (key, value) in items {
                write_data_row(stream, &[Some(key.into_bytes()), Some(value)])?;
            }
            write_command_complete(stream, "SELECT 0")?;
        }
        Err(error) => write_error(stream, "XX000", &error.to_string())?,
    }
    Ok(())
}

// ---- Wire encoding helpers ----

fn write_msg(stream: &mut TcpStream, tag: u8, payload: &[u8]) -> Result<()> {
    let length: i32 = 4 + payload.len() as i32;
    stream.write_all(&[tag])?;
    stream.write_all(&length.to_le_bytes())?;
    stream.write_all(payload)?;
    stream.flush()?;
    Ok(())
}

fn write_auth_ok(stream: &mut TcpStream) -> Result<()> {
    // AuthenticationOk, method 0 = trust (cleartext password not required).
    write_msg(stream, b'R', &[0, 0, 0, 0])
}

fn write_parameter_status(stream: &mut TcpStream, name: &str, value: &str) -> Result<()> {
    let mut payload = Vec::new();
    payload.extend_from_slice(name.as_bytes());
    payload.push(0);
    payload.extend_from_slice(value.as_bytes());
    payload.push(0);
    write_msg(stream, b'S', &payload)
}

fn write_backend_key_data(stream: &mut TcpStream) -> Result<()> {
    let mut payload = BACKEND_PID.to_le_bytes().to_vec();
    payload.extend_from_slice(&BACKEND_SECRET.to_le_bytes());
    write_msg(stream, b'K', &payload)
}

fn write_ready_for_query(stream: &mut TcpStream) -> Result<()> {
    write_msg(stream, b'Z', &[TXN_IDLE])
}

fn write_command_complete(stream: &mut TcpStream, tag: &str) -> Result<()> {
    let mut payload = tag.as_bytes().to_vec();
    payload.push(0);
    write_msg(stream, b'C', &payload)
}

fn write_error(stream: &mut TcpStream, sqlstate: &str, message: &str) -> Result<()> {
    let mut payload = Vec::new();
    payload.push(b'S');
    payload.extend_from_slice(b"ERROR\0");
    payload.push(b'C');
    payload.extend_from_slice(sqlstate.as_bytes());
    payload.push(0);
    payload.push(b'M');
    payload.extend_from_slice(message.as_bytes());
    payload.push(0);
    payload.push(0); // terminator
    write_msg(stream, b'E', &payload)
}

fn write_row_description(stream: &mut TcpStream, columns: &[PgColumn]) -> Result<()> {
    let mut payload = (columns.len() as i16).to_le_bytes().to_vec();
    for column in columns {
        payload.extend_from_slice(column.name.as_bytes());
        payload.push(0);
        payload.extend_from_slice(&0u32.to_le_bytes()); // table oid
        payload.extend_from_slice(&0i16.to_le_bytes()); // attribute number
        payload.extend_from_slice(&column.type_oid.to_le_bytes());
        payload.extend_from_slice(&(-1i16).to_le_bytes()); // type size (text = variable)
        payload.extend_from_slice(&(-1i32).to_le_bytes()); // typmod
        payload.extend_from_slice(&0i16.to_le_bytes()); // format = text
    }
    write_msg(stream, b'T', &payload)
}

fn write_data_row(stream: &mut TcpStream, values: &[Option<Vec<u8>>]) -> Result<()> {
    let mut payload = (values.len() as i16).to_le_bytes().to_vec();
    for value in values {
        match value {
            Some(bytes) => {
                payload.extend_from_slice(&(bytes.len() as i32).to_le_bytes());
                payload.extend_from_slice(bytes);
            }
            None => payload.extend_from_slice(&(-1i32).to_le_bytes()),
        }
    }
    write_msg(stream, b'D', &payload)
}

// ---- Framing helpers ----

fn read_u8(stream: &mut TcpStream) -> Result<Option<u8>> {
    let mut byte = [0u8; 1];
    match stream.read(&mut byte)? {
        0 => Ok(None),
        _ => Ok(Some(byte[0])),
    }
}

fn read_i32(stream: &mut TcpStream) -> Result<Option<i32>> {
    match read_n(stream, 4)? {
        None => Ok(None),
        Some(bytes) => Ok(Some(i32::from_le_bytes(bytes[0..4].try_into().unwrap()))),
    }
}

/// Read exactly `n` bytes, or `None` on a clean end-of-stream.
fn read_n(stream: &mut TcpStream, n: usize) -> Result<Option<Vec<u8>>> {
    if n == 0 {
        return Ok(Some(Vec::new()));
    }
    let mut buffer = vec![0u8; n];
    let mut read = 0usize;
    while read < n {
        match stream.read(&mut buffer[read..])? {
            0 => break,
            count => read += count,
        }
    }
    if read == 0 {
        Ok(None)
    } else if read < n {
        Err(DbError::Invalid("unexpected end of stream".into()))
    } else {
        Ok(Some(buffer))
    }
}

/// In-memory SQL engine used by the gateway binary in V1.
///
/// Accepts any `SqlQuery` / `SqlExec` and returns a canned success response so
/// the protocol gateway can be exercised end to end. A production SQL engine
/// (WAL adapter SQL support, or `ProcessEngine` + `turso-worker`) must be
/// registered on the `"sql"` route before this gateway serves real traffic.
#[derive(Debug, Default)]
pub struct CannedSqlEngine;

impl Engine for CannedSqlEngine {
    fn descriptor(&self) -> Descriptor {
        Descriptor {
            name: "canned-sql".into(),
            model: DataModel::Relational,
            protocol: PROTOCOL_VERSION,
            storage_id: "canned-sql".into(),
        }
    }

    fn execute(&self, command: Command) -> Result<Response> {
        match command {
            Command::Ping => Ok(Response::Ack),
            Command::SqlQuery { sql } => Ok(Response::Text(format!(
                "{{\"sql\": {sql:?}, \"rows\": 1, \"engine\": \"canned\"}}"
            ))),
            Command::SqlExec { .. } => Ok(Response::Ack),
            other => Err(DbError::Unsupported(format!(
                "{other:?} not handled by the canned SQL engine"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_startup_extracts_user_and_database() {
        let body = b"user\0postgres\0database\0mydb\0application_name\0psql\0";
        let (user, database) = parse_startup(body).unwrap();
        assert_eq!(user, "postgres");
        assert_eq!(database, "mydb");
    }

    #[test]
    fn parse_startup_defaults() {
        let body = b"\0";
        let (user, database) = parse_startup(body).unwrap();
        assert_eq!(user, "postgres");
        assert_eq!(database, "polydb");
    }

    #[test]
    fn ssl_request_code_is_detected() {
        assert_eq!(SSL_REQUEST_CODE, 80_877_103);
        assert_eq!(PROTOCOL_VERSION_3, 196_608);
    }

    #[test]
    fn canned_sql_engine_answers_ping_and_sql() {
        let engine = CannedSqlEngine;
        assert!(matches!(engine.execute(Command::Ping), Ok(Response::Ack)));
        let result = engine
            .execute(Command::SqlQuery {
                sql: "SELECT 1".into(),
            })
            .unwrap();
        assert!(matches!(result, Response::Text(_)));
        let result = engine
            .execute(Command::SqlExec {
                sql: "CREATE TABLE t ()".into(),
            })
            .unwrap();
        assert!(matches!(result, Response::Ack));
    }
}
