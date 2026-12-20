//! Error types for the polydb-client driver.

use std::fmt;

use fallible_iterator::FallibleIterator;
use thiserror::Error;

use crate::types::Oid;

/// Top-level error returned by the driver.
#[derive(Error, Debug)]
pub enum Error {
    /// An I/O error occurred while reading from or writing to the socket.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// A TLS error occurred during the connection or handshake.
    #[error("tls error: {0}")]
    Tls(#[from] rustls::Error),

    /// The PostgreSQL backend returned an error response.
    #[error("database error (severity={}, code={}): {}", .0.severity, .0.code, .0.message)]
    DbError(#[from] DbError),

    /// The client configuration is invalid.
    #[error("config error: {0}")]
    Config(#[from] ConfigError),

    /// A type could not be encoded or decoded.
    #[error("type error: {0}")]
    Type(String),

    /// A protocol-level problem (unexpected message, truncated stream).
    #[error("protocol error: {0}")]
    Protocol(String),

    /// The requested column index is out of bounds for the row.
    #[error("column index out of bounds: {0}")]
    Column(usize),

    /// The requested column name was not found in the row.
    #[error("column not found: {0}")]
    ColumnNotFound(String),

    /// The column type reported by the server is not supported.
    #[error("unsupported column type: {0}")]
    UnsupportedType(Oid),

    /// A connection attempt timed out.
    #[error("connection timed out")]
    Timeout,

    /// Connection pool error.
    #[error("pool error: {0}")]
    Pool(String),
}

/// A PostgreSQL server error response (ErrorResponse / NoticeResponse body).
#[derive(Debug, Clone)]
pub struct DbError {
    /// Severity, e.g. `ERROR` or `FATAL`.
    pub severity: String,
    /// SQLSTATE code, e.g. `42P01`.
    pub code: String,
    /// Primary human-readable message.
    pub message: String,
    /// Optional detail.
    pub detail: Option<String>,
    /// Optional hint.
    pub hint: Option<String>,
}

impl DbError {
    pub(crate) fn from_fields(fields: &[(u8, Vec<u8>)]) -> Self {
        let mut severity = String::new();
        let mut code = String::new();
        let mut message = String::new();
        let mut detail = None;
        let mut hint = None;
        for (kind, value) in fields {
            let text = String::from_utf8_lossy(value).into_owned();
            match *kind {
                b'S' => severity = text,
                b'C' => code = text,
                b'M' => message = text,
                b'D' => detail = Some(text),
                b'H' => hint = Some(text),
                _ => {}
            }
        }
        Self {
            severity,
            code,
            message,
            detail,
            hint,
        }
    }
}

impl From<postgres_protocol::message::backend::ErrorResponseBody> for DbError {
    fn from(body: postgres_protocol::message::backend::ErrorResponseBody) -> Self {
        let mut fields = Vec::new();
        let mut it = body.fields();
        // Field parsing only fails on malformed input; fall back to whatever
        // was collected so the error is still reported.
        while let Ok(Some(field)) = it.next() {
            fields.push((field.type_(), field.value_bytes().to_vec()));
        }
        Self::from_fields(&fields)
    }
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({}): {}", self.severity, self.code, self.message)
    }
}

impl std::error::Error for DbError {}

/// Configuration errors (bad connection string, invalid TLS mode, etc.).
#[derive(Error, Debug)]
pub enum ConfigError {
    /// The connection string could not be parsed.
    #[error("invalid connection string: {0}")]
    InvalidConnectionString(String),
    /// A required setting is missing.
    #[error("missing required setting: {0}")]
    MissingSetting(String),
    /// The port could not be parsed.
    #[error("invalid port: {0}")]
    InvalidPort(String),
    /// The TLS mode is not valid for the requested operation.
    #[error("invalid TLS mode: {0}")]
    InvalidTlsMode(String),
    /// The TLS mode is unsupported in this build.
    #[error("unsupported TLS mode for this build")]
    TlsNotSupported,
}

/// Result type used throughout the driver.
pub type Result<T> = std::result::Result<T, Error>;
