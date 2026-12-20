//! High-level async client.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use fallible_iterator::FallibleIterator;

use crate::config::Config;
use crate::connection::Connection;
use crate::copy::{CopyIn, CopyOut};
use crate::error::{DbError, Error, Result};
use crate::pg_protocol::{self, Message};
use crate::pool::{ClientManager, Pool};
use crate::row::{Column, Row};
use crate::statement::Statement;
use crate::transaction::Transaction;
use crate::types::{IsNull, Oid, ToSql};

/// An async PostgreSQL client.
///
/// # Example
///
/// ```no_run
/// use polydb_client::{Client, Config, NoTls};
///
/// # async fn example() -> polydb_client::Result<()> {
/// let config = Config::new()
///     .host("localhost")
///     .user("postgres")
///     .password("secret")
///     .dbname("mydb")
///     .with_tls(NoTls);
/// let mut client = Client::connect(config).await?;
/// let rows = client.query("SELECT 1", &[]).await?;
/// # Ok(())
/// # }
/// ```
pub struct Client {
    pub(crate) connection: Option<Connection>,
    pub(crate) statements: HashMap<String, Statement>,
    pub(crate) next_statement_id: u64,
    /// Set when a [`Transaction`] is dropped without commit/rollback; the
    /// next operation issues a ROLLBACK before doing anything else so a
    /// pooled connection is never handed out inside an aborted transaction.
    pub(crate) rollback_pending: bool,
}

impl Client {
    /// Connect to the server described by `config`.
    pub async fn connect(config: Config) -> Result<Self> {
        let connection = Connection::connect(&config).await?;
        Ok(Self {
            connection: Some(connection),
            statements: HashMap::new(),
            next_statement_id: 0,
            rollback_pending: false,
        })
    }

    /// Build a deadpool connection pool for `config`.
    pub async fn connect_pool(config: Config, max_size: usize) -> Result<Pool> {
        let manager = ClientManager::new(config);
        Pool::builder(manager)
            .max_size(max_size)
            .build()
            .map_err(|e| Error::Pool(e.to_string()))
    }

    pub(crate) fn connection_mut(&mut self) -> Result<&mut Connection> {
        self.connection
            .as_mut()
            .ok_or_else(|| Error::Protocol("not connected".into()))
    }

    /// Roll back a transaction left open by a dropped [`Transaction`].
    pub(crate) async fn rollback_if_pending(&mut self) -> Result<()> {
        if self.rollback_pending {
            let conn = self.connection_mut()?;
            conn.simple_query("ROLLBACK").await?;
            self.rollback_pending = false;
        }
        Ok(())
    }

    /// Execute a statement, returning the number of rows affected.
    ///
    /// With no parameters the simple query protocol is used; otherwise the
    /// statement is prepared (and cached) and executed via the extended
    /// protocol.
    pub async fn execute(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<u64> {
        self.rollback_if_pending().await?;
        if params.is_empty() {
            let conn = self.connection_mut()?;
            return conn.execute_simple(sql).await;
        }
        let Self {
            connection,
            statements,
            next_statement_id,
            ..
        } = self;
        let conn = connection
            .as_mut()
            .ok_or_else(|| Error::Protocol("not connected".into()))?;
        extended(conn, statements, next_statement_id, sql, params, false)
            .await
            .map(|outcome| outcome.rows_affected)
    }

    /// Execute a query, returning all result rows.
    pub async fn query(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<Vec<Row>> {
        self.rollback_if_pending().await?;
        if params.is_empty() {
            let conn = self.connection_mut()?;
            return simple_query_rows(conn, sql).await;
        }
        let Self {
            connection,
            statements,
            next_statement_id,
            ..
        } = self;
        let conn = connection
            .as_mut()
            .ok_or_else(|| Error::Protocol("not connected".into()))?;
        extended(conn, statements, next_statement_id, sql, params, true)
            .await
            .map(|outcome| outcome.rows)
    }

    /// Execute a query expected to return exactly one row.
    pub async fn query_one(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<Row> {
        let mut rows = self.query(sql, params).await?;
        if rows.len() != 1 {
            return Err(Error::Protocol(format!(
                "expected 1 row, got {}",
                rows.len()
            )));
        }
        Ok(rows.pop().unwrap())
    }

    /// Start a COPY IN operation.
    pub async fn copy_in(&mut self, sql: &str) -> Result<CopyIn<'_>> {
        self.rollback_if_pending().await?;
        let conn = self.connection_mut()?;
        CopyIn::new(conn, sql).await
    }

    /// Start a COPY OUT operation.
    pub async fn copy_out(&mut self, sql: &str) -> Result<CopyOut<'_>> {
        self.rollback_if_pending().await?;
        let conn = self.connection_mut()?;
        CopyOut::new(conn, sql).await
    }

    /// Begin a transaction.
    pub async fn transaction(&mut self) -> Result<Transaction<'_>> {
        self.rollback_if_pending().await?;
        Transaction::new(self).await
    }

    /// Run several statements as one pipelined batch (extended protocol,
    /// single Sync). Returns one outcome per statement that the server
    /// processed; execution stops at the first error, so the result may be
    /// shorter than `queries`. Result rows are discarded — use this for
    /// write batches.
    pub async fn run_pipeline(&mut self, queries: &[impl AsRef<str>]) -> Result<Vec<Result<u64>>> {
        self.rollback_if_pending().await?;
        let conn = self.connection_mut()?;
        for q in queries {
            let q = q.as_ref();
            conn.send(|buf| pg_protocol::parse("", q, std::iter::empty(), buf))
                .await?;
            conn.send(|buf| {
                pg_protocol::bind(
                    "",
                    "",
                    std::iter::empty(),
                    std::iter::empty::<Option<&[u8]>>(),
                    |_: Option<&[u8]>, _: &mut BytesMut| Ok(IsNull::No),
                    [0i16],
                    buf,
                )
            })
            .await?;
            conn.send(|buf| pg_protocol::execute("", 0, buf)).await?;
        }
        conn.send(pg_protocol::sync).await?;

        let mut outcomes: Vec<Result<u64>> = Vec::with_capacity(queries.len());
        loop {
            match conn.receive().await? {
                Some(Message::CommandComplete(body)) => {
                    let tag = body.tag().map_err(Error::Io)?;
                    let n = tag
                        .split_whitespace()
                        .last()
                        .and_then(|t| t.parse::<u64>().ok())
                        .unwrap_or(0);
                    outcomes.push(Ok(n));
                }
                Some(Message::EmptyQueryResponse) => outcomes.push(Ok(0)),
                Some(Message::ErrorResponse(body)) => {
                    outcomes.push(Err(Error::DbError(DbError::from(body))));
                    // The server skips the remaining messages until Sync;
                    // keep reading until ReadyForQuery.
                }
                Some(Message::ReadyForQuery(_)) => break,
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during pipeline".into(),
                    ))
                }
            }
        }
        Ok(outcomes)
    }

    /// Whether the underlying connection is still present.
    pub fn is_connected(&self) -> bool {
        self.connection.is_some()
    }

    /// Whether the connection is wrapped in TLS.
    pub fn is_tls(&self) -> bool {
        self.connection
            .as_ref()
            .map(|c| c.is_tls())
            .unwrap_or(false)
    }

    /// The backend process ID and secret key, if reported by the server.
    pub fn backend_key(&self) -> Option<(i32, i32)> {
        self.connection.as_ref().and_then(|c| c.backend_key())
    }

    /// A server parameter status value (e.g. `server_version`).
    pub fn parameter(&self, name: &str) -> Option<&str> {
        self.connection.as_ref().and_then(|c| c.parameter(name))
    }
}

struct ExtendedOutcome {
    rows: Vec<Row>,
    rows_affected: u64,
}

/// Prepare (or reuse) a statement and execute it via the extended protocol.
/// Takes the client's parts separately so the connection borrow and the
/// statement-cache borrow do not overlap.
async fn extended(
    conn: &mut Connection,
    statements: &mut HashMap<String, Statement>,
    next_statement_id: &mut u64,
    sql: &str,
    params: &[&dyn ToSql],
    collect_rows: bool,
) -> Result<ExtendedOutcome> {
    let param_oids: Vec<Oid> = params.iter().map(|p| p.type_oid()).collect();
    let cache_key = format!("{sql}|{param_oids:?}");

    let stmt_name = if let Some(stmt) = statements.get(&cache_key) {
        stmt.name().to_string()
    } else {
        let name = format!("polydb_stmt_{}", *next_statement_id);
        *next_statement_id += 1;

        conn.send(|buf| pg_protocol::parse(&name, sql, param_oids.iter().copied(), buf))
            .await?;
        conn.send(|buf| pg_protocol::describe(b'S', &name, buf))
            .await?;
        conn.send(pg_protocol::sync).await?;

        let mut param_types = Vec::new();
        let mut columns = Vec::new();
        let mut error = None;
        loop {
            match conn.receive().await? {
                Some(Message::ParseComplete) => {}
                Some(Message::ParameterDescription(body)) => {
                    let mut types = body.parameters();
                    while let Some(oid) = types.next().map_err(Error::Io)? {
                        param_types.push(oid);
                    }
                }
                Some(Message::RowDescription(body)) => {
                    let mut fields = body.fields();
                    while let Some(field) = fields.next().map_err(Error::Io)? {
                        columns.push(Column {
                            name: field.name().to_string(),
                            type_oid: field.type_oid(),
                        });
                    }
                }
                Some(Message::NoData) => {}
                Some(Message::ErrorResponse(body)) => {
                    error = Some(Error::DbError(DbError::from(body)));
                }
                Some(Message::ReadyForQuery(_)) => break,
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during prepare".into(),
                    ))
                }
            }
        }
        if let Some(err) = error {
            return Err(err);
        }

        let stmt = Statement::new(name.clone(), sql.to_string(), param_types, columns);
        statements.insert(cache_key.clone(), stmt);
        name
    };

    let mut encoded: Vec<Option<Vec<u8>>> = Vec::with_capacity(params.len());
    for param in params {
        let mut buf = BytesMut::new();
        let is_null = param.to_sql(&mut buf)?;
        encoded.push(match is_null {
            IsNull::Yes => None,
            IsNull::No => Some(buf.freeze().to_vec()),
        });
    }

    let param_formats: Vec<i16> = vec![0; encoded.len()];
    // A single result format code applies to every column.
    let result_formats: Vec<i16> = vec![0];

    conn.send(|buf| {
        pg_protocol::bind(
            "",
            &stmt_name,
            param_formats.iter().copied(),
            encoded.iter(),
            |value, out| match value {
                Some(bytes) => {
                    out.extend_from_slice(bytes);
                    Ok(IsNull::No)
                }
                None => Ok(IsNull::Yes),
            },
            result_formats.iter().copied(),
            buf,
        )
    })
    .await?;

    conn.send(|buf| pg_protocol::execute("", 0, buf)).await?;
    conn.send(pg_protocol::sync).await?;

    let columns = statements
        .get(&cache_key)
        .map(|s| s.columns().clone())
        .unwrap_or_default();
    let mut rows = Vec::new();
    let mut rows_affected = 0u64;
    let mut error = None;
    loop {
        match conn.receive().await? {
            Some(Message::BindComplete) => {}
            Some(Message::RowDescription(_)) => {}
            Some(Message::DataRow(body)) if collect_rows => {
                let buffer = body.buffer();
                let mut values = Vec::new();
                let mut ranges = body.ranges();
                while let Some(range) = ranges.next().map_err(Error::Io)? {
                    values.push(range.map(|r| Bytes::copy_from_slice(&buffer[r])));
                }
                rows.push(Row::new(Arc::new(columns.clone()), values));
            }
            Some(Message::CommandComplete(body)) => {
                let tag = body.tag().map_err(Error::Io)?;
                rows_affected = tag
                    .split_whitespace()
                    .last()
                    .and_then(|n| n.parse().ok())
                    .unwrap_or(0);
            }
            Some(Message::EmptyQueryResponse) => {}
            Some(Message::ErrorResponse(body)) => {
                error = Some(Error::DbError(DbError::from(body)));
            }
            Some(Message::ReadyForQuery(_)) => break,
            Some(_) => {}
            None => {
                return Err(Error::Protocol(
                    "unexpected end of stream during extended query".into(),
                ))
            }
        }
    }
    if let Some(err) = error {
        return Err(err);
    }

    Ok(ExtendedOutcome {
        rows,
        rows_affected,
    })
}

async fn simple_query_rows(conn: &mut Connection, sql: &str) -> Result<Vec<Row>> {
    conn.send(|buf| pg_protocol::query(sql, buf)).await?;
    let mut rows = Vec::new();
    let mut columns: Option<Arc<Vec<Column>>> = None;
    let mut error = None;
    loop {
        match conn.receive().await? {
            Some(Message::RowDescription(body)) => {
                let mut cols = Vec::new();
                let mut fields = body.fields();
                while let Some(field) = fields.next().map_err(Error::Io)? {
                    cols.push(Column {
                        name: field.name().to_string(),
                        type_oid: field.type_oid(),
                    });
                }
                columns = Some(Arc::new(cols));
            }
            Some(Message::DataRow(body)) => {
                let cols = columns
                    .clone()
                    .ok_or_else(|| Error::Protocol("data row before row description".into()))?;
                let buffer = body.buffer();
                let mut values = Vec::new();
                let mut ranges = body.ranges();
                while let Some(range) = ranges.next().map_err(Error::Io)? {
                    values.push(range.map(|r| Bytes::copy_from_slice(&buffer[r])));
                }
                rows.push(Row::new(cols, values));
            }
            Some(Message::CommandComplete(_)) => {}
            Some(Message::EmptyQueryResponse) => {}
            Some(Message::ErrorResponse(body)) => {
                error = Some(Error::DbError(DbError::from(body)));
            }
            Some(Message::ReadyForQuery(_)) => break,
            Some(_) => {}
            None => {
                return Err(Error::Protocol(
                    "unexpected end of stream during query".into(),
                ))
            }
        }
    }
    if let Some(err) = error {
        return Err(err);
    }
    Ok(rows)
}
