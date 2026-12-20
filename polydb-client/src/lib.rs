//! # polydb-client
//!
//! Native async Rust driver for PolyDB with PostgreSQL wire protocol v3
//! compatibility, built on tokio.
//!
//! Features:
//! - Async API: [`Client::connect`], [`Client::execute`], [`Client::query`],
//!   [`Client::query_one`]
//! - Connection pooling via [deadpool] ([`Pool`], `pool.get().await`)
//! - TLS via [rustls] ([`Config::with_tls`], `TlsConfig::Require`)
//! - Prepared statement caching (auto-prepare, cached by SQL string)
//! - COPY IN/OUT ([`Client::copy_in`], [`Client::copy_out`])
//! - Row mapping via [`polydb_derive::FromRow`]
//! - Postgres -> Rust type mapping (chrono, uuid, serde_json)
//! - Transactions ([`Client::transaction`], [`Transaction`])
//! - Query pipelining/batching ([`Client::run_pipeline`])
//!
//! The API is intentionally compatible with [tokio-postgres] for easy migration.
//!
//! # Quick start
//!
//! ```no_run
//! use polydb_client::{Client, Config, NoTls};
//! use polydb_derive::FromRow;
//!
//! #[derive(FromRow)]
//! struct User {
//!     id: i64,
//!     name: String,
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     let config = Config::new()
//!         .host("localhost")
//!         .port(5432)
//!         .user("postgres")
//!         .password("password")
//!         .dbname("mydb")
//!         .with_tls(NoTls);
//!     let mut client = Client::connect(config).await?;
//!     let rows = client.query("SELECT id, name FROM users", &[]).await?;
//!     for row in rows {
//!         let user: User = row.try_into()?;
//!     }
//!     Ok(())
//! }
//! ```

#![warn(missing_docs, rust_2018_idioms)]

pub mod client;
pub mod config;
pub mod connection;
pub mod copy;
pub mod error;
pub mod pg_protocol;
pub mod pool;
pub mod row;
mod scram;
mod statement;
pub mod tls;
pub mod transaction;
pub mod types;
mod util;

pub use client::Client;
pub use config::{Config, TlsConfig};
pub use copy::{CopyIn, CopyOut};
pub use error::{ConfigError, DbError, Error, Result};
pub use pg_protocol::{ssl_request, startup_message};
pub use pool::{Pool, PooledClient};
pub use row::{Column, FromRow, Row, SimpleQueryRow};
pub use tls::NoTls;
pub use transaction::Transaction;
pub use types::{FromSql, IsNull, Oid, ToSql, Type};
