//! `polydb-pg-gateway`: PostgreSQL wire protocol v3 gateway binary.
//!
//! Usage:
//!   PG_GATEWAY_HOST=127.0.0.1 PG_GATEWAY_PORT=5432 cargo run --bin polydb-pg-gateway
//!
//! Environment:
//!   PG_GATEWAY_HOST   listen address (default 127.0.0.1)
//!   PG_GATEWAY_PORT   listen port (default 5432)
//!   PG_GATEWAY_ROUTE  PluginManager route for SQL (default "sql")
//!
//! Connect:
//!   psql -h 127.0.0.1 -p 5432 -U postgres
//!
//! V1: TLS is not available; clients that request SSL are told "no SSL" and
//! fall back to plaintext. Authentication is trust. SQL is executed by a
//! canned in-process engine; register a real engine (WAL adapter with SQL
//! support, or ProcessEngine + turso-worker) on the `"sql"` route for real
//! traffic. See `src/pg_gateway.rs` for the protocol implementation.

use polydb::{
    pg_gateway::{self, CannedSqlEngine},
    PluginManager,
};
use std::net::TcpListener;
use std::sync::Arc;

fn main() -> polydb::Result<()> {
    let host = std::env::var("PG_GATEWAY_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port: u16 = std::env::var("PG_GATEWAY_PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(5432);
    let route = std::env::var("PG_GATEWAY_ROUTE").unwrap_or_else(|_| "sql".to_string());

    let listener = TcpListener::bind((host.as_str(), port))?;
    let manager = PluginManager::new();
    manager.register(&route, Arc::new(CannedSqlEngine))?;

    println!("PolyDB PG gateway listening on {host}:{port} (route \"{route}\")");
    pg_gateway::run(listener, manager, route)
}
