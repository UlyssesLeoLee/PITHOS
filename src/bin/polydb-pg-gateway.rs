//! PolyDB PostgreSQL Wire Protocol Gateway binary (ULYS-351).
//!
//! Exposes the PolyDB database via the PostgreSQL wire protocol v3,
//! allowing standard PostgreSQL clients (psql, pgAdmin, DBeaver, pgbench)
//! to connect.
//!
//! Usage:
//!   polydb-pg-gateway [--host HOST] [--port PORT]
//!
//! Environment variables:
//!   PG_GATEWAY_HOST      — bind address (default: 127.0.0.1)
//!   PG_GATEWAY_PORT      — bind port (default: 5432)
//!   PG_GATEWAY_AUTH      — trust (default) | md5 | scram-sha-256
//!   PG_GATEWAY_PASSWORD  — password required for md5 / scram-sha-256

use std::net::TcpListener;
use std::sync::{Arc, Mutex};

use polydb::pg_gateway::{AuthMethod, CannedSqlEngine, GatewayConfig};
use polydb::registry::PluginManager;

fn main() {
    let host = std::env::var("PG_GATEWAY_HOST").unwrap_or_else(|_| "127.0.0.1".into());
    let port: u16 = std::env::var("PG_GATEWAY_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(5432);

    let auth = match std::env::var("PG_GATEWAY_AUTH")
        .unwrap_or_else(|_| "trust".into())
        .to_ascii_lowercase()
        .as_str()
    {
        "trust" => AuthMethod::Trust,
        "md5" => AuthMethod::Md5,
        "scram-sha-256" | "scram" => AuthMethod::ScramSha256,
        other => {
            eprintln!(
                "polydb-pg-gateway: unknown PG_GATEWAY_AUTH '{other}' (trust|md5|scram-sha-256)"
            );
            std::process::exit(2);
        }
    };
    let password = std::env::var("PG_GATEWAY_PASSWORD").unwrap_or_default();
    if auth != AuthMethod::Trust && password.is_empty() {
        eprintln!("polydb-pg-gateway: PG_GATEWAY_PASSWORD is required for {auth:?} authentication");
        std::process::exit(2);
    }

    // Register the canned SQL engine under the "pg-sql" route.
    let manager = PluginManager::new();
    manager
        .register("pg-sql", Arc::new(CannedSqlEngine))
        .expect("failed to register SQL engine");

    let manager = Arc::new(Mutex::new(manager));
    let route = "pg-sql".to_string();

    let addr = format!("{host}:{port}");
    let listener = match TcpListener::bind(&addr) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("polydb-pg-gateway: failed to bind {addr}: {e}");
            std::process::exit(1);
        }
    };

    eprintln!(
        "polydb-pg-gateway: listening on {addr} (PostgreSQL wire protocol v3, auth={auth:?})"
    );
    eprintln!("polydb-pg-gateway: connect with psql -h {host} -p {port} -U postgres");

    let config = GatewayConfig { auth, password };
    if let Err(e) = polydb::pg_gateway::run_with_config(listener, manager, route, config) {
        eprintln!("polydb-pg-gateway: {e}");
        std::process::exit(1);
    }
}
