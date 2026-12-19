//! PostgreSQL Wire Protocol v3 Gateway for PolyDB
//! Accepts standard PostgreSQL client connections and routes queries to PluginManager.

use polydb::{
    pg_gateway::{PgGateway, PgGatewayConfig},
    Command, PluginManager, Response,
};
use std::sync::Arc;
use tokio::net::TcpListener;
use tracing::{error, info, warn};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let config = PgGatewayConfig {
        host: std::env::var("PG_GATEWAY_HOST").unwrap_or_else(|_| "127.0.0.1".to_string()),
        port: std::env::var("PG_GATEWAY_PORT")
            .unwrap_or_else(|_| "5432".to_string())
            .parse()
            .unwrap_or(5432),
        tls_cert_path: std::env::var("PG_GATEWAY_TLS_CERT").ok(),
        tls_key_path: std::env::var("PG_GATEWAY_TLS_KEY").ok(),
    };

    let manager = Arc::new(PluginManager::new());

    // Register a default relational engine for SQL queries
    // In production, this would be configured via config file or CLI args
    let db_path =
        std::env::var("PG_GATEWAY_DB_PATH").unwrap_or_else(|_| "./data/pg_gateway.wal".to_string());
    std::fs::create_dir_all(std::path::Path::new(&db_path).parent().unwrap())?;

    // For now, we use the WalEngine as a placeholder for SQL execution
    // In reality, this would be a proper SQL engine (like the turso-worker)
    let engine = polydb::WalEngine::open(&db_path, polydb::DataModel::Relational)?;
    manager.register("sql", Arc::new(engine))?;

    info!(
        "Starting PostgreSQL gateway on {}:{}",
        config.host, config.port
    );

    let listener = TcpListener::bind((config.host.as_str(), config.port)).await?;
    info!("Listening for connections...");

    let gateway = PgGateway::new(manager, config);

    loop {
        match listener.accept().await {
            Ok((stream, addr)) => {
                info!("New connection from {}", addr);
                let gateway = gateway.clone();
                tokio::spawn(async move {
                    if let Err(e) = gateway.handle_connection(stream).await {
                        warn!("Connection error: {}", e);
                    }
                });
            }
            Err(e) => {
                error!("Failed to accept connection: {}", e);
            }
        }
    }
}
