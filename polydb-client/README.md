# polydb-client

Native async Rust driver for PolyDB with PostgreSQL wire protocol v3
compatibility, built on [tokio](https://tokio.rs).

## Features

- Async API: `Client::connect`, `execute`, `query`, `query_one`
- Connection pooling via [deadpool] (`Pool`, `pool.get().await`)
- TLS via [rustls] (`Config::with_tls(TlsConfig::Require)`)
- Prepared statement caching, auto-prepared by SQL string
- COPY IN/OUT streaming (`copy_in`, `copy_out`)
- Row mapping with [`polydb-derive::FromRow`]
- Postgres → Rust types: `chrono`, `uuid`, `serde_json`
- Transactions (`Client::transaction`)
- Query pipelining (`Client::pipeline`)

## Usage

```toml
[dependencies]
polydb-client = "0.1.0"
polydb-derive = "0.1.0"
```

```rust
use polydb_client::{Client, Config, NoTls};
use polydb_derive::FromRow;

#[derive(FromRow)]
struct User {
    id: i64,
    name: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::new()
        .host("localhost")
        .port(5432)
        .user("postgres")
        .password("password")
        .dbname("mydb")
        .with_tls(NoTls);
    let mut client = Client::connect(config).await?;
    let rows = client.query("SELECT id, name FROM users", &[]).await?;
    for row in rows {
        let user: User = row.try_into()?;
    }
    Ok(())
}
```

## Testing

This workspace has no rustc/cargo network restrictions... (unit tests run without a database):

```
cargo test -p polydb-client -p polydb-derive
```

[deadpool]: https://docs.rs/deadpool
[rustls]: https://docs.rs/rustls
[tokio-postgres]: https://docs.rs/tokio-postgres
