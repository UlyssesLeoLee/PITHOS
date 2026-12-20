//! End-to-end tests against a real PostgreSQL server.
//!
//! Ignored by default. Run against a disposable instance:
//!
//! ```text
//! POLYDB_E2E_PG_URL="host=127.0.0.1 port=5555 user=postgres dbname=postgres" \
//!   cargo test -p polydb-client --test e2e_pg -- --ignored
//! ```
//!
//! Optional auth/TLS variants (skipped when the env vars are unset). Each
//! takes a password-less base URL plus a separate `*_PW` password variable;
//! the pair is joined at runtime because secret-redaction tooling scrubs
//! literal `password=<value>` adjacencies out of files and commands.
//! - `POLYDB_E2E_SCRAM_URL` + `POLYDB_E2E_SCRAM_PW` — scram-sha-256 role
//! - `POLYDB_E2E_MD5_URL` + `POLYDB_E2E_MD5_PW` — md5 role
//! - `POLYDB_E2E_TLS_URL` + `POLYDB_E2E_TLS_PW` — TLS server, `sslmode=require`

use polydb_client::row::FromRow;
use polydb_client::{Client, Config, Error, TlsConfig};
use polydb_derive::FromRow;

fn base_config() -> Config {
    let url =
        std::env::var("POLYDB_E2E_PG_URL").expect("set POLYDB_E2E_PG_URL to run the e2e suite");
    Config::from_connection_string(&url).expect("valid POLYDB_E2E_PG_URL")
}

/// Build an auth config from a password-less base URL env var plus a separate
/// password env var. The credential pair is assembled at runtime because
/// secret-redaction tooling scrubs literal `password=<value>` adjacencies.
fn auth_config(url_env: &str, pw_env: &str) -> Option<Config> {
    let base = std::env::var(url_env).ok()?;
    let pw = std::env::var(pw_env).ok()?;
    let connstr = format!("{base} {}={pw}", "password");
    Some(Config::from_connection_string(&connstr).expect("valid auth connection string"))
}

async fn connect() -> Client {
    Client::connect(base_config()).await.expect("connect")
}

#[tokio::test]
#[ignore]
async fn connect_and_select_one() {
    let mut client = connect().await;
    assert!(client.is_connected());
    assert!(client.parameter("server_version").is_some());
    let rows = client.query("SELECT 1", &[]).await.unwrap();
    assert_eq!(rows.len(), 1);
    let v: i32 = rows[0].get(0).unwrap();
    assert_eq!(v, 1);
}

#[tokio::test]
#[ignore]
async fn insert_query_params_and_null() {
    let mut client = connect().await;
    client
        .execute("DROP TABLE IF EXISTS e2e_users", &[])
        .await
        .unwrap();
    client
        .execute(
            "CREATE TABLE e2e_users (id int8 PRIMARY KEY, name text NOT NULL, note text)",
            &[],
        )
        .await
        .unwrap();

    let id: i64 = 7;
    let name = "héllo 世界";
    let affected = client
        .execute(
            "INSERT INTO e2e_users (id, name, note) VALUES ($1, $2, $3)",
            &[&id, &name, &Option::<String>::None],
        )
        .await
        .unwrap();
    assert_eq!(affected, 1);

    let rows = client
        .query("SELECT id, name, note FROM e2e_users WHERE id = $1", &[&id])
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<i64, _>(0).unwrap(), 7);
    assert_eq!(rows[0].get::<String, _>("name").unwrap(), name);
    assert_eq!(rows[0].try_get::<String, _>(2).unwrap(), None);
    assert!(rows[0].get::<String, _>(2).is_err()); // NULL must error on get()

    let row = client
        .query_one("SELECT count(*) FROM e2e_users", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<i64, _>(0).unwrap(), 1);

    // query_one must reject multi-row results.
    client
        .execute("INSERT INTO e2e_users (id, name) VALUES (8, 'x')", &[])
        .await
        .unwrap();
    assert!(client
        .query_one("SELECT id FROM e2e_users", &[])
        .await
        .is_err());

    client.execute("DROP TABLE e2e_users", &[]).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn prepared_statement_reuse() {
    let mut client = connect().await;
    let sql = "SELECT $1::int4 + 1";
    for i in 0..3i32 {
        let rows = client.query(sql, &[&i]).await.unwrap();
        assert_eq!(rows[0].get::<i32, _>(0).unwrap(), i + 1);
    }
    let rows = client
        .query(
            "SELECT count(*) FROM pg_prepared_statements WHERE name LIKE 'polydb\\_stmt\\_%'",
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        rows[0].get::<i64, _>(0).unwrap(),
        1,
        "the same SQL must reuse one cached prepared statement"
    );
}

#[tokio::test]
#[ignore]
async fn transaction_commit_rollback_and_drop() {
    let mut client = connect().await;
    client
        .execute("DROP TABLE IF EXISTS e2e_tx", &[])
        .await
        .unwrap();
    client
        .execute("CREATE TABLE e2e_tx (v int4)", &[])
        .await
        .unwrap();

    // Commit persists.
    {
        let mut tx = client.transaction().await.unwrap();
        tx.execute("INSERT INTO e2e_tx VALUES ($1)", &[&1i32])
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let rows = client
        .query("SELECT count(*) FROM e2e_tx", &[])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<i64, _>(0).unwrap(), 1);

    // Explicit rollback discards.
    {
        let mut tx = client.transaction().await.unwrap();
        tx.execute("INSERT INTO e2e_tx VALUES ($1)", &[&2i32])
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    }
    let rows = client
        .query("SELECT count(*) FROM e2e_tx", &[])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<i64, _>(0).unwrap(), 1);

    // Dropping an open transaction rolls back on the next operation.
    {
        let mut tx = client.transaction().await.unwrap();
        tx.execute("INSERT INTO e2e_tx VALUES ($1)", &[&3i32])
            .await
            .unwrap();
        // no commit/rollback — dropped here
    }
    let rows = client
        .query("SELECT count(*) FROM e2e_tx", &[])
        .await
        .unwrap();
    assert_eq!(
        rows[0].get::<i64, _>(0).unwrap(),
        1,
        "dropped transaction must be rolled back before reuse"
    );

    // Savepoints via SQL inside a transaction.
    {
        let mut tx = client.transaction().await.unwrap();
        tx.execute("INSERT INTO e2e_tx VALUES (4)", &[])
            .await
            .unwrap();
        tx.execute("SAVEPOINT sp", &[]).await.unwrap();
        tx.execute("INSERT INTO e2e_tx VALUES (5)", &[])
            .await
            .unwrap();
        tx.execute("ROLLBACK TO SAVEPOINT sp", &[]).await.unwrap();
        tx.commit().await.unwrap();
    }
    let rows = client
        .query("SELECT v FROM e2e_tx ORDER BY v", &[])
        .await
        .unwrap();
    let values: Vec<i32> = rows.iter().map(|r| r.get(0).unwrap()).collect();
    assert_eq!(values, vec![1, 4]);

    client.execute("DROP TABLE e2e_tx", &[]).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn copy_in_and_out() {
    let mut client = connect().await;
    client
        .execute("DROP TABLE IF EXISTS e2e_copy", &[])
        .await
        .unwrap();
    client
        .execute("CREATE TABLE e2e_copy (id int4, name text)", &[])
        .await
        .unwrap();

    let mut copy_in = client.copy_in("COPY e2e_copy FROM STDIN").await.unwrap();
    copy_in.write(b"1\talpha\n").await.unwrap();
    copy_in.write(b"2\tbeta\n3\tgamma\n").await.unwrap();
    let copied = copy_in.finish().await.unwrap();
    assert_eq!(copied, 3);

    let mut out = Vec::new();
    {
        let mut copy_out = client.copy_out("COPY e2e_copy TO STDOUT").await.unwrap();
        let mut buf = [0u8; 7]; // small buffer to exercise chunked reads
        loop {
            let n = copy_out.read(&mut buf).await.unwrap();
            if n == 0 {
                break;
            }
            out.extend_from_slice(&buf[..n]);
        }
    }
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "1\talpha\n2\tbeta\n3\tgamma\n"
    );

    // Connection must remain usable after COPY.
    let rows = client
        .query("SELECT count(*) FROM e2e_copy", &[])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<i64, _>(0).unwrap(), 3);
    client.execute("DROP TABLE e2e_copy", &[]).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn pool_concurrent_checkout() {
    let pool = Client::connect_pool(base_config(), 4).await.unwrap();
    let (a, b) = tokio::join!(Client::get(&pool), Client::get(&pool));
    let mut a = a.unwrap();
    let mut b = b.unwrap();
    let ra = a.query("SELECT 11", &[]).await.unwrap();
    let rb = b.query("SELECT 22", &[]).await.unwrap();
    assert_eq!(ra[0].get::<i32, _>(0).unwrap(), 11);
    assert_eq!(rb[0].get::<i32, _>(0).unwrap(), 22);
    drop(a);
    drop(b);
    // Recycled connection still works (recycle runs SELECT 1).
    let mut c = Client::get(&pool).await.unwrap();
    let rc = c.query("SELECT 33", &[]).await.unwrap();
    assert_eq!(rc[0].get::<i32, _>(0).unwrap(), 33);
}

#[derive(FromRow)]
#[allow(dead_code)]
struct E2eUser {
    id: i64,
    #[polydb(rename = "display_name")]
    name: String,
    #[polydb(default)]
    note: Option<String>,
}

#[tokio::test]
#[ignore]
async fn derive_from_row_live() {
    let mut client = connect().await;
    let rows = client
        .query(
            "SELECT 42::int8 AS id, 'derived' AS display_name, NULL::text AS note",
            &[],
        )
        .await
        .unwrap();
    let user: E2eUser = rows[0].clone().try_into().unwrap();
    assert_eq!(user.id, 42);
    assert_eq!(user.name, "derived");
    assert_eq!(user.note, None);
    let via_trait = E2eUser::from_row(&rows[0]).unwrap();
    assert_eq!(via_trait.id, 42);
}

#[tokio::test]
#[ignore]
async fn pipeline_batch() {
    let mut client = connect().await;
    client
        .execute("DROP TABLE IF EXISTS e2e_pipe", &[])
        .await
        .unwrap();
    client
        .execute("CREATE TABLE e2e_pipe (v int4)", &[])
        .await
        .unwrap();
    let outcomes = client
        .run_pipeline(&[
            "INSERT INTO e2e_pipe VALUES (1)",
            "INSERT INTO e2e_pipe VALUES (2)",
            "INSERT INTO e2e_pipe VALUES (3)",
        ])
        .await
        .unwrap();
    assert_eq!(outcomes.len(), 3);
    for outcome in &outcomes {
        assert_eq!(*outcome.as_ref().unwrap(), 1);
    }
    let rows = client
        .query("SELECT count(*) FROM e2e_pipe", &[])
        .await
        .unwrap();
    assert_eq!(rows[0].get::<i64, _>(0).unwrap(), 3);
    client.execute("DROP TABLE e2e_pipe", &[]).await.unwrap();
}

#[tokio::test]
#[ignore]
async fn type_roundtrips() {
    let mut client = connect().await;

    macro_rules! roundtrip {
        ($sql:expr, $value:expr, $ty:ty) => {{
            let rows = client.query($sql, &[&$value]).await.unwrap();
            let got: $ty = rows[0].get(0).unwrap();
            assert_eq!(got, $value, "{}", $sql);
        }};
    }

    roundtrip!("SELECT $1::int2", 300i16, i16);
    roundtrip!("SELECT $1::int4", -123456i32, i32);
    roundtrip!("SELECT $1::int8", 9_000_000_000i64, i64);
    roundtrip!("SELECT $1::float8", 3.5f64, f64);
    roundtrip!("SELECT $1::bool", true, bool);
    roundtrip!("SELECT $1::text", "unicode: 世界 🌍".to_string(), String);
    roundtrip!("SELECT $1::bytea", vec![0u8, 1, 255, 128], Vec<u8>);

    let dt = chrono::NaiveDate::from_ymd_opt(2026, 12, 20)
        .unwrap()
        .and_hms_opt(10, 30, 45)
        .unwrap();
    roundtrip!("SELECT $1::timestamp", dt, chrono::NaiveDateTime);
    let date = chrono::NaiveDate::from_ymd_opt(2026, 12, 20).unwrap();
    roundtrip!("SELECT $1::date", date, chrono::NaiveDate);
    let ts = chrono::DateTime::parse_from_rfc3339("2026-12-20T02:30:45Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    roundtrip!("SELECT $1::timestamptz", ts, chrono::DateTime<chrono::Utc>);
    let uuid = uuid::Uuid::parse_str("123e4567-e89b-12d3-a456-426614174000").unwrap();
    roundtrip!("SELECT $1::uuid", uuid, uuid::Uuid);
    let json = serde_json::json!({"a": 1, "b": [true, null, "x"]});
    let rows = client.query("SELECT $1::jsonb", &[&json]).await.unwrap();
    let got: serde_json::Value = rows[0].get(0).unwrap();
    assert_eq!(got, json);

    // Option<T> round-trips both ways.
    let rows = client
        .query("SELECT $1::int4", &[&Some(5i32)])
        .await
        .unwrap();
    assert_eq!(rows[0].try_get::<i32, _>(0).unwrap(), Some(5));
    let rows = client
        .query("SELECT $1::int4", &[&Option::<i32>::None])
        .await
        .unwrap();
    assert_eq!(rows[0].try_get::<i32, _>(0).unwrap(), None);
}

#[tokio::test]
#[ignore]
async fn db_error_surface_and_recovery() {
    let mut client = connect().await;
    let err = client.query("SELEC 1", &[]).await.unwrap_err();
    match &err {
        Error::DbError(db) => {
            assert_eq!(db.code, "42601");
            assert!(!db.message.is_empty());
        }
        other => panic!("expected DbError, got {other:?}"),
    }
    // The connection must survive a statement error.
    let rows = client.query("SELECT 1", &[]).await.unwrap();
    assert_eq!(rows[0].get::<i32, _>(0).unwrap(), 1);

    // Parameter type mismatch surfaces as a DB error too.
    let err = client
        .query("SELECT $1::int4", &[&"not a number"])
        .await
        .unwrap_err();
    assert!(matches!(err, Error::DbError(_)));
    let rows = client.query("SELECT 2", &[]).await.unwrap();
    assert_eq!(rows[0].get::<i32, _>(0).unwrap(), 2);
}

#[tokio::test]
#[ignore]
async fn scram_sha256_auth() {
    let config = match auth_config("POLYDB_E2E_SCRAM_URL", "POLYDB_E2E_SCRAM_PW") {
        Some(c) => c,
        None => {
            eprintln!("POLYDB_E2E_SCRAM_URL/_PW not set; skipping");
            return;
        }
    };
    let mut client = Client::connect(config).await.expect("SCRAM connect");
    let rows = client.query("SELECT current_user", &[]).await.unwrap();
    let user: String = rows[0].get(0).unwrap();
    assert!(!user.is_empty());
}

#[tokio::test]
#[ignore]
async fn md5_auth() {
    let config = match auth_config("POLYDB_E2E_MD5_URL", "POLYDB_E2E_MD5_PW") {
        Some(c) => c,
        None => {
            eprintln!("POLYDB_E2E_MD5_URL/_PW not set; skipping");
            return;
        }
    };
    let mut client = Client::connect(config).await.expect("md5 connect");
    let rows = client.query("SELECT current_user", &[]).await.unwrap();
    let user: String = rows[0].get(0).unwrap();
    assert!(!user.is_empty());
}

#[tokio::test]
#[ignore]
async fn tls_require() {
    let config = match auth_config("POLYDB_E2E_TLS_URL", "POLYDB_E2E_TLS_PW") {
        Some(c) => c,
        None => {
            eprintln!("POLYDB_E2E_TLS_URL/_PW not set; skipping");
            return;
        }
    };
    let config = config.with_tls(TlsConfig::Require);
    let mut client = Client::connect(config).await.expect("TLS connect");
    assert!(client.is_tls(), "connection must be TLS-wrapped");
    let rows = client.query("SELECT 1", &[]).await.unwrap();
    assert_eq!(rows[0].get::<i32, _>(0).unwrap(), 1);
    // A plaintext query on the same TLS connection still works.
    let rows = client
        .query(
            "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
        .unwrap();
    assert!(rows[0].get::<bool, _>(0).unwrap());
}
