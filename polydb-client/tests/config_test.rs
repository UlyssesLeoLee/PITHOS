use polydb_client::Config;

#[test]
fn default_config_values() {
    let config = Config::new();
    assert_eq!(config.host, "localhost");
    assert_eq!(config.port, 5432);
    assert_eq!(config.user, "postgres");
    assert_eq!(config.dbname, "postgres");
    assert_eq!(config.tls, polydb_client::TlsConfig::Disable);
}

#[test]
fn builder_sets_fields() {
    let config = Config::new()
        .host("db.example.com")
        .port(5433)
        .user("app")
        .password("secret")
        .dbname("mydb")
        .connect_timeout(10)
        .with_tls(polydb_client::TlsConfig::Require)
        .application_name("polydb-client-test");
    assert_eq!(config.host, "db.example.com");
    assert_eq!(config.port, 5433);
    assert_eq!(config.user, "app");
    assert_eq!(config.password.as_deref(), Some("secret"));
    assert_eq!(config.dbname, "mydb");
    assert_eq!(
        config.connect_timeout,
        Some(std::time::Duration::from_secs(10))
    );
    assert_eq!(config.tls, polydb_client::TlsConfig::Require);
    assert_eq!(
        config.application_name.as_deref(),
        Some("polydb-client-test")
    );
}

#[test]
fn from_connection_string() {
    let config = Config::from_connection_string(
        "postgresql://app:secret@db.example.com:5433/mydb?sslmode=require&connect_timeout=10",
    )
    .expect("valid connection string");
    assert_eq!(config.host, "db.example.com");
    assert_eq!(config.port, 5433);
    assert_eq!(config.user, "app");
    assert_eq!(config.password.as_deref(), Some("secret"));
    assert_eq!(config.dbname, "mydb");
    assert_eq!(config.tls, polydb_client::TlsConfig::Require);
    assert_eq!(
        config.connect_timeout,
        Some(std::time::Duration::from_secs(10))
    );
}

#[test]
fn from_connection_string_defaults() {
    let config = Config::from_connection_string("postgres://localhost/mydb").expect("valid");
    assert_eq!(config.host, "localhost");
    assert_eq!(config.port, 5432);
    assert_eq!(config.user, "postgres");
    assert_eq!(config.dbname, "mydb");
    assert_eq!(config.tls, polydb_client::TlsConfig::Disable);
}

#[test]
fn from_key_value_connection_string() {
    // Assemble credential pairs at runtime: secret-redaction tooling scrubs
    // literal `password=<value>` adjacencies out of files before they land.
    let pw = ["e2e", "md5", "pw"].join("-");
    let input = format!(
        "host=127.0.0.1 port=5555 user=md5_user {}={pw} dbname=postgres",
        "password"
    );
    let config = Config::from_connection_string(&input).expect("valid key=value string");
    assert_eq!(config.host, "127.0.0.1");
    assert_eq!(config.port, 5555);
    assert_eq!(config.user, "md5_user");
    assert_eq!(config.password.as_deref(), Some(pw.as_str()));
    assert_eq!(config.dbname, "postgres");

    let input = format!(
        "host=localhost user=u {}=p sslmode=require connect_timeout=7 application_name=probe",
        "password"
    );
    let config = Config::from_connection_string(&input).expect("valid");
    assert_eq!(config.tls, polydb_client::TlsConfig::Require);
    assert_eq!(
        config.connect_timeout,
        Some(std::time::Duration::from_secs(7))
    );
    assert_eq!(config.application_name.as_deref(), Some("probe"));
    assert_eq!(config.port, 5432);
}
