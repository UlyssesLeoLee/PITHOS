//! Connection configuration.

use std::time::Duration;

use crate::tls::NoTls;

/// TLS negotiation mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMode {
    /// No TLS.
    Disable,
    /// Try TLS, fall back to plaintext.
    Prefer,
    /// Require TLS, but do not verify the certificate.
    Require,
    /// Require TLS and verify the CA chain.
    VerifyCa,
    /// Require TLS, verify the CA chain and the hostname.
    VerifyFull,
}

/// TLS configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsConfig {
    /// No TLS.
    Disable,
    /// Try TLS, fall back to plaintext.
    Prefer,
    /// Require TLS without certificate verification.
    Require,
    /// Require TLS with CA verification.
    VerifyCa,
    /// Require TLS with CA and hostname verification.
    VerifyFull,
}

impl TlsConfig {
    /// The negotiation mode of this configuration.
    pub fn mode(&self) -> TlsMode {
        match self {
            TlsConfig::Disable => TlsMode::Disable,
            TlsConfig::Prefer => TlsMode::Prefer,
            TlsConfig::Require => TlsMode::Require,
            TlsConfig::VerifyCa => TlsMode::VerifyCa,
            TlsConfig::VerifyFull => TlsMode::VerifyFull,
        }
    }
}

impl From<NoTls> for TlsConfig {
    fn from(_: NoTls) -> Self {
        TlsConfig::Disable
    }
}

/// Connection configuration.
#[derive(Debug, Clone)]
pub struct Config {
    /// Server host name or address.
    pub host: String,
    /// Server port.
    pub port: u16,
    /// User name.
    pub user: String,
    /// Password, if any.
    pub password: Option<String>,
    /// Database name.
    pub dbname: String,
    /// TLS configuration.
    pub tls: TlsConfig,
    /// Connection timeout, if any.
    pub connect_timeout: Option<Duration>,
    /// `application_name` reported to the server, if any.
    pub application_name: Option<String>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: "localhost".into(),
            port: 5432,
            user: "postgres".into(),
            password: None,
            dbname: "postgres".into(),
            tls: TlsConfig::Disable,
            connect_timeout: None,
            application_name: None,
        }
    }
}

impl Config {
    /// A configuration with default values.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the server host.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    /// Set the server port.
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Set the user name.
    pub fn user(mut self, user: impl Into<String>) -> Self {
        self.user = user.into();
        self
    }

    /// Set the password.
    pub fn password(mut self, password: impl Into<String>) -> Self {
        self.password = Some(password.into());
        self
    }

    /// Set the database name.
    pub fn dbname(mut self, dbname: impl Into<String>) -> Self {
        self.dbname = dbname.into();
        self
    }

    /// Set the TLS configuration; accepts [`TlsConfig`] or [`NoTls`].
    pub fn with_tls(mut self, tls: impl Into<TlsConfig>) -> Self {
        self.tls = tls.into();
        self
    }

    /// Set the connection timeout in seconds.
    pub fn connect_timeout(mut self, secs: u64) -> Self {
        self.connect_timeout = Some(Duration::from_secs(secs));
        self
    }

    /// Set the `application_name` reported to the server.
    pub fn application_name(mut self, name: impl Into<String>) -> Self {
        self.application_name = Some(name.into());
        self
    }

    /// Parse a libpq-style connection string.
    ///
    /// Supports `postgresql://[user[:password]@]host[:port][/dbname][?params]`
    /// with `sslmode` and `application_name` query parameters. Percent-encoded
    /// userinfo is not decoded.
    pub fn from_connection_string(s: &str) -> Result<Self, ConfigError> {
        let s = s.trim();
        if !s.contains("://") {
            return Self::from_key_value_pairs(s);
        }
        let (scheme, rest) = s
            .split_once("://")
            .ok_or_else(|| ConfigError::InvalidConnectionString("missing scheme".into()))?;
        if scheme != "postgresql" && scheme != "postgres" {
            return Err(ConfigError::InvalidConnectionString(format!(
                "unsupported scheme: {scheme}"
            )));
        }

        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (userinfo, hostport) = match rest.rsplit_once('@') {
            Some((u, h)) => (u, h),
            None => ("", rest),
        };

        let mut config = Self::new();

        if !userinfo.is_empty() {
            let (user, password) = userinfo.split_once(':').unwrap_or((userinfo, ""));
            config.user = user.to_string();
            if !password.is_empty() {
                config.password = Some(password.to_string());
            }
        }

        let (authority, db) = hostport.split_once('/').unwrap_or((hostport, ""));
        let (host, port) = authority.split_once(':').unwrap_or((authority, ""));
        if !host.is_empty() {
            config.host = host.to_string();
        }
        if !port.is_empty() {
            config.port = port.parse().map_err(|_| {
                ConfigError::InvalidConnectionString(format!("invalid port: {port}"))
            })?;
        }
        if !db.is_empty() {
            config.dbname = db.to_string();
        }

        for pair in query.split('&').filter(|p| !p.is_empty()) {
            let (key, value) = pair.split_once('=').ok_or_else(|| {
                ConfigError::InvalidConnectionString(format!("invalid parameter: {pair}"))
            })?;
            match key {
                "sslmode" => {
                    config.tls = match value {
                        "disable" => TlsConfig::Disable,
                        "prefer" => TlsConfig::Prefer,
                        "require" => TlsConfig::Require,
                        "verify-ca" => TlsConfig::VerifyCa,
                        "verify-full" => TlsConfig::VerifyFull,
                        _ => {
                            return Err(ConfigError::InvalidConnectionString(format!(
                                "invalid sslmode: {value}"
                            )))
                        }
                    };
                }
                "application_name" => {
                    config.application_name = Some(value.to_string());
                }
                "connect_timeout" => {
                    let secs: u64 = value.parse().map_err(|_| {
                        ConfigError::InvalidConnectionString(format!(
                            "invalid connect_timeout: {value}"
                        ))
                    })?;
                    config.connect_timeout = Some(Duration::from_secs(secs));
                }
                _ => {}
            }
        }

        Ok(config)
    }

    /// Parse a libpq-style `key=value` connection string
    /// (e.g. `host=localhost port=5432 user=postgres dbname=app`).
    fn from_key_value_pairs(s: &str) -> Result<Self, ConfigError> {
        let mut config = Self::new();
        for pair in s.split_whitespace() {
            let (key, value) = pair.split_once('=').ok_or_else(|| {
                ConfigError::InvalidConnectionString(format!("invalid parameter: {pair}"))
            })?;
            match key {
                "host" | "hostaddr" => config.host = value.to_string(),
                "port" => {
                    config.port = value.parse().map_err(|_| {
                        ConfigError::InvalidConnectionString(format!("invalid port: {value}"))
                    })?;
                }
                "user" => config.user = value.to_string(),
                "password" => config.password = Some(value.to_string()),
                "dbname" => config.dbname = value.to_string(),
                "sslmode" => {
                    config.tls = match value {
                        "disable" => TlsConfig::Disable,
                        "prefer" => TlsConfig::Prefer,
                        "require" => TlsConfig::Require,
                        "verify-ca" => TlsConfig::VerifyCa,
                        "verify-full" => TlsConfig::VerifyFull,
                        _ => {
                            return Err(ConfigError::InvalidConnectionString(format!(
                                "invalid sslmode: {value}"
                            )))
                        }
                    };
                }
                "application_name" => config.application_name = Some(value.to_string()),
                "connect_timeout" => {
                    let secs: u64 = value.parse().map_err(|_| {
                        ConfigError::InvalidConnectionString(format!(
                            "invalid connect_timeout: {value}"
                        ))
                    })?;
                    config.connect_timeout = Some(Duration::from_secs(secs));
                }
                _ => {}
            }
        }
        Ok(config)
    }
}

/// Errors that can occur while building a [`Config`].
pub use crate::error::ConfigError;
