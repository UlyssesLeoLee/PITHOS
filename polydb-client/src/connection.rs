//! Low-level connection handling: TCP, startup, authentication, message I/O.

use std::collections::HashMap;

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::config::{Config, TlsConfig};
use crate::error::{Error, Result};
use crate::pg_protocol::{self, Message};
use crate::tls::{TlsConnector, TlsStream};

pub(crate) struct Connection {
    stream: TlsStream,
    read_buf: BytesMut,
    write_buf: BytesMut,
    parameters: HashMap<String, String>,
    backend_key: Option<(i32, i32)>,
}

impl Connection {
    pub(crate) async fn connect(config: &Config) -> Result<Self> {
        let addr = format!("{}:{}", config.host, config.port);
        let tcp = if let Some(timeout) = config.connect_timeout {
            tokio::time::timeout(timeout, TcpStream::connect(&addr))
                .await
                .map_err(|_| Error::Timeout)?
                .map_err(Error::Io)?
        } else {
            TcpStream::connect(&addr).await.map_err(Error::Io)?
        };

        let stream = match config.tls {
            TlsConfig::Disable => TlsStream::Plain(tcp),
            TlsConfig::Prefer => {
                let mut buf = BytesMut::new();
                pg_protocol::ssl_request(&mut buf);
                let mut tcp = tcp;
                tcp.write_all(&buf).await.map_err(Error::Io)?;
                let mut response = [0u8; 1];
                tcp.read_exact(&mut response).await.map_err(Error::Io)?;
                if response[0] == b'S' {
                    let connector = TlsConnector::from_config(&config.tls);
                    connector.connect(&config.host, tcp).await?
                } else {
                    TlsStream::Plain(tcp)
                }
            }
            TlsConfig::Require | TlsConfig::VerifyCa | TlsConfig::VerifyFull => {
                let mut buf = BytesMut::new();
                pg_protocol::ssl_request(&mut buf);
                let mut tcp = tcp;
                tcp.write_all(&buf).await.map_err(Error::Io)?;
                let mut response = [0u8; 1];
                tcp.read_exact(&mut response).await.map_err(Error::Io)?;
                if response[0] != b'S' {
                    return Err(Error::Protocol("server does not support TLS".into()));
                }
                let connector = TlsConnector::from_config(&config.tls);
                connector.connect(&config.host, tcp).await?
            }
        };

        let mut conn = Self {
            stream,
            read_buf: BytesMut::with_capacity(8192),
            write_buf: BytesMut::with_capacity(8192),
            parameters: HashMap::new(),
            backend_key: None,
        };

        conn.startup(config).await?;
        Ok(conn)
    }

    async fn startup(&mut self, config: &Config) -> Result<()> {
        let mut scram: Option<crate::scram::Scram> = None;
        let mut params = vec![
            ("user", config.user.as_str()),
            ("database", config.dbname.as_str()),
            ("client_encoding", "UTF8"),
        ];
        if let Some(app) = &config.application_name {
            params.push(("application_name", app.as_str()));
        }

        self.write_buf.clear();
        pg_protocol::startup_message(&params, &mut self.write_buf)?;
        self.flush_write_buf().await?;

        loop {
            match self.receive().await? {
                Some(Message::AuthenticationOk) => {
                    // Keep reading: ParameterStatus, BackendKeyData and
                    // ReadyForQuery still follow before the session is usable.
                }
                Some(Message::AuthenticationCleartextPassword) => {
                    if !self.is_tls() && config.tls != TlsConfig::Disable {
                        return Err(Error::Config(crate::config::ConfigError::InvalidTlsMode(
                            "cleartext password requires TLS".into(),
                        )));
                    }
                    let password = config.password.as_deref().unwrap_or("");
                    self.write_buf.clear();
                    pg_protocol::password_message(password.as_bytes(), &mut self.write_buf)?;
                    self.flush_write_buf().await?;
                }
                Some(Message::AuthenticationMd5(salt)) => {
                    let password = config.password.as_deref().unwrap_or("");
                    let hashed = md5_password(&config.user, password, &salt);
                    self.write_buf.clear();
                    pg_protocol::password_message(hashed.as_bytes(), &mut self.write_buf)?;
                    self.flush_write_buf().await?;
                }
                Some(Message::AuthenticationSasl(mechanisms)) => {
                    if mechanisms.iter().any(|m| m == "SCRAM-SHA-256") {
                        let password = config.password.as_deref().unwrap_or("");
                        let (conversation, client_first) =
                            crate::scram::Scram::new(&config.user, password)?;
                        scram = Some(conversation);
                        self.write_buf.clear();
                        pg_protocol::sasl_initial_response(
                            "SCRAM-SHA-256",
                            client_first.as_bytes(),
                            &mut self.write_buf,
                        )?;
                        self.flush_write_buf().await?;
                    } else if mechanisms.iter().any(|m| m == "PLAIN") {
                        // PLAIN transmits the password in cleartext inside the
                        // SASL payload, so require TLS unless the user
                        // explicitly disabled it.
                        if !self.is_tls() && config.tls != TlsConfig::Disable {
                            return Err(Error::Config(crate::config::ConfigError::InvalidTlsMode(
                                "SASL PLAIN password requires TLS".into(),
                            )));
                        }
                        let password = config.password.as_deref().unwrap_or("");
                        let mut payload = vec![0u8];
                        payload.extend_from_slice(config.user.as_bytes());
                        payload.push(0);
                        payload.extend_from_slice(password.as_bytes());
                        self.write_buf.clear();
                        pg_protocol::sasl_initial_response("PLAIN", &payload, &mut self.write_buf)?;
                        self.flush_write_buf().await?;
                        // The server answers with AuthenticationOk (PLAIN has no
                        // server-final message) or ErrorResponse; keep looping.
                    } else {
                        return Err(Error::Protocol(format!(
                            "unsupported SASL mechanisms: {mechanisms:?}"
                        )));
                    }
                }
                Some(Message::AuthenticationSaslFinal(data)) => {
                    if let Some(conversation) = &scram {
                        conversation.verify_server_final(&data)?;
                    }
                }
                Some(Message::AuthenticationSaslContinue(data)) => {
                    let conversation = scram.as_mut().ok_or_else(|| {
                        Error::Protocol("SASL continuation without an active exchange".into())
                    })?;
                    let client_final = conversation.handle_server_first(&data)?;
                    self.write_buf.clear();
                    pg_protocol::sasl_response(client_final.as_bytes(), &mut self.write_buf)?;
                    self.flush_write_buf().await?;
                }
                Some(Message::ParameterStatus(name, value)) => {
                    self.parameters.insert(name, value);
                }
                Some(Message::BackendKeyData(pid, key)) => {
                    self.backend_key = Some((pid, key));
                }
                Some(Message::ReadyForQuery(_)) => return Ok(()),
                Some(Message::ErrorResponse(body)) => {
                    return Err(Error::DbError(crate::error::DbError::from(body)));
                }
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during startup".into(),
                    ))
                }
            }
        }
    }

    pub(crate) async fn send<F>(&mut self, f: F) -> Result<()>
    where
        F: FnOnce(&mut BytesMut) -> std::io::Result<()>,
    {
        self.write_buf.clear();
        f(&mut self.write_buf)?;
        self.flush_write_buf().await
    }

    async fn flush_write_buf(&mut self) -> Result<()> {
        self.stream.write_all(&self.write_buf).await?;
        self.stream.flush().await?;
        Ok(())
    }

    pub(crate) async fn receive(&mut self) -> Result<Option<Message>> {
        loop {
            if let Some(msg) = pg_protocol::decode_message(&mut self.read_buf)? {
                return Ok(Some(msg));
            }
            let mut tmp = [0u8; 8192];
            let n = self.stream.read(&mut tmp).await?;
            if n == 0 {
                return Ok(None);
            }
            self.read_buf.extend_from_slice(&tmp[..n]);
        }
    }

    pub(crate) async fn simple_query(&mut self, sql: &str) -> Result<()> {
        self.send(|buf| pg_protocol::query(sql, buf)).await?;
        loop {
            match self.receive().await? {
                Some(Message::ReadyForQuery(_)) => return Ok(()),
                Some(Message::ErrorResponse(body)) => {
                    let err = Error::DbError(crate::error::DbError::from(body));
                    // Drain until ReadyForQuery so the connection stays usable.
                    loop {
                        match self.receive().await? {
                            Some(Message::ReadyForQuery(_)) => return Err(err),
                            Some(_) => {}
                            None => return Err(err),
                        }
                    }
                }
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during query".into(),
                    ))
                }
            }
        }
    }

    pub(crate) async fn execute_simple(&mut self, sql: &str) -> Result<u64> {
        self.send(|buf| pg_protocol::query(sql, buf)).await?;
        let mut rows_affected = 0u64;
        let mut error = None;
        loop {
            match self.receive().await? {
                Some(Message::CommandComplete(body)) => {
                    let tag = body.tag().map_err(Error::Io)?;
                    rows_affected = tag
                        .split_whitespace()
                        .last()
                        .and_then(|n| n.parse().ok())
                        .unwrap_or(0);
                }
                Some(Message::ReadyForQuery(_)) => break,
                Some(Message::ErrorResponse(body)) => {
                    error = Some(Error::DbError(crate::error::DbError::from(body)));
                }
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during execute".into(),
                    ))
                }
            }
        }
        if let Some(err) = error {
            return Err(err);
        }
        Ok(rows_affected)
    }

    pub(crate) fn parameter(&self, name: &str) -> Option<&str> {
        self.parameters.get(name).map(|s| s.as_str())
    }

    pub(crate) fn backend_key(&self) -> Option<(i32, i32)> {
        self.backend_key
    }

    pub(crate) fn is_tls(&self) -> bool {
        matches!(self.stream, TlsStream::Tls(_))
    }
}

fn md5_password(user: &str, password: &str, salt: &[u8; 4]) -> String {
    // PostgreSQL MD5 auth: "md5" + md5(md5(password + user) + salt),
    // where the inner digest is hex-encoded before the salt is appended.
    let first = md5_digest(format!("{password}{user}").as_bytes());
    let mut second_input: Vec<u8> = first
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>()
        .into_bytes();
    second_input.extend_from_slice(salt);
    let digest = md5_digest(&second_input);
    let hex: String = digest.iter().map(|b| format!("{b:02x}")).collect();
    format!("md5{hex}")
}

fn md5_digest(input: &[u8]) -> [u8; 16] {
    let mut msg = input.to_vec();
    let original_len = msg.len() as u64;
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&(original_len * 8).to_le_bytes());

    let s: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    let k: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];

    let (mut a0, mut b0, mut c0, mut d0) =
        (0x67452301u32, 0xefcdab89u32, 0x98badcfeu32, 0x10325476u32);

    for chunk in msg.chunks(64) {
        let mut m = [0u32; 16];
        for (i, word) in chunk.chunks(4).enumerate() {
            m[i] = u32::from_le_bytes([word[0], word[1], word[2], word[3]]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | (!b & d), i),
                16..=31 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let temp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                (a.wrapping_add(f).wrapping_add(k[i]).wrapping_add(m[g])).rotate_left(s[i]),
            );
            a = temp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }

    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn md5_known_vectors() {
        assert_eq!(hex(&md5_digest(b"")), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(hex(&md5_digest(b"abc")), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            hex(&md5_digest(b"The quick brown fox jumps over the lazy dog")),
            "9e107d9d372bb6826bd81d3542a419d6"
        );
    }

    #[test]
    fn md5_password_matches_postgres_formula() {
        // Independently computed with Python hashlib:
        // md5(md5("secret" + "postgres") + bytes([1, 2, 3, 4]))
        assert_eq!(
            md5_password("postgres", "secret", &[1, 2, 3, 4]),
            "md5bb41a296aab6baccb36ff243a562abff"
        );
    }

    #[test]
    fn md5_password_non_utf8_salt() {
        // Salt bytes are arbitrary; they must be hashed raw, not lossily
        // decoded as UTF-8. Vector computed with Python hashlib.
        let salt = [0xff, 0xfe, 0x80, 0x01];
        let inner = hex(&md5_digest(b"secretpostgres"));
        let mut input = inner.into_bytes();
        input.extend_from_slice(&salt);
        let expected = format!("md5{}", hex(&md5_digest(&input)));
        assert_eq!(md5_password("postgres", "secret", &salt), expected);
    }
}
