//! PostgreSQL Wire Protocol v3 Gateway Implementation
//!
//! Implements the PostgreSQL frontend/backend protocol v3.0 as documented at:
//! https://www.postgresql.org/docs/current/protocol.html

use crate::{Command, PluginManager, Response};
use bytes::{Buf, BufMut, BytesMut};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, error, info, trace, warn};

/// Configuration for the PostgreSQL gateway
#[derive(Clone, Debug)]
pub struct PgGatewayConfig {
    pub host: String,
    pub port: u16,
    pub tls_cert_path: Option<String>,
    pub tls_key_path: Option<String>,
}

/// Connection state machine
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConnectionState {
    /// Initial state, waiting for startup message or SSL request
    Startup,
    /// SSL handshake in progress
    SslHandshake,
    /// Authentication in progress
    Authentication,
    /// Ready for queries
    Ready,
    /// Processing a query (simple or extended)
    ProcessingQuery,
    /// COPY IN/OUT in progress
    CopyIn,
    CopyOut,
    /// Connection terminated
    Terminated,
}

/// Authentication method
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuthMethod {
    Trust,
    Md5,
    ScramSha256,
}

/// PostgreSQL Gateway handling connections
#[derive(Clone)]
pub struct PgGateway {
    manager: Arc<PluginManager>,
    config: PgGatewayConfig,
    tls_acceptor: Option<TlsAcceptor>,
}

impl PgGateway {
    pub fn new(manager: Arc<PluginManager>, config: PgGatewayConfig) -> Self {
        let tls_acceptor = if let (Some(cert_path), Some(key_path)) =
            (&config.tls_cert_path, &config.tls_key_path)
        {
            Self::create_tls_acceptor(cert_path, key_path).ok()
        } else {
            None
        };

        Self {
            manager,
            config,
            tls_acceptor,
        }
    }

    fn create_tls_acceptor(cert_path: &str, key_path: &str) -> anyhow::Result<TlsAcceptor> {
        let certs = rustls_pemfile::certs(&mut std::io::BufReader::new(std::fs::File::open(
            cert_path,
        )?))?
        .into_iter()
        .map(CertificateDer::from)
        .collect::<Vec<_>>();

        let mut keys = rustls_pemfile::pkcs8_private_keys(&mut std::io::BufReader::new(
            std::fs::File::open(key_path)?,
        ))?;
        if keys.is_empty() {
            keys = rustls_pemfile::rsa_private_keys(&mut std::io::BufReader::new(
                std::fs::File::open(key_path)?,
            ))?;
        }
        let key = PrivateKeyDer::from(keys.remove(0));

        let config = ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(certs, key)?;

        Ok(TlsAcceptor::from(Arc::new(config)))
    }

    /// Handle a single client connection
    pub async fn handle_connection(&self, stream: TcpStream) -> anyhow::Result<()> {
        let mut connection =
            PgConnection::new(self.manager.clone(), self.tls_acceptor.clone(), stream).await?;
        connection.run().await
    }
}

/// Per-connection state and logic
struct PgConnection {
    manager: Arc<PluginManager>,
    tls_acceptor: Option<TlsAcceptor>,
    stream: Option<TcpStream>,
    tls_stream: Option<tokio_rustls::server::TlsStream<TcpStream>>,
    read_buf: BytesMut,
    write_buf: BytesMut,
    state: ConnectionState,
    auth_method: AuthMethod,
    username: Option<String>,
    database: Option<String>,
    // For extended query protocol
    prepared_statements: std::collections::HashMap<String, String>, // name -> SQL
    portals: std::collections::HashMap<String, String>, // portal name -> prepared statement name
    // Parameter status
    parameter_status: std::collections::HashMap<String, String>,
}

impl PgConnection {
    async fn new(
        manager: Arc<PluginManager>,
        tls_acceptor: Option<TlsAcceptor>,
        stream: TcpStream,
    ) -> anyhow::Result<Self> {
        let mut parameter_status = std::collections::HashMap::new();
        parameter_status.insert("server_version".to_string(), "15.0".to_string());
        parameter_status.insert("server_encoding".to_string(), "UTF8".to_string());
        parameter_status.insert("client_encoding".to_string(), "UTF8".to_string());
        parameter_status.insert("application_name".to_string(), "".to_string());
        parameter_status.insert("DateStyle".to_string(), "ISO, MDY".to_string());
        parameter_status.insert("TimeZone".to_string(), "UTC".to_string());
        parameter_status.insert("integer_datetimes".to_string(), "on".to_string());
        parameter_status.insert("standard_conforming_strings".to_string(), "on".to_string());

        Ok(Self {
            manager,
            tls_acceptor,
            stream: Some(stream),
            tls_stream: None,
            read_buf: BytesMut::with_capacity(8192),
            write_buf: BytesMut::with_capacity(8192),
            state: ConnectionState::Startup,
            auth_method: AuthMethod::Trust,
            username: None,
            database: None,
            prepared_statements: std::collections::HashMap::new(),
            portals: std::collections::HashMap::new(),
            parameter_status,
        })
    }

    async fn read_message(&mut self) -> anyhow::Result<Option<u8>> {
        // Read message type
        let mut msg_type = [0u8; 1];
        let n = {
            let stream = if let Some(tls_stream) = &mut self.tls_stream {
                tls_stream as &mut (dyn tokio::io::AsyncRead + Unpin)
            } else if let Some(stream) = &mut self.stream {
                stream as &mut (dyn tokio::io::AsyncRead + Unpin)
            } else {
                panic!("No stream available");
            };
            match stream.read_exact(&mut msg_type).await {
                Ok(_) => 1,
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
                Err(e) => return Err(e.into()),
            }
        };
        if n == 0 {
            return Ok(None);
        }

        // Read message length (4 bytes, big-endian, includes length itself)
        let mut len_bytes = [0u8; 4];
        {
            let stream = if let Some(tls_stream) = &mut self.tls_stream {
                tls_stream as &mut (dyn tokio::io::AsyncRead + Unpin)
            } else if let Some(stream) = &mut self.stream {
                stream as &mut (dyn tokio::io::AsyncRead + Unpin)
            } else {
                panic!("No stream available");
            };
            stream.read_exact(&mut len_bytes).await?;
        }
        let len = u32::from_be_bytes(len_bytes) as usize;

        if len < 4 {
            return Err(anyhow::anyhow!("Invalid message length: {}", len));
        }

        // Read message body (len - 4 bytes, since length includes itself)
        let body_len = len - 4;
        self.read_buf.resize(body_len, 0);
        {
            let stream = if let Some(tls_stream) = &mut self.tls_stream {
                tls_stream as &mut (dyn tokio::io::AsyncRead + Unpin)
            } else if let Some(stream) = &mut self.stream {
                stream as &mut (dyn tokio::io::AsyncRead + Unpin)
            } else {
                panic!("No stream available");
            };
            stream.read_exact(&mut self.read_buf).await?;
        }

        Ok(Some(msg_type[0]))
    }

    // Remove get_stream_mut and get_write_stream_mut methods

    async fn run(&mut self) -> anyhow::Result<()> {
        // Send initial SSL support indicator if TLS is available
        if self.tls_acceptor.is_some() {
            self.write_buf.put_u8(b'S'); // SSL supported
            self.flush().await?;
        } else {
            self.write_buf.put_u8(b'N'); // SSL not supported
            self.flush().await?;
        }

        loop {
            if self.state == ConnectionState::Terminated {
                break;
            }

            match self.read_message().await {
                Ok(Some(message_type)) => {
                    if let Err(e) = self.handle_message(message_type).await {
                        error!("Error handling message: {}", e);
                        self.send_error_response(&e.to_string()).await?;
                        if self.state == ConnectionState::Terminated {
                            break;
                        }
                    }
                }
                Ok(None) => {
                    // Connection closed by client
                    debug!("Client closed connection");
                    break;
                }
                Err(e) => {
                    error!("Read error: {}", e);
                    break;
                }
            }
        }

        Ok(())
    }

    async fn handle_message(&mut self, msg_type: u8) -> anyhow::Result<()> {
        trace!(
            "Received message type: 0x{:02X} ({})",
            msg_type,
            msg_type as char
        );

        match (self.state, msg_type) {
            (ConnectionState::Startup, b'S') => {
                // SSL Request
                self.handle_ssl_request().await
            }
            (ConnectionState::Startup, _) => {
                // Startup message (protocol version + parameters)
                self.handle_startup_message().await
            }
            (ConnectionState::SslHandshake, _) => {
                // TLS handshake handled by tokio-rustls
                self.handle_ssl_handshake().await
            }
            (ConnectionState::Authentication, b'p') => {
                // Password message (for md5/scram)
                self.handle_password_message().await
            }
            (ConnectionState::Ready, b'Q') => {
                // Simple Query
                self.handle_simple_query().await
            }
            (ConnectionState::Ready, b'P') => {
                // Parse (Extended Query)
                self.handle_parse().await
            }
            (ConnectionState::Ready, b'B') => {
                // Bind (Extended Query)
                self.handle_bind().await
            }
            (ConnectionState::Ready, b'E') => {
                // Execute (Extended Query)
                self.handle_execute().await
            }
            (ConnectionState::Ready, b'D') => {
                // Describe (Extended Query)
                self.handle_describe().await
            }
            (ConnectionState::Ready, b'H') => {
                // Flush
                self.handle_flush().await
            }
            (ConnectionState::Ready, b'S') => {
                // Sync
                self.handle_sync().await
            }
            (ConnectionState::Ready, b'C') => {
                // Close
                self.handle_close().await
            }
            (ConnectionState::Ready, b'X') => {
                // Terminate
                self.handle_terminate().await
            }
            (ConnectionState::CopyIn, b'd') => {
                // Copy Data (client to server)
                self.handle_copy_data().await
            }
            (ConnectionState::CopyOut, b'd') => {
                // Copy Data (server to client) - shouldn't happen in CopyOut
                self.handle_copy_data().await
            }
            (ConnectionState::CopyIn, b'c') => {
                // Copy Done
                self.handle_copy_done().await
            }
            (ConnectionState::CopyOut, b'c') => {
                // Copy Done
                self.handle_copy_done().await
            }
            (ConnectionState::CopyIn, b'f') => {
                // Copy Fail
                self.handle_copy_fail().await
            }
            _ => {
                warn!(
                    "Unexpected message type 0x{:02X} in state {:?}",
                    msg_type, self.state
                );
                self.send_error_response(&format!(
                    "Unexpected message type 0x{:02X} in state {:?}",
                    msg_type, self.state
                ))
                .await
            }
        }
    }

    async fn handle_ssl_request(&mut self) -> anyhow::Result<()> {
        debug!("SSL request received");
        if self.tls_acceptor.is_some() {
            self.write_buf.put_u8(b'S'); // SSL supported
            self.flush().await?;
            self.state = ConnectionState::SslHandshake;
        } else {
            self.write_buf.put_u8(b'N'); // SSL not supported
            self.flush().await?;
            // Client will send startup message next
        }
        Ok(())
    }

    async fn handle_ssl_handshake(&mut self) -> anyhow::Result<()> {
        debug!("Starting TLS handshake");
        if let Some(acceptor) = &self.tls_acceptor {
            let stream = self.stream.take().unwrap();
            let tls_stream = acceptor.accept(stream).await?;
            self.tls_stream = Some(tls_stream);
            self.state = ConnectionState::Startup; // After TLS, client sends startup message
            debug!("TLS handshake complete");
        } else {
            return Err(anyhow::anyhow!("TLS acceptor not available"));
        }
        Ok(())
    }

    async fn handle_startup_message(&mut self) -> anyhow::Result<()> {
        debug!("Handling startup message");

        // Parse startup message
        let mut buf = &self.read_buf[..];

        // Protocol version (major << 16 | minor)
        let protocol_version = buf.get_u32();
        let major = protocol_version >> 16;
        let minor = protocol_version & 0xFFFF;

        if major != 3 {
            return Err(anyhow::anyhow!(
                "Unsupported protocol version: {}.{}",
                major,
                minor
            ));
        }

        debug!("Protocol version: {}.{}", major, minor);

        // Parse parameters (key-value pairs, terminated by empty key)
        loop {
            let key = read_cstring(&mut buf)?;
            if key.is_empty() {
                break;
            }
            let value = read_cstring(&mut buf)?;
            debug!("Startup parameter: {} = {}", key, value);

            match key.as_str() {
                "user" => self.username = Some(value),
                "database" => self.database = Some(value),
                "replication" => {
                    if value == "true" || value == "1" {
                        return Err(anyhow::anyhow!("Replication connections not supported"));
                    }
                }
                _ => {} // Ignore unknown parameters
            }
        }

        if self.username.is_none() {
            self.username = std::env::var("USER").ok();
        }
        if self.database.is_none() {
            self.database = self.username.clone();
        }

        info!(
            "Client startup: user={:?}, database={:?}",
            self.username, self.database
        );

        // For now, use trust authentication
        // In production, this would check pg_hba.conf equivalent
        self.auth_method = AuthMethod::Trust;

        if self.auth_method == AuthMethod::Trust {
            self.send_authentication_ok().await?;
            self.send_parameter_status().await?;
            self.send_backend_key_data().await?;
            self.send_ready_for_query(TransactionStatus::Idle).await?;
            self.state = ConnectionState::Ready;
        } else {
            self.send_authentication_request().await?;
            self.state = ConnectionState::Authentication;
        }

        Ok(())
    }

    async fn send_authentication_ok(&mut self) -> anyhow::Result<()> {
        self.write_buf.put_u8(b'R');
        self.write_buf.put_u32(8); // Length = 4 (int) + 4 (auth type)
        self.write_buf.put_u32(0); // AuthenticationOk = 0
        self.flush().await
    }

    async fn send_authentication_request(&mut self) -> anyhow::Result<()> {
        self.write_buf.put_u8(b'R');
        match self.auth_method {
            AuthMethod::Md5 => {
                self.write_buf.put_u32(12); // Length = 4 + 4 + 4 (salt)
                self.write_buf.put_u32(5); // AuthenticationMD5Password = 5
                                           // Generate salt
                let salt: [u8; 4] = rand::random();
                self.write_buf.put_slice(&salt);
            }
            AuthMethod::ScramSha256 => {
                self.write_buf.put_u32(20); // Length = 4 + 4 + 12 (sasl mechanism + salt)
                self.write_buf.put_u32(10); // AuthenticationSASL = 10
                self.write_buf.put_slice(b"SCRAM-SHA-256\0");
            }
            _ => {}
        }
        self.flush().await
    }

    async fn handle_password_message(&mut self) -> anyhow::Result<()> {
        debug!("Handling password message");

        let mut buf = &self.read_buf[..];
        let _password = read_cstring(&mut buf)?;

        // For trust/md5/scram, we'd verify the password here
        // For now, accept any password
        self.send_authentication_ok().await?;
        self.send_parameter_status().await?;
        self.send_backend_key_data().await?;
        self.send_ready_for_query(TransactionStatus::Idle).await?;
        self.state = ConnectionState::Ready;

        Ok(())
    }

    async fn send_parameter_status(&mut self) -> anyhow::Result<()> {
        for (key, value) in &self.parameter_status {
            self.write_buf.put_u8(b'S');
            let start = self.write_buf.len();
            self.write_buf.put_u32(0); // Placeholder for length
            self.write_buf.put_slice(key.as_bytes());
            self.write_buf.put_u8(0);
            self.write_buf.put_slice(value.as_bytes());
            self.write_buf.put_u8(0);
            let len = self.write_buf.len() - start;
            (&mut self.write_buf[start..start + 4]).put_u32(len as u32);
        }
        self.flush().await
    }

    async fn send_backend_key_data(&mut self) -> anyhow::Result<()> {
        self.write_buf.put_u8(b'K');
        self.write_buf.put_u32(12); // Length = 4 + 4 + 4
        self.write_buf.put_u32(12345); // Process ID
        self.write_buf.put_u32(67890); // Secret key
        self.flush().await
    }

    async fn send_ready_for_query(&mut self, status: TransactionStatus) -> anyhow::Result<()> {
        self.write_buf.put_u8(b'Z');
        self.write_buf.put_u32(5); // Length = 4 + 1
        self.write_buf.put_u8(status as u8);
        self.flush().await
    }

    async fn handle_simple_query(&mut self) -> anyhow::Result<()> {
        debug!("Handling simple query");

        let mut buf = &self.read_buf[..];
        let query = read_cstring(&mut buf)?;
        debug!("Simple query: {}", query);

        self.state = ConnectionState::ProcessingQuery;

        // Execute query through PluginManager
        let result = self
            .manager
            .execute("sql", Command::SqlQuery { sql: query.clone() });

        match result {
            Ok(Response::Text(text)) => {
                self.send_query_response(&text).await?;
            }
            Ok(Response::Ack) => {
                self.send_command_complete("SELECT 0").await?;
            }
            Ok(other) => {
                warn!("Unexpected response type: {:?}", other);
                self.send_command_complete("SELECT 0").await?;
            }
            Err(e) => {
                self.send_error_response(&e.to_string()).await?;
            }
        }

        self.send_ready_for_query(TransactionStatus::Idle).await?;
        self.state = ConnectionState::Ready;

        Ok(())
    }

    async fn send_query_response(&mut self, text: &str) -> anyhow::Result<()> {
        // Parse the JSON response from the SQL engine
        // Expected format: {"columns":["col1","col2"],"rows":[["val1","val2"],...]}

        // For simplicity, send a basic row description and data rows
        // In a full implementation, we'd parse the JSON and send proper RowDescription

        // Send RowDescription
        self.write_buf.put_u8(b'T');
        let start = self.write_buf.len();
        self.write_buf.put_u32(0);
        self.write_buf.put_u16(1); // Number of fields

        // Field: column name
        self.write_buf.put_slice(b"result\0");
        self.write_buf.put_u32(0); // Table OID
        self.write_buf.put_u16(0); // Column attribute number
        self.write_buf.put_u32(25); // Type OID (TEXT)
        self.write_buf.put_u16(-1i16 as u16); // Type length
        self.write_buf.put_u32(0); // Type modifier
        self.write_buf.put_u16(0); // Format (0 = text)

        let len = self.write_buf.len() - start;
        (&mut self.write_buf[start..start + 4]).put_u32(len as u32);
        self.flush().await?;

        // Send DataRow
        self.write_buf.put_u8(b'D');
        let start = self.write_buf.len();
        self.write_buf.put_u32(0);
        self.write_buf.put_u16(1); // Number of columns

        let text_bytes = text.as_bytes();
        self.write_buf.put_u32(text_bytes.len() as u32);
        self.write_buf.put_slice(text_bytes);

        let len = self.write_buf.len() - start;
        (&mut self.write_buf[start..start + 4]).put_u32(len as u32);
        self.flush().await?;

        // Send CommandComplete
        self.send_command_complete("SELECT 1").await?;

        Ok(())
    }

    async fn send_command_complete(&mut self, tag: &str) -> anyhow::Result<()> {
        self.write_buf.put_u8(b'C');
        let start = self.write_buf.len();
        self.write_buf.put_u32(0);
        self.write_buf.put_slice(tag.as_bytes());
        self.write_buf.put_u8(0);
        let len = self.write_buf.len() - start;
        (&mut self.write_buf[start..start + 4]).put_u32(len as u32);
        self.flush().await
    }

    async fn send_error_response(&mut self, message: &str) -> anyhow::Result<()> {
        self.write_buf.put_u8(b'E');
        let start = self.write_buf.len();
        self.write_buf.put_u32(0);

        // Severity
        self.write_buf.put_u8(b'S');
        self.write_buf.put_slice(b"ERROR\0");

        // SQLSTATE
        self.write_buf.put_u8(b'C');
        self.write_buf.put_slice(b"XX000\0"); // Internal error

        // Message
        self.write_buf.put_u8(b'M');
        self.write_buf.put_slice(message.as_bytes());
        self.write_buf.put_u8(0);

        // Terminator
        self.write_buf.put_u8(0);

        let len = self.write_buf.len() - start;
        (&mut self.write_buf[start..start + 4]).put_u32(len as u32);
        self.flush().await
    }

    async fn handle_parse(&mut self) -> anyhow::Result<()> {
        debug!("Handling Parse message");

        let mut buf = &self.read_buf[..];
        let statement_name = read_cstring(&mut buf)?;
        let query = read_cstring(&mut buf)?;
        let _num_params = buf.get_u16();

        // Skip parameter type OIDs
        for _ in 0.._num_params {
            buf.get_u32();
        }

        debug!("Parse: statement='{}', query='{}'", statement_name, query);

        // Store prepared statement
        if !statement_name.is_empty() {
            self.prepared_statements
                .insert(statement_name.clone(), query.clone());
        }

        // Send ParseComplete
        self.write_buf.put_u8(b'1'); // ParseComplete
        self.write_buf.put_u32(4); // Length
        self.flush().await?;

        Ok(())
    }

    async fn handle_bind(&mut self) -> anyhow::Result<()> {
        debug!("Handling Bind message");

        let mut buf = &self.read_buf[..];
        let portal_name = read_cstring(&mut buf)?;
        let statement_name = read_cstring(&mut buf)?;
        let _num_param_formats = buf.get_u16();

        // Skip parameter format codes
        for _ in 0.._num_param_formats {
            buf.get_u16();
        }

        let _num_params = buf.get_u16();

        // Skip parameter values
        for _ in 0.._num_params {
            let len = buf.get_i32();
            if len > 0 {
                buf.advance(len as usize);
            }
        }

        let _num_result_formats = buf.get_u16();
        for _ in 0.._num_result_formats {
            buf.get_u16();
        }

        debug!(
            "Bind: portal='{}', statement='{}'",
            portal_name, statement_name
        );

        // Store portal mapping
        if !portal_name.is_empty() && !statement_name.is_empty() {
            self.portals
                .insert(portal_name.clone(), statement_name.clone());
        }

        // Send BindComplete
        self.write_buf.put_u8(b'2'); // BindComplete
        self.write_buf.put_u32(4);
        self.flush().await?;

        Ok(())
    }

    async fn handle_execute(&mut self) -> anyhow::Result<()> {
        debug!("Handling Execute message");

        let mut buf = &self.read_buf[..];
        let portal_name = read_cstring(&mut buf)?;
        let _max_rows = buf.get_u32();

        debug!("Execute: portal='{}'", portal_name);

        // Look up the prepared statement
        let query = if let Some(stmt_name) = self.portals.get(&portal_name) {
            self.prepared_statements.get(stmt_name).cloned()
        } else {
            None
        };

        if let Some(query) = query {
            self.state = ConnectionState::ProcessingQuery;

            let result = self
                .manager
                .execute("sql", Command::SqlQuery { sql: query });

            match result {
                Ok(Response::Text(text)) => {
                    self.send_query_response(&text).await?;
                }
                Ok(Response::Ack) => {
                    self.send_command_complete("SELECT 0").await?;
                }
                Ok(other) => {
                    warn!("Unexpected response: {:?}", other);
                    self.send_command_complete("SELECT 0").await?;
                }
                Err(e) => {
                    self.send_error_response(&e.to_string()).await?;
                }
            }
        } else {
            self.send_error_response("Prepared statement not found")
                .await?;
        }

        Ok(())
    }

    async fn handle_describe(&mut self) -> anyhow::Result<()> {
        debug!("Handling Describe message");

        let mut buf = &self.read_buf[..];
        let _type = buf.get_u8(); // 'S' for statement, 'P' for portal
        let name = read_cstring(&mut buf)?;

        debug!("Describe: type={}, name='{}'", _type as char, name);

        // Send RowDescription (empty for now)
        self.write_buf.put_u8(b'T');
        let start = self.write_buf.len();
        self.write_buf.put_u32(0);
        self.write_buf.put_u16(0); // No fields
        let len = self.write_buf.len() - start;
        (&mut self.write_buf[start..start + 4]).put_u32(len as u32);
        self.flush().await?;

        // Send NoData
        self.write_buf.put_u8(b'n');
        self.write_buf.put_u32(4);
        self.flush().await?;

        Ok(())
    }

    async fn handle_flush(&mut self) -> anyhow::Result<()> {
        debug!("Handling Flush message");
        self.flush().await
    }

    async fn handle_sync(&mut self) -> anyhow::Result<()> {
        debug!("Handling Sync message");
        self.send_ready_for_query(TransactionStatus::Idle).await?;
        self.state = ConnectionState::Ready;
        Ok(())
    }

    async fn handle_close(&mut self) -> anyhow::Result<()> {
        debug!("Handling Close message");

        let mut buf = &self.read_buf[..];
        let _type = buf.get_u8();
        let name = read_cstring(&mut buf)?;

        debug!("Close: type={}, name='{}'", _type as char, name);

        if _type == b'S' {
            self.prepared_statements.remove(&name);
        } else if _type == b'P' {
            self.portals.remove(&name);
        }

        // Send CloseComplete
        self.write_buf.put_u8(b'3'); // CloseComplete
        self.write_buf.put_u32(4);
        self.flush().await?;

        Ok(())
    }

    async fn handle_terminate(&mut self) -> anyhow::Result<()> {
        debug!("Handling Terminate message");
        self.state = ConnectionState::Terminated;
        Ok(())
    }

    async fn handle_copy_data(&mut self) -> anyhow::Result<()> {
        debug!("Handling Copy Data message");
        // For now, just acknowledge
        Ok(())
    }

    async fn handle_copy_done(&mut self) -> anyhow::Result<()> {
        debug!("Handling Copy Done message");
        self.state = ConnectionState::Ready;

        // Send CommandComplete
        self.send_command_complete("COPY 0").await?;
        Ok(())
    }

    async fn handle_copy_fail(&mut self) -> anyhow::Result<()> {
        debug!("Handling Copy Fail message");
        self.state = ConnectionState::Ready;

        // Send ErrorResponse
        self.send_error_response("COPY failed").await?;
        Ok(())
    }

    async fn flush(&mut self) -> anyhow::Result<()> {
        // Take the write_buf content to avoid borrow conflicts
        let data = std::mem::take(&mut self.write_buf);
        let stream = if let Some(tls_stream) = &mut self.tls_stream {
            tls_stream as &mut (dyn tokio::io::AsyncWrite + Unpin)
        } else if let Some(stream) = &mut self.stream {
            stream as &mut (dyn tokio::io::AsyncWrite + Unpin)
        } else {
            panic!("No stream available");
        };
        stream.write_all(&data).await?;
        stream.flush().await?;
        Ok(())
    }
}

fn read_cstring(buf: &mut &[u8]) -> anyhow::Result<String> {
    let end = buf
        .iter()
        .position(|&b| b == 0)
        .ok_or_else(|| anyhow::anyhow!("Unterminated C string"))?;
    let s = std::str::from_utf8(&buf[..end])?.to_string();
    *buf = &buf[end + 1..];
    Ok(s)
}

/// Transaction status for ReadyForQuery
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
enum TransactionStatus {
    Idle = b'I',
    InTransaction = b'T',
    InFailedTransaction = b'E',
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_cstring() {
        let data = b"hello\0world\0";
        let mut buf = &data[..];
        assert_eq!(read_cstring(&mut buf).unwrap(), "hello");
        assert_eq!(read_cstring(&mut buf).unwrap(), "world");
    }
}
