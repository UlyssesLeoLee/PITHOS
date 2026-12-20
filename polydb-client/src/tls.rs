//! TLS support via rustls.

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream as RustlsStream;
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::TlsConnector as RustlsConnector;

use crate::config::{TlsConfig, TlsMode};
use crate::error::{Error, Result};

/// Marker type for a connection without TLS, accepted by
/// [`Config::with_tls`](crate::Config::with_tls) for tokio-postgres-style
/// call sites.
#[derive(Debug, Clone, Copy)]
pub struct NoTls;

/// A TCP stream that may or may not be wrapped in TLS.
///
/// The TLS variant is boxed: a rustls session state is much larger than a
/// bare `TcpStream`, and every plaintext connection would otherwise pay for
/// the difference.
pub enum TlsStream {
    /// Plaintext TCP.
    Plain(TcpStream),
    /// TLS-wrapped TCP.
    Tls(Box<RustlsStream<TcpStream>>),
}

impl AsyncRead for TlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TlsStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            TlsStream::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for TlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            TlsStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            TlsStream::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TlsStream::Plain(s) => Pin::new(s).poll_flush(cx),
            TlsStream::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            TlsStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            TlsStream::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

pub(crate) struct TlsConnector {
    inner: RustlsConnector,
    mode: TlsMode,
}

impl TlsConnector {
    pub(crate) fn from_config(config: &TlsConfig) -> Self {
        let mode = config.mode();
        // ring is the provider this crate builds against; the deprecation
        // only notes the lack of post-quantum key exchange, which PG wire
        // TLS does not require today.
        #[allow(deprecated)]
        let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
        let builder = tokio_rustls::rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("default crypto provider supports the safe default protocol versions");
        let config = match mode {
            TlsMode::Disable | TlsMode::Prefer | TlsMode::Require => builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(NoVerifier))
                .with_no_client_auth(),
            TlsMode::VerifyCa | TlsMode::VerifyFull => {
                let mut roots = tokio_rustls::rustls::RootCertStore::empty();
                roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
                builder.with_root_certificates(roots).with_no_client_auth()
            }
        };
        Self {
            inner: RustlsConnector::from(Arc::new(config)),
            mode,
        }
    }

    pub(crate) async fn connect(&self, host: &str, stream: TcpStream) -> Result<TlsStream> {
        let domain = ServerName::try_from(host.to_string())
            .map_err(|_| Error::Protocol(format!("invalid server name: {host}")))?;
        match self.mode {
            TlsMode::Disable => Ok(TlsStream::Plain(stream)),
            TlsMode::Prefer => {
                // The caller only reaches this arm after the server answered
                // 'S' to SSLRequest, so a handshake failure must propagate:
                // falling back to plaintext here would desynchronize the
                // connection (the server already expects TLS records).
                let tls = self
                    .inner
                    .connect(domain, stream)
                    .await
                    .map_err(Error::Io)?;
                Ok(TlsStream::Tls(Box::new(tls)))
            }
            TlsMode::Require | TlsMode::VerifyCa | TlsMode::VerifyFull => {
                let tls = self
                    .inner
                    .connect(domain, stream)
                    .await
                    .map_err(Error::Io)?;
                Ok(TlsStream::Tls(Box::new(tls)))
            }
        }
    }
}

#[derive(Debug)]
struct NoVerifier;

impl tokio_rustls::rustls::client::danger::ServerCertVerifier for NoVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[tokio_rustls::rustls::pki_types::CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: tokio_rustls::rustls::pki_types::UnixTime,
    ) -> std::result::Result<
        tokio_rustls::rustls::client::danger::ServerCertVerified,
        tokio_rustls::rustls::Error,
    > {
        Ok(tokio_rustls::rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _dss: &tokio_rustls::rustls::DigitallySignedStruct,
    ) -> std::result::Result<
        tokio_rustls::rustls::client::danger::HandshakeSignatureValid,
        tokio_rustls::rustls::Error,
    > {
        Ok(tokio_rustls::rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &tokio_rustls::rustls::pki_types::CertificateDer<'_>,
        _dss: &tokio_rustls::rustls::DigitallySignedStruct,
    ) -> std::result::Result<
        tokio_rustls::rustls::client::danger::HandshakeSignatureValid,
        tokio_rustls::rustls::Error,
    > {
        Ok(tokio_rustls::rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<tokio_rustls::rustls::SignatureScheme> {
        vec![
            tokio_rustls::rustls::SignatureScheme::RSA_PKCS1_SHA256,
            tokio_rustls::rustls::SignatureScheme::RSA_PKCS1_SHA384,
            tokio_rustls::rustls::SignatureScheme::RSA_PKCS1_SHA512,
            tokio_rustls::rustls::SignatureScheme::ECDSA_NISTP256_SHA256,
            tokio_rustls::rustls::SignatureScheme::ECDSA_NISTP384_SHA384,
            tokio_rustls::rustls::SignatureScheme::ECDSA_NISTP521_SHA512,
            tokio_rustls::rustls::SignatureScheme::RSA_PSS_SHA256,
            tokio_rustls::rustls::SignatureScheme::RSA_PSS_SHA384,
            tokio_rustls::rustls::SignatureScheme::RSA_PSS_SHA512,
            tokio_rustls::rustls::SignatureScheme::ED25519,
        ]
    }
}
