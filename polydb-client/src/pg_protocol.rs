//! Thin wrappers over `postgres_protocol` frontend/backend message helpers.

use bytes::BytesMut;
use fallible_iterator::FallibleIterator;
use postgres_protocol::message::backend::Message as BackendMessage;

pub use bytes::{Buf, BufMut, Bytes};
pub use postgres_protocol::message::backend::{
    AuthenticationMd5PasswordBody, AuthenticationSaslBody, AuthenticationSaslContinueBody,
    AuthenticationSaslFinalBody, CommandCompleteBody, DataRowBody, ErrorResponseBody, Field,
    NoticeResponseBody, ParameterDescriptionBody, ParameterStatusBody, ReadyForQueryBody,
    RowDescriptionBody,
};
pub use postgres_protocol::message::frontend::BindError;

use crate::types::Format;

/// A decoded backend message.
pub enum Message {
    /// Authentication succeeded.
    AuthenticationOk,
    /// Server requests a cleartext password.
    AuthenticationCleartextPassword,
    /// Server requests an MD5-hashed password with the given salt.
    AuthenticationMd5([u8; 4]),
    /// Server offers SASL mechanisms.
    AuthenticationSasl(Vec<String>),
    /// SASL challenge from the server.
    AuthenticationSaslContinue(Vec<u8>),
    /// Final SASL message from the server.
    AuthenticationSaslFinal(Vec<u8>),
    /// A parameter status report (e.g. `server_version`).
    ParameterStatus(String, String),
    /// Backend process ID and secret key for cancel requests.
    BackendKeyData(i32, i32),
    /// The server is ready for a new query; carries the transaction status.
    ReadyForQuery(u8),
    /// Row description for the current result set.
    RowDescription(RowDescriptionBody),
    /// One data row.
    DataRow(DataRowBody),
    /// A command finished; carries the command tag.
    CommandComplete(CommandCompleteBody),
    /// Parse of a prepared statement succeeded.
    ParseComplete,
    /// Bind of a portal succeeded.
    BindComplete,
    /// Parameter types of a prepared statement.
    ParameterDescription(ParameterDescriptionBody),
    /// The statement returns no rows.
    NoData,
    /// An empty query string was executed.
    EmptyQueryResponse,
    /// Portal suspended (row limit reached).
    PortalSuspended,
    /// COPY IN started.
    CopyInResponse,
    /// COPY OUT started.
    CopyOutResponse,
    /// One COPY data chunk.
    CopyData(Vec<u8>),
    /// COPY finished.
    CopyDone,
    /// Server error.
    ErrorResponse(ErrorResponseBody),
    /// Server notice.
    NoticeResponse(NoticeResponseBody),
    /// Notification from LISTEN/NOTIFY.
    NotificationResponse(i32, String, String),
    /// Any other message, identified by its tag byte.
    Unknown(u8),
}

/// Decode one backend message from `buf`, or `None` if more bytes are needed.
pub fn decode_message(buf: &mut BytesMut) -> std::io::Result<Option<Message>> {
    let header = match postgres_protocol::message::backend::Header::parse(buf)? {
        Some(header) => header,
        None => return Ok(None),
    };
    match BackendMessage::parse(buf)? {
        Some(BackendMessage::AuthenticationOk) => Ok(Some(Message::AuthenticationOk)),
        Some(BackendMessage::AuthenticationCleartextPassword) => {
            Ok(Some(Message::AuthenticationCleartextPassword))
        }
        Some(BackendMessage::AuthenticationMd5Password(body)) => {
            Ok(Some(Message::AuthenticationMd5(body.salt())))
        }
        Some(BackendMessage::AuthenticationSasl(body)) => {
            let mut mechanisms = Vec::new();
            let mut it = body.mechanisms();
            while let Some(mechanism) = it.next()? {
                mechanisms.push(mechanism.to_string());
            }
            Ok(Some(Message::AuthenticationSasl(mechanisms)))
        }
        Some(BackendMessage::AuthenticationSaslContinue(body)) => Ok(Some(
            Message::AuthenticationSaslContinue(body.data().to_vec()),
        )),
        Some(BackendMessage::AuthenticationSaslFinal(body)) => {
            Ok(Some(Message::AuthenticationSaslFinal(body.data().to_vec())))
        }
        Some(BackendMessage::ParameterStatus(body)) => {
            let name = body.name()?.to_string();
            let value = body.value()?.to_string();
            Ok(Some(Message::ParameterStatus(name, value)))
        }
        Some(BackendMessage::BackendKeyData(body)) => Ok(Some(Message::BackendKeyData(
            body.process_id(),
            body.secret_key(),
        ))),
        Some(BackendMessage::ReadyForQuery(body)) => {
            Ok(Some(Message::ReadyForQuery(body.status())))
        }
        Some(BackendMessage::RowDescription(body)) => Ok(Some(Message::RowDescription(body))),
        Some(BackendMessage::DataRow(body)) => Ok(Some(Message::DataRow(body))),
        Some(BackendMessage::CommandComplete(body)) => Ok(Some(Message::CommandComplete(body))),
        Some(BackendMessage::ParseComplete) => Ok(Some(Message::ParseComplete)),
        Some(BackendMessage::BindComplete) => Ok(Some(Message::BindComplete)),
        Some(BackendMessage::ParameterDescription(body)) => {
            Ok(Some(Message::ParameterDescription(body)))
        }
        Some(BackendMessage::NoData) => Ok(Some(Message::NoData)),
        Some(BackendMessage::EmptyQueryResponse) => Ok(Some(Message::EmptyQueryResponse)),
        Some(BackendMessage::PortalSuspended) => Ok(Some(Message::PortalSuspended)),
        Some(BackendMessage::CopyInResponse(_)) => Ok(Some(Message::CopyInResponse)),
        Some(BackendMessage::CopyOutResponse(_)) => Ok(Some(Message::CopyOutResponse)),
        Some(BackendMessage::CopyData(body)) => Ok(Some(Message::CopyData(body.data().to_vec()))),
        Some(BackendMessage::CopyDone) => Ok(Some(Message::CopyDone)),
        Some(BackendMessage::ErrorResponse(body)) => Ok(Some(Message::ErrorResponse(body))),
        Some(BackendMessage::NoticeResponse(body)) => Ok(Some(Message::NoticeResponse(body))),
        Some(BackendMessage::NotificationResponse(body)) => {
            Ok(Some(Message::NotificationResponse(
                body.process_id(),
                body.channel()?.to_string(),
                body.message()?.to_string(),
            )))
        }
        Some(_) => Ok(Some(Message::Unknown(header.tag()))),
        None => Ok(None),
    }
}

/// Write an SSLRequest message.
pub fn ssl_request(buf: &mut BytesMut) {
    postgres_protocol::message::frontend::ssl_request(buf);
}

/// Write a StartupMessage with the given key/value parameters.
pub fn startup_message(parameters: &[(&str, &str)], buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::startup_message(parameters.iter().copied(), buf)
}

/// Write a PasswordMessage (cleartext or pre-hashed).
pub fn password_message(password: &[u8], buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::password_message(password, buf)
}

/// Write a SASLInitialResponse message.
pub fn sasl_initial_response(
    mechanism: &str,
    data: &[u8],
    buf: &mut BytesMut,
) -> std::io::Result<()> {
    postgres_protocol::message::frontend::sasl_initial_response(mechanism, data, buf)
}

/// Write a SASLResponse message.
pub fn sasl_response(data: &[u8], buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::sasl_response(data, buf)
}

/// Write a simple Query message.
pub fn query(query: &str, buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::query(query, buf)
}

/// Write a Parse message for a prepared statement.
pub fn parse(
    name: &str,
    query: &str,
    param_types: impl Iterator<Item = u32>,
    buf: &mut BytesMut,
) -> std::io::Result<()> {
    postgres_protocol::message::frontend::parse(name, query, param_types, buf)
}

/// Write a Bind message.
///
/// `serializer` writes each value's payload; the Bind framing (length
/// prefixes) is added by `postgres_protocol` itself.
#[allow(clippy::too_many_arguments)]
pub fn bind<I, J, F, T, K>(
    portal: &str,
    statement: &str,
    param_formats: I,
    values: J,
    serializer: F,
    result_formats: K,
    buf: &mut BytesMut,
) -> std::io::Result<()>
where
    I: IntoIterator<Item = i16>,
    J: IntoIterator<Item = T>,
    F: FnMut(
        T,
        &mut BytesMut,
    ) -> Result<crate::types::IsNull, Box<dyn std::error::Error + Sync + Send>>,
    K: IntoIterator<Item = i16>,
{
    let mut serializer = serializer;
    postgres_protocol::message::frontend::bind(
        portal,
        statement,
        param_formats,
        values,
        |value, buf| {
            serializer(value, buf).map(|is_null| match is_null {
                crate::types::IsNull::Yes => postgres_protocol::IsNull::Yes,
                crate::types::IsNull::No => postgres_protocol::IsNull::No,
            })
        },
        result_formats,
        buf,
    )
    .map_err(|e| match e {
        BindError::Conversion(e) => {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, e.to_string())
        }
        BindError::Serialization(e) => e,
    })
}

/// Write a Describe message (`variant` is `b'S'` for a statement, `b'P'` for a portal).
pub fn describe(variant: u8, name: &str, buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::describe(variant, name, buf)
}

/// Write an Execute message for a portal.
pub fn execute(portal: &str, max_rows: i32, buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::execute(portal, max_rows, buf)
}

/// Write a Close message (`variant` is `b'S'` for a statement, `b'P'` for a portal).
pub fn close(variant: u8, name: &str, buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::close(variant, name, buf)
}

/// Write a Sync message.
pub fn sync(buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::sync(buf);
    Ok(())
}

/// Write a Flush message.
pub fn flush(buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::flush(buf);
    Ok(())
}

/// Write a Terminate message.
pub fn terminate(buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::terminate(buf);
    Ok(())
}

/// Write a CopyDone message.
pub fn copy_done(buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::copy_done(buf);
    Ok(())
}

/// Write a CopyFail message.
pub fn copy_fail(message: &str, buf: &mut BytesMut) -> std::io::Result<()> {
    postgres_protocol::message::frontend::copy_fail(message, buf)
}

impl From<Format> for i16 {
    fn from(f: Format) -> i16 {
        match f {
            Format::Text => 0,
            Format::Binary => 1,
        }
    }
}
