//! COPY IN / COPY OUT support.

use bytes::{BufMut, BytesMut};

use crate::connection::Connection;
use crate::error::{DbError, Error, Result};
use crate::pg_protocol::{self, Message};

/// A COPY IN operation.
pub struct CopyIn<'a> {
    conn: &'a mut Connection,
}

impl<'a> CopyIn<'a> {
    pub(crate) async fn new(conn: &'a mut Connection, sql: &str) -> Result<Self> {
        conn.send(|buf| pg_protocol::query(sql, buf)).await?;
        loop {
            match conn.receive().await? {
                Some(Message::CopyInResponse) => return Ok(Self { conn }),
                Some(Message::ErrorResponse(body)) => {
                    return Err(Error::DbError(DbError::from(body)));
                }
                Some(Message::ReadyForQuery(_)) => {
                    return Err(Error::Protocol(
                        "expected CopyInResponse, got ReadyForQuery".into(),
                    ));
                }
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during COPY IN".into(),
                    ))
                }
            }
        }
    }

    /// Write a chunk of COPY data.
    pub async fn write(&mut self, data: &[u8]) -> Result<()> {
        let mut buf = BytesMut::new();
        buf.put_u8(b'd');
        let len_pos = buf.len();
        buf.put_i32(0);
        buf.extend_from_slice(data);
        // The length field covers itself plus the payload.
        let len = (buf.len() - len_pos) as i32;
        buf[len_pos..len_pos + 4].copy_from_slice(&len.to_be_bytes());
        self.conn
            .send(|out| {
                out.extend_from_slice(&buf);
                Ok(())
            })
            .await
    }

    /// Finish the COPY IN operation, waiting for the server's confirmation.
    pub async fn finish(self) -> Result<u64> {
        self.conn.send(pg_protocol::copy_done).await?;
        let mut rows = 0u64;
        let mut error = None;
        loop {
            match self.conn.receive().await? {
                Some(Message::CommandComplete(body)) => {
                    let tag = body.tag().map_err(Error::Io)?;
                    rows = tag
                        .split_whitespace()
                        .last()
                        .and_then(|n| n.parse().ok())
                        .unwrap_or(0);
                }
                Some(Message::ErrorResponse(body)) => {
                    error = Some(Error::DbError(DbError::from(body)));
                }
                Some(Message::ReadyForQuery(_)) => break,
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during COPY finish".into(),
                    ))
                }
            }
        }
        if let Some(err) = error {
            return Err(err);
        }
        Ok(rows)
    }

    /// Abort the COPY IN operation.
    pub async fn abort(self, message: &str) -> Result<()> {
        self.conn
            .send(|buf| pg_protocol::copy_fail(message, buf))
            .await?;
        let mut error = None;
        loop {
            match self.conn.receive().await? {
                Some(Message::ErrorResponse(body)) => {
                    error = Some(Error::DbError(DbError::from(body)));
                }
                Some(Message::ReadyForQuery(_)) => break,
                Some(_) => {}
                None => break,
            }
        }
        match error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

/// A COPY OUT operation.
pub struct CopyOut<'a> {
    conn: &'a mut Connection,
    buffer: BytesMut,
    done: bool,
}

impl<'a> CopyOut<'a> {
    pub(crate) async fn new(conn: &'a mut Connection, sql: &str) -> Result<Self> {
        conn.send(|buf| pg_protocol::query(sql, buf)).await?;
        loop {
            match conn.receive().await? {
                Some(Message::CopyOutResponse) => {
                    return Ok(Self {
                        conn,
                        buffer: BytesMut::new(),
                        done: false,
                    });
                }
                Some(Message::ErrorResponse(body)) => {
                    return Err(Error::DbError(DbError::from(body)));
                }
                Some(Message::ReadyForQuery(_)) => {
                    return Err(Error::Protocol(
                        "expected CopyOutResponse, got ReadyForQuery".into(),
                    ));
                }
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during COPY OUT".into(),
                    ))
                }
            }
        }
    }

    /// Read the next chunk of COPY data; returns 0 once the COPY is fully
    /// drained (including the trailing CommandComplete/ReadyForQuery).
    pub async fn read(&mut self, out: &mut [u8]) -> Result<usize> {
        loop {
            if !self.buffer.is_empty() {
                let n = self.buffer.len().min(out.len());
                out[..n].copy_from_slice(&self.buffer[..n]);
                let _ = self.buffer.split_to(n);
                return Ok(n);
            }
            if self.done {
                return Ok(0);
            }
            match self.conn.receive().await? {
                Some(Message::CopyData(data)) => {
                    self.buffer.extend_from_slice(&data);
                }
                Some(Message::CopyDone) => {
                    // CommandComplete and ReadyForQuery still follow.
                }
                Some(Message::CommandComplete(_)) => {}
                Some(Message::ReadyForQuery(_)) => {
                    self.done = true;
                    return Ok(0);
                }
                Some(Message::ErrorResponse(body)) => {
                    let err = Error::DbError(DbError::from(body));
                    // Drain until ReadyForQuery so the connection stays usable.
                    loop {
                        match self.conn.receive().await? {
                            Some(Message::ReadyForQuery(_)) => return Err(err),
                            Some(_) => {}
                            None => return Err(err),
                        }
                    }
                }
                Some(_) => {}
                None => {
                    return Err(Error::Protocol(
                        "unexpected end of stream during COPY OUT".into(),
                    ))
                }
            }
        }
    }
}
