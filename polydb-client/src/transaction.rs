//! Transaction support.

use crate::client::Client;
use crate::error::{Error, Result};
use crate::types::ToSql;

/// A database transaction.
///
/// If dropped without [`commit`](Transaction::commit) or
/// [`rollback`](Transaction::rollback), the client is marked so its next
/// operation issues a ROLLBACK first — a pooled connection is never reused
/// with the transaction still open.
pub struct Transaction<'a> {
    client: &'a mut Client,
    closed: bool,
}

impl<'a> Transaction<'a> {
    pub(crate) async fn new(client: &'a mut Client) -> Result<Self> {
        {
            let conn = client.connection_mut()?;
            conn.simple_query("BEGIN").await?;
        }
        Ok(Self {
            client,
            closed: false,
        })
    }

    /// Execute a statement inside the transaction.
    pub async fn execute(&mut self, sql: &str, params: &[&dyn ToSql]) -> Result<u64> {
        let params_ref: Vec<&dyn ToSql> = params.to_vec();
        self.client.execute(sql, &params_ref).await
    }

    /// Query inside the transaction.
    pub async fn query(
        &mut self,
        sql: &str,
        params: &[&dyn ToSql],
    ) -> Result<Vec<crate::row::Row>> {
        let params_ref: Vec<&dyn ToSql> = params.to_vec();
        self.client.query(sql, &params_ref).await
    }

    /// Commit the transaction.
    pub async fn commit(mut self) -> Result<()> {
        {
            let conn = self
                .client
                .connection_as_mut()
                .as_mut()
                .ok_or_else(|| Error::Protocol("not connected".into()))?;
            conn.simple_query("COMMIT").await?;
        }
        self.closed = true;
        Ok(())
    }

    /// Roll back the transaction.
    pub async fn rollback(mut self) -> Result<()> {
        {
            let conn = self
                .client
                .connection_as_mut()
                .as_mut()
                .ok_or_else(|| Error::Protocol("not connected".into()))?;
            conn.simple_query("ROLLBACK").await?;
        }
        self.closed = true;
        Ok(())
    }
}

impl<'a> Drop for Transaction<'a> {
    fn drop(&mut self) {
        if !self.closed {
            // Cannot run async ROLLBACK from Drop; flag the client so the
            // next operation rolls back before touching the connection.
            self.client.rollback_pending = true;
        }
    }
}

impl Client {
    pub(crate) fn connection_as_mut(&mut self) -> &mut Option<crate::connection::Connection> {
        &mut self.connection
    }
}
