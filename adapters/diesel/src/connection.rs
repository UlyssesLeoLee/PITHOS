//! PolyDB Connection Implementation
//!
//! Implements Diesel's `Connection` trait using polydb-client.

use diesel::connection::{
    Connection, LoadConnection, SimpleConnection, TransactionManager, TransactionManagerStatus,
    ConnectionSealed,
};
use diesel::result::{ConnectionResult, QueryResult, Error as DieselError};
use diesel::query_builder::QueryFragment;
use diesel::sql_types::HasSqlType;
use diesel::backend::Backend;
use diesel::deserialize::Queryable;
use diesel::serialize::ToSql;

use crate::backend::PolydbBackend;
use crate::query_builder::PolydbQueryBuilder;
use polydb_client::{Client, Config, Row, Statement, Transaction as ClientTransaction, CopyIn, CopyOut};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// PolydbConnection wraps polydb-client for Diesel
pub struct PolydbConnection {
    client: Arc<Mutex<Client>>,
    transaction_depth: u32,
    transaction_status: TransactionManagerStatus,
}

impl PolydbConnection {
    /// Create a new connection from a connection string
    pub fn establish(database_url: &str) -> ConnectionResult<Self> {
        let config = Config::from_str(database_url)
            .map_err(|e| DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new(e.to_string()),
            ))?;
        
        let client = Client::connect(config)
            .map_err(|e| DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new(e.to_string()),
            ))?;
        
        Ok(Self {
            client: Arc::new(Mutex::new(client)),
            transaction_depth: 0,
            transaction_status: TransactionManagerStatus::NotInTransaction,
        })
    }
    
    /// Get the inner client for direct access
    pub fn client(&self) -> Arc<Mutex<Client>> {
        self.client.clone()
    }
    
    /// Execute a raw SQL query
    pub fn execute_raw(&self, sql: &str) -> QueryResult<usize> {
        let mut client = self.client.lock().unwrap();
        client.execute(sql, &[])
            .map_err(|e| DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new(e.to_string()),
            ))
    }
    
    /// Execute a query and return rows
    pub fn query_raw<T>(&self, sql: &str) -> QueryResult<Vec<T>>
    where
        T: Queryable<(), PolydbBackend>,
    {
        let mut client = self.client.lock().unwrap();
        let rows = client.query(sql, &[])
            .map_err(|e| DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new(e.to_string()),
            ))?;
        
        rows.iter()
            .map(|row| T::build(PolydbRowWrapper(row)))
            .collect()
    }
    
    /// Prepare a statement
    pub fn prepare(&self, sql: &str) -> QueryResult<Statement> {
        let mut client = self.client.lock().unwrap();
        client.prepare(sql)
            .map_err(|e| DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new(e.to_string()),
            ))
    }
    
    /// Begin a transaction
    pub fn begin_transaction(&mut self) -> QueryResult<()> {
        if self.transaction_depth == 0 {
            self.execute_raw("BEGIN")?;
            self.transaction_status = TransactionManagerStatus::InTransaction;
        }
        self.transaction_depth += 1;
        Ok(())
    }
    
    /// Commit a transaction
    pub fn commit_transaction(&mut self) -> QueryResult<()> {
        if self.transaction_depth == 0 {
            return Err(DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new("Not in a transaction".to_string()),
            ));
        }
        
        self.transaction_depth -= 1;
        if self.transaction_depth == 0 {
            self.execute_raw("COMMIT")?;
            self.transaction_status = TransactionManagerStatus::NotInTransaction;
        }
        Ok(())
    }
    
    /// Rollback a transaction
    pub fn rollback_transaction(&mut self) -> QueryResult<()> {
        if self.transaction_depth == 0 {
            return Err(DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new("Not in a transaction".to_string()),
            ));
        }
        
        self.transaction_depth -= 1;
        if self.transaction_depth == 0 {
            self.execute_raw("ROLLBACK")?;
            self.transaction_status = TransactionManagerStatus::NotInTransaction;
        }
        Ok(())
    }
    
    /// Execute COPY FROM stdin
    pub fn copy_in(&self, sql: &str) -> QueryResult<CopyIn> {
        let mut client = self.client.lock().unwrap();
        client.copy_in(sql)
            .map_err(|e| DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new(e.to_string()),
            ))
    }
    
    /// Execute COPY TO stdout
    pub fn copy_out(&self, sql: &str) -> QueryResult<CopyOut> {
        let mut client = self.client.lock().unwrap();
        client.copy_out(sql)
            .map_err(|e| DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new(e.to_string()),
            ))
    }
}

// Wrapper to make polydb-client Row compatible with Diesel's Queryable
struct PolydbRowWrapper<'a>(&'a Row);

impl<'a> diesel::row::Row<'a, PolydbBackend> for PolydbRowWrapper<'a> {
    type Field = PolydbFieldWrapper<'a>;
    
    fn get(&self, index: usize) -> Option<Self::Field> {
        self.0.get(index).map(PolydbFieldWrapper)
    }
    
    fn field_count(&self) -> usize {
        self.0.len()
    }
}

struct PolydbFieldWrapper<'a>(&'a polydb_client::Field);

impl<'a, 'b> diesel::row::Field<'a, 'b, PolydbBackend> for PolydbFieldWrapper<'a> {
    fn field_name(&self) -> Option<&str> {
        self.0.name()
    }
    
    fn is_null(&self) -> bool {
        self.0.is_null()
    }
    
    fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

impl Connection for PolydbConnection {
    type Backend = PolydbBackend;
    type TransactionManager = PolydbTransactionManager;
    
    fn establish(database_url: &str) -> ConnectionResult<Self> {
        Self::establish(database_url)
    }
    
    fn execute(&self, query: &str) -> QueryResult<usize> {
        self.execute_raw(query)
    }
    
    fn execute_returning_count<T>(&self, source: &T) -> QueryResult<usize>
    where
        T: QueryFragment<PolydbBackend> + QueryId,
    {
        let mut query_builder = PolydbQueryBuilder::new();
        source.to_sql(&mut query_builder, &PolydbBackend)?;
        let sql = query_builder.finish().to_string();
        self.execute_raw(&sql)
    }
    
    fn transaction_state(&mut self) -> &mut TransactionManagerStatus {
        &mut self.transaction_status
    }
    
    fn instrumentation(&self) -> &dyn diesel::connection::Instrumentation {
        // Return a no-op instrumentation
        static NOOP: NoopInstrumentation = NoopInstrumentation;
        &NOOP
    }
    
    fn set_instrumentation(&mut self, _: Box<dyn diesel::connection::Instrumentation>) {
        // Not supported
    }
}

impl SimpleConnection for PolydbConnection {
    fn batch_execute(&mut self, query: &str) -> QueryResult<()> {
        self.execute_raw(query).map(|_| ())
    }
}

impl LoadConnection for PolydbConnection {
    type Cursor<'conn, 'query> = PolydbCursor<'conn, 'query>;
    type Row<'conn, 'query> = PolydbRowWrapper<'query>;
    
    fn load<'conn, 'query, T>(
        &'conn mut self,
        source: &'query T,
    ) -> QueryResult<Self::Cursor<'conn, 'query>>
    where
        T: QueryFragment<PolydbBackend> + QueryId,
    {
        let mut query_builder = PolydbQueryBuilder::new();
        source.to_sql(&mut query_builder, &PolydbBackend)?;
        let sql = query_builder.finish().to_string();
        
        let mut client = self.client.lock().unwrap();
        let rows = client.query(&sql, &[])
            .map_err(|e| DieselError::DatabaseError(
                DieselError::DatabaseErrorKind::UnableToSendCommand,
                Box::new(e.to_string()),
            ))?;
        
        Ok(PolydbCursor {
            rows,
            current: 0,
        })
    }
}

/// Cursor for iterating query results
pub struct PolydbCursor<'conn, 'query> {
    rows: Vec<Row>,
    current: usize,
}

impl<'conn, 'query> diesel::connection::LoadConnection<'conn, 'query> for PolydbCursor<'conn, 'query> {
    type Row = PolydbRowWrapper<'query>;
    
    fn next(&mut self) -> QueryResult<Option<Self::Row>> {
        if self.current < self.rows.len() {
            let row = PolydbRowWrapper(&self.rows[self.current]);
            self.current += 1;
            Ok(Some(row))
        } else {
            Ok(None)
        }
    }
}

/// Transaction manager for PolydbConnection
pub struct PolydbTransactionManager;

impl TransactionManager for PolydbTransactionManager {
    type Connection = PolydbConnection;
    
    fn begin_transaction(conn: &mut Self::Connection) -> QueryResult<()> {
        conn.begin_transaction()
    }
    
    fn commit_transaction(conn: &mut Self::Connection) -> QueryResult<()> {
        conn.commit_transaction()
    }
    
    fn rollback_transaction(conn: &mut Self::Connection) -> QueryResult<()> {
        conn.rollback_transaction()
    }
    
    fn get_transaction_manager_status(conn: &Self::Connection) -> TransactionManagerStatus {
        conn.transaction_status
    }
}

/// No-op instrumentation
struct NoopInstrumentation;

impl diesel::connection::Instrumentation for NoopInstrumentation {
    fn on_connection_event(&self, _: diesel::connection::ConnectionEvent) {}
    fn on_query_event(&self, _: diesel::connection::QueryEvent) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_connection_establish() {
        // Requires running PolyDB instance
        // let conn = PolydbConnection::establish("polydb://user:pass@localhost:5432/testdb");
        // assert!(conn.is_ok());
    }
}