//! PolyDB Query Builder
//!
//! Implements Diesel's QueryBuilder for PolyDB SQL generation.

use diesel::query_builder::{QueryBuilder as DieselQueryBuilder, AstPass, QueryFragment};
use diesel::result::QueryResult;
use diesel::backend::Backend;
use diesel::sql_types::HasSqlType;
use crate::backend::PolydbBackend;

/// PolyDB Query Builder
#[derive(Debug, Default)]
pub struct PolydbQueryBuilder {
    sql: String,
    bind_collector: diesel::query_builder::RawBytesBindCollector<PolydbBackend>,
}

impl PolydbQueryBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    
    pub fn finish(self) -> String {
        self.sql
    }
}

impl DieselQueryBuilder for PolydbQueryBuilder {
    type Backend = PolydbBackend;
    type BindCollector = diesel::query_builder::RawBytesBindCollector<PolydbBackend>;
    
    fn push_sql(&mut self, sql: &str) {
        self.sql.push_str(sql);
    }
    
    fn push_identifier(&mut self, identifier: &str) -> QueryResult<()> {
        // Quote identifier if needed (PostgreSQL style)
        if identifier.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
            self.sql.push_str(identifier);
        } else {
            self.sql.push('"');
            self.sql.push_str(&identifier.replace('"', "\"\""));
            self.sql.push('"');
        }
        Ok(())
    }
    
    fn push_bind_param(&mut self) -> QueryResult<()> {
        // PostgreSQL uses $1, $2, etc.
        let param_num = self.bind_collector.binds.len() + 1;
        self.sql.push('$');
        self.sql.push_str(&param_num.to_string());
        Ok(())
    }
    
    fn finish(self) -> String {
        self.sql
    }
}

/// Polydb-specific SQL extensions
impl PolydbQueryBuilder {
    /// Add RETURNING clause for INSERT/UPDATE/DELETE
    pub fn returning(&mut self, columns: &[&str]) -> QueryResult<()> {
        if !columns.is_empty() {
            self.push_sql(" RETURNING ");
            for (i, col) in columns.iter().enumerate() {
                if i > 0 {
                    self.push_sql(", ");
                }
                self.push_identifier(col)?;
            }
        }
        Ok(())
    }
    
    /// Add ON CONFLICT clause for UPSERT
    pub fn on_conflict(&mut self, constraint: Option<&str>, action: OnConflictAction) -> QueryResult<()> {
        self.push_sql(" ON CONFLICT");
        if let Some(constraint) = constraint {
            self.push_sql(" ON CONSTRAINT ")?;
            self.push_identifier(constraint)?;
        }
        match action {
            OnConflictAction::DoNothing => self.push_sql(" DO NOTHING"),
            OnConflictAction::DoUpdate => self.push_sql(" DO UPDATE SET "), // columns follow
        }
        Ok(())
    }
    
    /// Add LIMIT/OFFSET
    pub fn limit_offset(&mut self, limit: Option<u64>, offset: Option<u64>) -> QueryResult<()> {
        if let Some(limit) = limit {
            self.push_sql(" LIMIT ")?;
            self.push_sql(&limit.to_string())?;
        }
        if let Some(offset) = offset {
            self.push_sql(" OFFSET ")?;
            self.push_sql(&offset.to_string())?;
        }
        Ok(())
    }
}

/// ON CONFLICT action
#[derive(Debug, Clone, Copy)]
pub enum OnConflictAction {
    DoNothing,
    DoUpdate,
}

// Extension traits for common Diesel constructs
impl<DB> QueryFragment<DB> for PolydbQueryBuilder
where
    DB: Backend,
{
    fn walk_ast<'b>(&'b self, _pass: AstPass<'b, DB>) -> QueryResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use diesel::query_builder::QueryBuilder;
    
    #[test]
    fn test_basic_query_builder() {
        let mut builder = PolydbQueryBuilder::new();
        builder.push_sql("SELECT * FROM users WHERE id = ");
        builder.push_bind_param().unwrap();
        assert_eq!(builder.finish(), "SELECT * FROM users WHERE id = $1");
    }
    
    #[test]
    fn test_identifier_quoting() {
        let mut builder = PolydbQueryBuilder::new();
        builder.push_identifier("users").unwrap();
        assert_eq!(builder.finish(), "users");
        
        let mut builder = PolydbQueryBuilder::new();
        builder.push_identifier("UserTable").unwrap();
        assert_eq!(builder.finish(), "\"UserTable\"");
        
        let mut builder = PolydbQueryBuilder::new();
        builder.push_identifier("user-table").unwrap();
        assert_eq!(builder.finish(), "\"user-table\"");
    }
    
    #[test]
    fn test_returning_clause() {
        let mut builder = PolydbQueryBuilder::new();
        builder.push_sql("INSERT INTO users (name) VALUES ('test')");
        builder.returning(&["id", "name"]).unwrap();
        assert_eq!(builder.finish(), "INSERT INTO users (name) VALUES ('test') RETURNING id, name");
    }
}