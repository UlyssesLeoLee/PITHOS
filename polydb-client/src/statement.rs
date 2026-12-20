//! Prepared statement cache entry.

use crate::row::Column;
use crate::types::Oid;

#[derive(Debug, Clone)]
pub(crate) struct Statement {
    name: String,
    #[allow(dead_code)]
    sql: String,
    param_types: Vec<Oid>,
    columns: Vec<Column>,
}

impl Statement {
    pub(crate) fn new(
        name: String,
        sql: String,
        param_types: Vec<Oid>,
        columns: Vec<Column>,
    ) -> Self {
        Self {
            name,
            sql,
            param_types,
            columns,
        }
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn columns(&self) -> &Vec<Column> {
        &self.columns
    }

    #[allow(dead_code)]
    pub(crate) fn param_types(&self) -> &[Oid] {
        &self.param_types
    }

    /// Number of parameters.
    #[allow(dead_code)]
    pub fn num_params(&self) -> usize {
        self.param_types.len()
    }

    /// Number of result columns.
    #[allow(dead_code)]
    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }
}
