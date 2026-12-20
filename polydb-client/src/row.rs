//! Row and column types.

use std::sync::Arc;

use bytes::Bytes;

use crate::error::{Error, Result};
use crate::types::{FromSql, Oid, Type};

/// A single result row.
#[derive(Debug, Clone)]
pub struct Row {
    columns: Arc<Vec<Column>>,
    values: Vec<Option<Bytes>>,
}

impl Row {
    /// Build a row from column metadata and raw values (`None` = SQL NULL).
    pub fn new(columns: Arc<Vec<Column>>, values: Vec<Option<Bytes>>) -> Self {
        Self { columns, values }
    }

    /// Number of columns.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether the row has no columns.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// Column metadata.
    pub fn columns(&self) -> &[Column] {
        &self.columns
    }

    /// Get a value by column index or name. Errors on NULL or a missing
    /// column.
    pub fn get<T: FromSql, I: RowIndex>(&self, idx: I) -> Result<T> {
        let i = idx.index(self)?;
        let col = &self.columns[i];
        let raw = self.values.get(i).and_then(|v| v.as_deref());
        T::from_sql(Type::text(col.type_oid), raw)
    }

    /// Get a value by column index or name, returning `None` for SQL NULL.
    pub fn try_get<T: FromSql, I: RowIndex>(&self, idx: I) -> Result<Option<T>> {
        let i = idx.index(self)?;
        let col = &self.columns[i];
        let raw = self.values.get(i).and_then(|v| v.as_deref());
        Option::<T>::from_sql(Type::text(col.type_oid), raw)
    }

    /// The index of the column with the given name, if present.
    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// Get a value by column name. Errors on NULL or a missing column.
    pub fn get_by_name<T: FromSql>(&self, name: &str) -> Result<T> {
        let idx = self
            .column_index(name)
            .ok_or_else(|| Error::ColumnNotFound(name.to_string()))?;
        self.get(idx)
    }
}

/// Metadata for a result column.
#[derive(Debug, Clone)]
pub struct Column {
    /// Column name as reported by the server.
    pub name: String,
    /// PostgreSQL type OID of the column.
    pub type_oid: Oid,
}

/// A row returned by the simple query protocol (no typed metadata).
#[derive(Debug, Clone)]
pub struct SimpleQueryRow {
    /// Raw column values; `None` for SQL NULL.
    pub values: Vec<Option<Bytes>>,
}

/// Trait for types that can be constructed from a [`Row`].
///
/// Derive this with `#[derive(polydb_client::FromRow)]`.
pub trait FromRow: Sized {
    /// Build `Self` from a result row.
    fn from_row(row: &Row) -> Result<Self>;
}

/// A column selector for [`Row::get`] / [`Row::try_get`]: a `usize` index or
/// a column name (`&str` / `String`), mirroring tokio-postgres.
pub trait RowIndex {
    /// Resolve this selector to a column index in `row`.
    fn index(&self, row: &Row) -> Result<usize>;
}

impl RowIndex for usize {
    fn index(&self, row: &Row) -> Result<usize> {
        if *self < row.len() {
            Ok(*self)
        } else {
            Err(Error::ColumnNotFound(format!("index {self}")))
        }
    }
}

impl RowIndex for &str {
    fn index(&self, row: &Row) -> Result<usize> {
        row.column_index(self)
            .ok_or_else(|| Error::ColumnNotFound((*self).to_string()))
    }
}

impl RowIndex for String {
    fn index(&self, row: &Row) -> Result<usize> {
        self.as_str().index(row)
    }
}
