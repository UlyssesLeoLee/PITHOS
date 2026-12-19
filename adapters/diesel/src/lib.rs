//! PolyDB Diesel Backend
//!
//! Diesel ORM backend implementation for PolyDB database.
//! Provides PostgreSQL-compatible SQL generation and type mapping.

pub mod backend;
pub mod connection;
pub mod query_builder;
pub mod types;
pub mod expression_methods;
pub mod migration;

// Re-export main types
pub use backend::PolydbBackend;
pub use connection::PolydbConnection;
pub use query_builder::PolydbQueryBuilder;
pub use types::*;
pub use migration::*;

/// Prelude for convenient imports
pub mod prelude {
    pub use crate::PolydbBackend;
    pub use crate::PolydbConnection;
    pub use crate::PolydbQueryBuilder;
    pub use crate::types::*;
    pub use diesel::prelude::*;
}