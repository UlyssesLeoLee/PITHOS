//! PolyDB V1: deterministic, dependency-free foundation for a multi-model plugin database.
//! This is a research baseline, not a production-grade transactional database.
pub mod backup_codec;
pub mod cluster;
pub mod error;
pub mod kms;
pub mod manifest;
pub mod model;
pub mod object_store;
pub mod pg_crypto;
pub mod pg_gateway;
pub mod process;
pub mod registry;
pub mod rolling_upgrade;
pub mod store;
pub mod wire;

pub use error::{DbError, Result};
pub use manifest::PluginManifest;
pub use model::{Command, DataModel, Descriptor, Engine, Response};
pub use process::ProcessEngine;
pub use registry::PluginManager;
pub use store::WalEngine;
