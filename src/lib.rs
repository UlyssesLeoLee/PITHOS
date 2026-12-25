//! PolyDB V1: deterministic, dependency-free foundation for a multi-model plugin database.
//! This is a research baseline, not a production-grade transactional database.
pub mod catalog;
pub mod cluster;
pub mod error;
pub mod features;
pub mod health;
pub mod kms;
pub mod manifest;
pub mod migration;
pub mod model;
pub mod object_store;
pub mod pg_crypto;
pub mod pg_gateway;
pub mod process;
pub mod registry;
pub mod rolling_upgrade;
pub mod s3;
pub mod store;
pub mod wire;

pub use error::{DbError, Result};
pub use manifest::PluginManifest;
pub use migration::{MigrationConfig, MigrationError, MigrationRunner};
pub use model::{Command, DataModel, Descriptor, Engine, Response};
pub use process::{AsyncProcessEngine, ProcessEngine};
pub use registry::{GenerationRegistry, PluginManager};
pub use rolling_upgrade::{RollingUpgrade, UpgradeStrategy, Version};
pub use store::WalEngine;
