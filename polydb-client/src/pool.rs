//! Deadpool-based connection pool.

use deadpool::managed::{Manager, Metrics, RecycleError, RecycleResult};

use crate::client::Client;
use crate::config::Config;
use crate::error::{Error, Result};

/// Pool manager that creates and recycles [`Client`] connections.
#[derive(Debug)]
pub struct ClientManager {
    config: Config,
}

impl ClientManager {
    /// Create a manager for the given configuration.
    pub fn new(config: Config) -> Self {
        Self { config }
    }
}

impl Manager for ClientManager {
    type Type = Client;
    type Error = Error;

    async fn create(&self) -> Result<Client> {
        // Retry transient connection failures (e.g. a server still starting).
        crate::util::retry(
            || Client::connect(self.config.clone()),
            3,
            std::time::Duration::from_millis(100),
        )
        .await
    }

    async fn recycle(&self, client: &mut Client, _metrics: &Metrics) -> RecycleResult<Error> {
        // Verify the connection is still alive before handing it out; a
        // dead connection is discarded and replaced by `create`.
        client
            .execute("SELECT 1", &[])
            .await
            .map_err(RecycleError::Backend)?;
        Ok(())
    }
}

/// A deadpool pool of [`Client`] connections.
pub type Pool = deadpool::managed::Pool<ClientManager>;

/// A pooled client connection; dereferences to [`Client`].
pub type PooledClient = deadpool::managed::Object<ClientManager>;

/// Builder for a [`Pool`].
pub type PoolBuilder = deadpool::managed::PoolBuilder<ClientManager>;

/// Errors that can occur while building a [`Pool`].
pub type BuildError = deadpool::managed::BuildError;

/// Errors that can occur while getting a connection from a [`Pool`].
pub type PoolError = deadpool::managed::PoolError<Error>;

impl Client {
    /// Get a connection from a pool.
    // deadpool's PoolError embeds our Error by value; the size is inherent to
    // the deadpool API shape, not something this crate can shrink locally.
    #[allow(clippy::result_large_err)]
    pub async fn get(pool: &Pool) -> std::result::Result<PooledClient, PoolError> {
        pool.get().await
    }
}
