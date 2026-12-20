//! Small utilities: retry logic for transient connection failures.

use std::time::Duration;

/// Retry `op` up to `max_attempts` times, sleeping `delay` between attempts.
/// Returns the first successful result or the last error.
pub(crate) async fn retry<F, Fut, T, E>(
    mut op: F,
    max_attempts: u32,
    delay: Duration,
) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    let mut last_err = None;
    for attempt in 0..max_attempts {
        match op().await {
            Ok(value) => return Ok(value),
            Err(e) => {
                last_err = Some(e);
                if attempt + 1 < max_attempts {
                    tokio::time::sleep(delay).await;
                }
            }
        }
    }
    Err(last_err.expect("max_attempts must be >= 1"))
}
