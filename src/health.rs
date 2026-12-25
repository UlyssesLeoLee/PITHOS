//! P5.8: Readiness probe (`/readyz`) reflecting version readiness.
//!
//! A node only accepts traffic once its upgrade step completed and the
//! cluster is healthy. The response body is JSON:
//! `{"version":"1.1.0","status":"ready","compatible_with":["1.0.0","1.1.0"]}`
//! rendered without dependencies (all fields are numeric versions or fixed
//! tokens, so no escaping is required).

use crate::rolling_upgrade::Version;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadyStatus {
    /// Upgrade still in flight; do not route new traffic here.
    Upgrading,
    /// Upgrade complete and healthy; safe to route traffic.
    Ready,
    /// Unhealthy regardless of upgrade progress.
    NotReady,
}

impl ReadyStatus {
    pub fn token(self) -> &'static str {
        match self {
            Self::Upgrading => "upgrading",
            Self::Ready => "ready",
            Self::NotReady => "not-ready",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Readiness {
    pub version: Version,
    pub status: ReadyStatus,
    pub compatible_with: Vec<Version>,
}

impl Readiness {
    pub fn to_json(&self) -> String {
        let compat: Vec<String> = self
            .compatible_with
            .iter()
            .map(|v| format!("\"{v}\""))
            .collect();
        format!(
            "{{\"version\":\"{}\",\"status\":\"{}\",\"compatible_with\":[{}]}}",
            self.version,
            self.status.token(),
            compat.join(",")
        )
    }
}

/// Evaluate readiness from upgrade progress and cluster health.
pub fn readyz(
    version: Version,
    upgrade_complete: bool,
    healthy: bool,
    compatible_with: Vec<Version>,
) -> Readiness {
    let status = if !healthy {
        ReadyStatus::NotReady
    } else if !upgrade_complete {
        ReadyStatus::Upgrading
    } else {
        ReadyStatus::Ready
    };
    Readiness {
        version,
        status,
        compatible_with,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(minor: u16) -> Version {
        Version {
            major: 1,
            minor,
            patch: 0,
        }
    }

    #[test]
    fn not_ready_until_upgrade_completes() {
        let r = readyz(v(1), false, true, vec![v(0), v(1)]);
        assert_eq!(r.status, ReadyStatus::Upgrading);
        let r = readyz(v(1), true, true, vec![v(0), v(1)]);
        assert_eq!(r.status, ReadyStatus::Ready);
        let r = readyz(v(1), true, false, vec![v(0)]);
        assert_eq!(r.status, ReadyStatus::NotReady);
    }

    #[test]
    fn json_body_matches_contract() {
        let r = readyz(v(1), true, true, vec![v(0), v(1)]);
        assert_eq!(
            r.to_json(),
            "{\"version\":\"1.1.0\",\"status\":\"ready\",\"compatible_with\":[\"1.0.0\",\"1.1.0\"]}"
        );
        let empty = readyz(v(0), false, true, vec![]);
        assert_eq!(
            empty.to_json(),
            "{\"version\":\"1.0.0\",\"status\":\"upgrading\",\"compatible_with\":[]}"
        );
    }
}
