//! P5.8: Catalog schema versioning and the version compatibility matrix.
//!
//! The catalog tracks which version every cluster node runs and answers
//! whether two versions can interoperate. Compatibility is directional:
//! `compatibility(node, cluster)` describes what a node on `node` may do
//! inside a cluster whose baseline is `cluster`.
//!
//! Rules (expand/contract, backward-compatible migrations only):
//! - same major+minor (patch may differ): `Full` — patches are bugfix-only.
//! - node one minor BEHIND the cluster: `ReadOnly` — the old binary reads
//!   dual-written old-format data but must not write; drain/upgrade it.
//! - node one minor AHEAD of the cluster: `WriteOnly` — the new binary must
//!   dual-write so old peers keep reading; new-format-only reads are not
//!   served cluster-wide until promotion.
//! - different major, or a minor gap > 1: `Incompatible` — upgrades must be
//!   stepwise (vN -> vN+1), never skip a minor or cross a major in place.

use crate::cluster::NodeId;
use crate::rolling_upgrade::Version;
use crate::{DbError, Result};
use std::collections::BTreeMap;
use std::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compatibility {
    Full,
    ReadOnly,
    WriteOnly,
    Incompatible,
}

impl Compatibility {
    pub fn token(self) -> &'static str {
        match self {
            Self::Full => "full",
            Self::ReadOnly => "read-only",
            Self::WriteOnly => "write-only",
            Self::Incompatible => "incompatible",
        }
    }
    pub fn allows_read(self) -> bool {
        matches!(self, Self::Full | Self::ReadOnly)
    }
    pub fn allows_write(self) -> bool {
        matches!(self, Self::Full | Self::WriteOnly)
    }
}

/// Directional compatibility of `node` inside a cluster baselined at `cluster`.
pub fn compatibility(node: Version, cluster: Version) -> Compatibility {
    if node.major != cluster.major {
        return Compatibility::Incompatible;
    }
    if node.minor == cluster.minor {
        return Compatibility::Full;
    }
    if cluster.minor > node.minor {
        if cluster.minor - node.minor == 1 {
            Compatibility::ReadOnly
        } else {
            Compatibility::Incompatible
        }
    } else if node.minor - cluster.minor == 1 {
        Compatibility::WriteOnly
    } else {
        Compatibility::Incompatible
    }
}

/// Whether an in-place upgrade `from -> to` is allowed during a rolling
/// upgrade: same major, never downgrade, at most one minor step.
pub fn is_stepwise_upgrade(from: Version, to: Version) -> bool {
    from.major == to.major && to.minor >= from.minor && to.minor - from.minor <= 1
}

/// Schema migrations during an upgrade must be backward-compatible:
/// additive only (new schema version >= old), never a downgrade.
pub fn validate_migration(from_schema: u32, to_schema: u32) -> Result<()> {
    if to_schema < from_schema {
        return Err(DbError::Incompatible(format!(
            "schema downgrade {from_schema} -> {to_schema} is not backward-compatible"
        )));
    }
    Ok(())
}

/// Tracks node versions and the compatibility status of the cluster.
pub struct Catalog {
    schema_version: u32,
    nodes: RwLock<BTreeMap<NodeId, Version>>,
}

impl Catalog {
    pub fn new(schema_version: u32) -> Self {
        Self {
            schema_version,
            nodes: RwLock::new(BTreeMap::new()),
        }
    }

    pub fn schema_version(&self) -> u32 {
        self.schema_version
    }

    /// Record (or refresh) the version a node runs.
    pub fn record_node(&self, id: NodeId, version: Version) -> Result<()> {
        self.nodes
            .write()
            .map_err(|_| DbError::Plugin("catalog lock poisoned".into()))?
            .insert(id, version);
        Ok(())
    }

    pub fn node_version(&self, id: &NodeId) -> Option<Version> {
        self.nodes.read().ok()?.get(id).copied()
    }

    pub fn node_versions(&self) -> BTreeMap<NodeId, Version> {
        self.nodes.read().map(|n| n.clone()).unwrap_or_default()
    }

    /// Per-node compatibility against the cluster baseline version.
    pub fn status(&self, baseline: Version) -> BTreeMap<NodeId, Compatibility> {
        self.node_versions()
            .into_iter()
            .map(|(id, v)| (id, compatibility(v, baseline)))
            .collect()
    }

    /// Pairwise compatibility matrix across the distinct registered versions.
    pub fn compatibility_matrix(&self) -> BTreeMap<(Version, Version), Compatibility> {
        let versions: Vec<Version> = {
            let mut vs: Vec<Version> = self.node_versions().into_values().collect();
            vs.sort();
            vs.dedup();
            vs
        };
        let mut matrix = BTreeMap::new();
        for &a in &versions {
            for &b in &versions {
                matrix.insert((a, b), compatibility(a, b));
            }
        }
        matrix
    }

    /// Mixed-version coexistence check: every registered node must be able to
    /// interoperate with the baseline (no `Incompatible` members).
    pub fn mixed_version_ok(&self, baseline: Version) -> bool {
        self.status(baseline)
            .values()
            .all(|c| *c != Compatibility::Incompatible)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(major: u16, minor: u16, patch: u16) -> Version {
        Version {
            major,
            minor,
            patch,
        }
    }

    #[test]
    fn identical_and_patch_only_versions_are_full() {
        assert_eq!(compatibility(v(1, 0, 0), v(1, 0, 0)), Compatibility::Full);
        assert_eq!(compatibility(v(1, 0, 3), v(1, 0, 9)), Compatibility::Full);
    }

    #[test]
    fn one_minor_behind_is_read_only() {
        assert_eq!(
            compatibility(v(1, 0, 0), v(1, 1, 0)),
            Compatibility::ReadOnly
        );
        assert!(compatibility(v(1, 0, 0), v(1, 1, 0)).allows_read());
        assert!(!compatibility(v(1, 0, 0), v(1, 1, 0)).allows_write());
    }

    #[test]
    fn one_minor_ahead_is_write_only() {
        assert_eq!(
            compatibility(v(1, 1, 0), v(1, 0, 0)),
            Compatibility::WriteOnly
        );
        assert!(compatibility(v(1, 1, 0), v(1, 0, 0)).allows_write());
        assert!(!compatibility(v(1, 1, 0), v(1, 0, 0)).allows_read());
    }

    #[test]
    fn major_cross_and_minor_skips_are_incompatible() {
        assert_eq!(
            compatibility(v(2, 0, 0), v(1, 0, 0)),
            Compatibility::Incompatible
        );
        assert_eq!(
            compatibility(v(1, 2, 0), v(1, 0, 0)),
            Compatibility::Incompatible
        );
        assert_eq!(
            compatibility(v(1, 0, 0), v(1, 2, 0)),
            Compatibility::Incompatible
        );
    }

    #[test]
    fn stepwise_upgrade_rules() {
        assert!(is_stepwise_upgrade(v(1, 0, 0), v(1, 1, 0)));
        assert!(is_stepwise_upgrade(v(1, 1, 0), v(1, 1, 5)));
        assert!(!is_stepwise_upgrade(v(1, 0, 0), v(1, 2, 0)));
        assert!(!is_stepwise_upgrade(v(1, 1, 0), v(1, 0, 0)));
        assert!(!is_stepwise_upgrade(v(1, 0, 0), v(2, 0, 0)));
    }

    #[test]
    fn migrations_are_additive_only() {
        assert!(validate_migration(3, 4).is_ok());
        assert!(validate_migration(4, 4).is_ok());
        assert!(validate_migration(4, 3).is_err());
    }

    #[test]
    fn catalog_tracks_versions_and_matrix() {
        let catalog = Catalog::new(1);
        catalog.record_node(NodeId::new("n1"), v(1, 0, 0)).unwrap();
        catalog.record_node(NodeId::new("n2"), v(1, 1, 0)).unwrap();
        assert_eq!(catalog.node_version(&NodeId::new("n1")), Some(v(1, 0, 0)));
        let status = catalog.status(v(1, 0, 0));
        assert_eq!(status[&NodeId::new("n1")], Compatibility::Full);
        assert_eq!(status[&NodeId::new("n2")], Compatibility::WriteOnly);
        assert!(catalog.mixed_version_ok(v(1, 0, 0)));
        let matrix = catalog.compatibility_matrix();
        assert_eq!(matrix[&(v(1, 0, 0), v(1, 1, 0))], Compatibility::ReadOnly);
        assert_eq!(matrix[&(v(1, 1, 0), v(1, 0, 0))], Compatibility::WriteOnly);
        // An incompatible member breaks coexistence.
        catalog.record_node(NodeId::new("n3"), v(2, 0, 0)).unwrap();
        assert!(!catalog.mixed_version_ok(v(1, 0, 0)));
    }
}
