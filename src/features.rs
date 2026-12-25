//! P5.8: Feature flags gating new functionality during a rolling upgrade.
//!
//! Each flag moves through three phases:
//! - `OldOnly`: only the old code path / format is used (pre-upgrade).
//! - `DualWrite`: writes go to BOTH old and new formats so old and new
//!   binaries coexist; reads stay on the old format.
//! - `NewOnly`: the new code path / format is fully promoted.
//!
//! Phases may also move backwards (NewOnly -> DualWrite -> OldOnly) to
//! support instant automated rollback.

use crate::{DbError, Result};
use std::collections::BTreeMap;
use std::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    OldOnly,
    DualWrite,
    NewOnly,
}

impl Phase {
    pub fn token(self) -> &'static str {
        match self {
            Self::OldOnly => "old-only",
            Self::DualWrite => "dual-write",
            Self::NewOnly => "new-only",
        }
    }
}

#[derive(Default)]
pub struct FeatureFlagStore {
    flags: RwLock<BTreeMap<String, Phase>>,
}

impl FeatureFlagStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a flag; it starts in `OldOnly`.
    pub fn register(&self, name: &str) -> Result<()> {
        if name.is_empty() {
            return Err(DbError::Invalid("empty feature flag name".into()));
        }
        let mut flags = self
            .flags
            .write()
            .map_err(|_| DbError::Plugin("feature lock poisoned".into()))?;
        if flags.contains_key(name) {
            return Err(DbError::Invalid(format!("duplicate feature flag: {name}")));
        }
        flags.insert(name.into(), Phase::OldOnly);
        Ok(())
    }

    pub fn phase(&self, name: &str) -> Result<Phase> {
        self.flags
            .read()
            .map_err(|_| DbError::Plugin("feature lock poisoned".into()))?
            .get(name)
            .copied()
            .ok_or_else(|| DbError::Missing(format!("feature flag: {name}")))
    }

    /// Set a flag's phase. Both promotion and rollback directions are allowed.
    pub fn set_phase(&self, name: &str, phase: Phase) -> Result<()> {
        let mut flags = self
            .flags
            .write()
            .map_err(|_| DbError::Plugin("feature lock poisoned".into()))?;
        let slot = flags
            .get_mut(name)
            .ok_or_else(|| DbError::Missing(format!("feature flag: {name}")))?;
        *slot = phase;
        Ok(())
    }

    pub fn flags(&self) -> BTreeMap<String, Phase> {
        self.flags.read().map(|f| f.clone()).unwrap_or_default()
    }

    /// Execute a write under the flag's phase:
    /// - OldOnly: old writer only.
    /// - DualWrite: old writer, then new writer; a new-writer failure is
    ///   surfaced so the caller can roll back (the old write already landed).
    /// - NewOnly: new writer only.
    pub fn dual_write<F, G>(&self, name: &str, old_write: F, new_write: G) -> Result<()>
    where
        F: FnOnce() -> Result<()>,
        G: FnOnce() -> Result<()>,
    {
        match self.phase(name)? {
            Phase::OldOnly => old_write(),
            Phase::DualWrite => {
                old_write()?;
                new_write()
            }
            Phase::NewOnly => new_write(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn flags_start_old_only_and_promote() {
        let store = FeatureFlagStore::new();
        store.register("new_format").unwrap();
        assert_eq!(store.phase("new_format").unwrap(), Phase::OldOnly);
        store.set_phase("new_format", Phase::DualWrite).unwrap();
        store.set_phase("new_format", Phase::NewOnly).unwrap();
        assert_eq!(store.phase("new_format").unwrap(), Phase::NewOnly);
    }

    #[test]
    fn rollback_direction_is_allowed() {
        let store = FeatureFlagStore::new();
        store.register("f").unwrap();
        store.set_phase("f", Phase::NewOnly).unwrap();
        store.set_phase("f", Phase::DualWrite).unwrap();
        store.set_phase("f", Phase::OldOnly).unwrap();
        assert_eq!(store.phase("f").unwrap(), Phase::OldOnly);
    }

    #[test]
    fn unknown_and_duplicate_flags_are_rejected() {
        let store = FeatureFlagStore::new();
        assert!(store.phase("missing").is_err());
        assert!(store.set_phase("missing", Phase::NewOnly).is_err());
        store.register("f").unwrap();
        assert!(store.register("f").is_err());
        assert!(store.register("").is_err());
    }

    #[test]
    fn dual_write_respects_phase() {
        let store = FeatureFlagStore::new();
        store.register("f").unwrap();
        let old = AtomicUsize::new(0);
        let new = AtomicUsize::new(0);
        let write = || {
            store
                .dual_write(
                    "f",
                    || {
                        old.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                    || {
                        new.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                )
                .unwrap();
        };
        write(); // OldOnly
        assert_eq!(
            (old.load(Ordering::SeqCst), new.load(Ordering::SeqCst)),
            (1, 0)
        );
        store.set_phase("f", Phase::DualWrite).unwrap();
        write();
        assert_eq!(
            (old.load(Ordering::SeqCst), new.load(Ordering::SeqCst)),
            (2, 1)
        );
        store.set_phase("f", Phase::NewOnly).unwrap();
        write();
        assert_eq!(
            (old.load(Ordering::SeqCst), new.load(Ordering::SeqCst)),
            (2, 2)
        );
    }

    #[test]
    fn dual_write_surfaces_new_writer_failure() {
        let store = FeatureFlagStore::new();
        store.register("f").unwrap();
        store.set_phase("f", Phase::DualWrite).unwrap();
        let result = store.dual_write("f", || Ok(()), || Err(DbError::Plugin("boom".into())));
        assert!(result.is_err());
    }
}
