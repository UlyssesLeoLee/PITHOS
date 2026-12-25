//! P5.7: Cloud object storage abstraction (ULYS-359 / ULYS-357 part 2).
//!
//! Unified object-store interface so backups can target local filesystem,
//! S3, GCS, Azure Blob, or any S3-compatible backend (MinIO) through one
//! abstraction.  Pure standard library — no crates.io dependencies — so the
//! trait and local/in-memory backends compile everywhere.  Real S3/GCS/Azure
//! adapters require an HTTP client + signature + XML dependencies and are
//! intentionally left as stubs that return `Unsupported` until those
//! dependencies are added.
//!
//!   FsObjectStore        — local directory backend (dev, offline, tests)
//!   MemoryObjectStore    — in-memory backend (tests, offline)
//!   CloudObjectStore     — fail-closed placeholder for GCS/Azure (auth schemes pending)
//! S3/MinIO is implemented in `polydb::s3` (pure-std HTTP + SigV4).
//!
//! Object layout: `<prefix>/<key>` stored as a single file under the root.
//! No multipart, no versioning, no lifecycle — those are v2 concerns.

use crate::{DbError, Result};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

fn io_err(msg: String) -> std::io::Error {
    std::io::Error::other(msg)
}

/// Unified object store.  Implementations are `Send + Sync` so a single store
/// can be shared across backup / ship / replay workers.
pub trait ObjectStore: Send + Sync {
    /// Human-readable backend name (for logs / audit).
    fn name(&self) -> &str;

    /// Upload `bytes` at `key`, overwriting any existing object.
    fn put(&self, key: &str, bytes: &[u8]) -> Result<()>;

    /// Download the object at `key`.  Err if missing.
    fn get(&self, key: &str) -> Result<Vec<u8>>;

    /// Whether `key` exists.
    fn exists(&self, key: &str) -> Result<bool>;

    /// Delete `key`.  Idempotent — missing key is not an error.
    fn delete(&self, key: &str) -> Result<()>;

    /// List keys under `prefix` (empty string = all), sorted.
    fn list(&self, prefix: &str) -> Result<Vec<String>>;
}

/// Local filesystem backend.  Root directory is created on first `put`.
#[derive(Debug, Clone)]
pub struct FsObjectStore {
    root: PathBuf,
}

impl FsObjectStore {
    pub fn new(root: impl AsRef<Path>) -> Self {
        Self {
            root: root.as_ref().to_path_buf(),
        }
    }

    fn object_path(&self, key: &str) -> Result<PathBuf> {
        if key.is_empty() {
            return Err(DbError::Invalid("object key must not be empty".into()));
        }
        // Object keys are relative paths. Keep only normal segments: drop
        // '..', '.', absolute roots and drive/UNC prefixes so a key can
        // never escape the root (e.g. "/etc/x" or "C:/evil").
        let mut safe = self.root.clone();
        for comp in Path::new(key).components() {
            if let std::path::Component::Normal(c) = comp {
                safe.push(c);
            }
        }
        Ok(safe)
    }
}

impl ObjectStore for FsObjectStore {
    fn name(&self) -> &str {
        "fs"
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        let path = self.object_path(key)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| DbError::Io(io_err(format!("create dirs: {e}"))))?;
        }
        let mut file =
            File::create(&path).map_err(|e| DbError::Io(io_err(format!("create object: {e}"))))?;
        file.write_all(bytes)
            .map_err(|e| DbError::Io(io_err(format!("write object: {e}"))))?;
        file.sync_all()
            .map_err(|e| DbError::Io(io_err(format!("sync object: {e}"))))?;
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        let path = self.object_path(key)?;
        if !path.is_file() {
            return Err(DbError::NotFound(format!("object not found: {key}")));
        }
        fs::read(&path).map_err(|e| DbError::Io(io_err(format!("read object: {e}"))))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        Ok(self.object_path(key)?.is_file())
    }

    fn delete(&self, key: &str) -> Result<()> {
        let path = self.object_path(key)?;
        if path.is_file() {
            fs::remove_file(&path)
                .map_err(|e| DbError::Io(io_err(format!("delete object: {e}"))))?;
        }
        // Best-effort: remove now-empty parent dirs up to root.
        if let Some(parent) = path.parent() {
            let mut cur = parent.to_path_buf();
            while cur != self.root {
                if cur.read_dir().map(|d| d.count()).unwrap_or(0) == 0 {
                    let _ = fs::remove_dir(&cur);
                } else {
                    break;
                }
                match cur.parent() {
                    Some(p) => cur = p.to_path_buf(),
                    None => break,
                }
            }
        }
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let mut keys = BTreeMap::new();
        let prefix_path = if prefix.is_empty() {
            self.root.clone()
        } else {
            self.object_path(prefix)?
        };
        if prefix_path.is_file() {
            keys.insert(prefix.to_string(), ());
        } else if prefix_path.is_dir() {
            collect_keys(&prefix_path, &self.root, &mut keys)?;
        } else if prefix.is_empty() && self.root.is_dir() {
            collect_keys(&self.root, &self.root, &mut keys)?;
        }
        Ok(keys.into_keys().collect())
    }
}

fn collect_keys(dir: &Path, root: &Path, keys: &mut BTreeMap<String, ()>) -> Result<()> {
    for entry in fs::read_dir(dir).map_err(|e| DbError::Io(io_err(format!("read dir: {e}"))))? {
        let entry = entry.map_err(|e| DbError::Io(io_err(format!("read entry: {e}"))))?;
        let path = entry.path();
        let rel = path
            .strip_prefix(root)
            .map_err(|_| DbError::Io(io_err("strip prefix failed".to_string())))?;
        if path.is_dir() {
            collect_keys(&path, root, keys)?;
        } else if let Some(s) = rel.to_str() {
            keys.insert(s.replace('\\', "/"), ());
        }
    }
    Ok(())
}

/// In-memory backend.  Useful for tests and offline development.
#[derive(Debug, Default)]
pub struct MemoryObjectStore {
    objects: std::sync::RwLock<BTreeMap<String, Vec<u8>>>,
}

impl MemoryObjectStore {
    pub fn new() -> Self {
        Self::default()
    }
}

impl ObjectStore for MemoryObjectStore {
    fn name(&self) -> &str {
        "memory"
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<()> {
        self.objects
            .write()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?
            .insert(key.to_string(), bytes.to_vec());
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Vec<u8>> {
        let objects = self
            .objects
            .read()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?;
        objects
            .get(key)
            .cloned()
            .ok_or_else(|| DbError::NotFound(format!("object not found: {key}")))
    }

    fn exists(&self, key: &str) -> Result<bool> {
        Ok(self
            .objects
            .read()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?
            .contains_key(key))
    }

    fn delete(&self, key: &str) -> Result<()> {
        self.objects
            .write()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?
            .remove(key);
        Ok(())
    }

    fn list(&self, prefix: &str) -> Result<Vec<String>> {
        let objects = self
            .objects
            .read()
            .map_err(|_| DbError::Plugin("memory store lock poisoned".into()))?;
        Ok(objects
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect())
    }
}

/// Fail-closed placeholder for GCS / Azure Blob. S3 and S3-compatible
/// services (MinIO) are implemented in `polydb::s3` with a pure-std HTTP
/// client + SigV4; GCS/Azure need different auth schemes (OAuth / shared-key)
/// and stay `Unsupported` until those land (follow-up under ULYS-357).
#[derive(Debug, Clone)]
pub struct CloudObjectStore {
    _provider: String,
}

impl CloudObjectStore {
    pub fn new(provider: &str) -> Self {
        Self {
            _provider: provider.to_string(),
        }
    }
}

impl ObjectStore for CloudObjectStore {
    fn name(&self) -> &str {
        &self._provider
    }

    fn put(&self, _key: &str, _bytes: &[u8]) -> Result<()> {
        Err(DbError::Unsupported(
            "cloud object store (S3/GCS/Azure) requires an HTTP client + \
             signature + XML dependency; use FsObjectStore or add deps"
                .into(),
        ))
    }

    fn get(&self, _key: &str) -> Result<Vec<u8>> {
        Err(DbError::Unsupported(
            "cloud object store (S3/GCS/Azure) requires an HTTP client + \
             signature + XML dependency; use FsObjectStore or add deps"
                .into(),
        ))
    }

    fn exists(&self, _key: &str) -> Result<bool> {
        Err(DbError::Unsupported(
            "cloud object store (S3/GCS/Azure) requires an HTTP client + \
             signature + XML dependency; use FsObjectStore or add deps"
                .into(),
        ))
    }

    fn delete(&self, _key: &str) -> Result<()> {
        Err(DbError::Unsupported(
            "cloud object store (S3/GCS/Azure) requires an HTTP client + \
             signature + XML dependency; use FsObjectStore or add deps"
                .into(),
        ))
    }

    fn list(&self, _prefix: &str) -> Result<Vec<String>> {
        Err(DbError::Unsupported(
            "cloud object store (S3/GCS/Azure) requires an HTTP client + \
             signature + XML dependency; use FsObjectStore or add deps"
                .into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip<T: ObjectStore>(store: &T) {
        let key = "backups/20261225T145236Z/wal.bin";
        let bytes = b"PDB1fake-wal-object-content";
        assert!(!store.exists(key).unwrap());
        store.put(key, bytes).unwrap();
        assert!(store.exists(key).unwrap());
        let got = store.get(key).unwrap();
        assert_eq!(got.as_slice(), bytes);
        // List with prefix.
        let listed = store.list("backups/").unwrap();
        assert!(listed.iter().any(|k| k == key));
        // Delete.
        store.delete(key).unwrap();
        assert!(!store.exists(key).unwrap());
        assert!(store.get(key).is_err());
    }

    #[test]
    fn fs_object_store_roundtrip() {
        let root = std::env::temp_dir().join(format!(
            "polydb-object-store-test-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&root);
        let store = FsObjectStore::new(&root);
        roundtrip(&store);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn fs_object_store_rejects_traversal() {
        let root = std::env::temp_dir().join(format!(
            "polydb-object-store-traversal-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&root);
        let store = FsObjectStore::new(&root);
        // A key with '..' must not escape the root.
        let res = store.put("../escape.txt", b"nope");
        assert!(res.is_ok()); // put succeeds but writes under root (sanitized)
        let outside = root.parent().unwrap().join("escape.txt");
        assert!(!outside.is_file());
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn fs_object_store_rejects_absolute_and_drive_keys() {
        let root = std::env::temp_dir().join(format!(
            "polydb-object-store-abs-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&root);
        let store = FsObjectStore::new(&root);
        // Absolute and drive-prefixed keys must be sanitized under the root,
        // never written to the filesystem root or another drive.
        store.put("/abs-escape.txt", b"nope").unwrap();
        assert!(!std::path::Path::new("/abs-escape.txt").exists());
        assert!(store.exists("abs-escape.txt").unwrap());
        #[cfg(windows)]
        {
            for key in ["C:/drive-escape.txt", "//server/share/unc-escape.txt"] {
                store.put(key, b"nope").unwrap();
            }
            assert!(!std::path::Path::new("C:/drive-escape.txt").is_file());
            assert!(store.exists("drive-escape.txt").unwrap());
            assert!(store.exists("unc-escape.txt").unwrap());
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn fs_object_store_empty_key_rejected() {
        let root = std::env::temp_dir().join(format!(
            "polydb-object-store-empty-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&root);
        let store = FsObjectStore::new(&root);
        assert!(store.put("", b"x").is_err());
        assert!(store.get("").is_err());
        assert!(store.delete("").is_err());
        // Empty prefix still lists everything.
        store.put("a/wal.bin", b"x").unwrap();
        assert_eq!(store.list("").unwrap(), vec!["a/wal.bin"]);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn memory_object_store_roundtrip() {
        let store = MemoryObjectStore::new();
        roundtrip(&store);
        assert_eq!(store.list("").unwrap().len(), 0); // all deleted
        assert_eq!(store.list("backups/").unwrap().len(), 0);
    }

    #[test]
    fn cloud_object_store_is_unsupported() {
        let store = CloudObjectStore::new("s3");
        assert_eq!(store.name(), "s3");
        assert!(store.put("k", b"v").is_err());
        assert!(store.get("k").is_err());
        assert!(store.list("").is_err());
    }

    #[test]
    fn fs_list_sorted_and_prefix() {
        let root = std::env::temp_dir().join(format!(
            "polydb-object-store-list-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&root);
        let store = FsObjectStore::new(&root);
        store.put("zebra/wal.bin", b"z").unwrap();
        store.put("alpha/manifest", b"a").unwrap();
        store.put("alpha/checksum", b"c").unwrap();
        let all = store.list("").unwrap();
        assert_eq!(
            all,
            vec!["alpha/checksum", "alpha/manifest", "zebra/wal.bin"]
        );
        let pref = store.list("alpha/").unwrap();
        assert_eq!(pref, vec!["alpha/checksum", "alpha/manifest"]);
        let _ = fs::remove_dir_all(&root);
    }
}
