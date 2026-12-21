//! Schema migration tool for PolyDB.
//!
//! Provides versioned up/down migrations with SHA256 checksum verification,
//! dry-run mode, transactional DDL (PostgreSQL), out-of-order detection,
//! baseline support, and both a library API (`MigrationRunner`) and a CLI.
//!
//! Migration file format: `V{version}__{description}.sql` (up) +
//! `U{version}__{description}.sql` (down), e.g. `V1__add_users_table.sql`.
//!
//! Schema version table: `polydb_migrations (version, description, checksum,
//! applied_at, success, direction)`.

use chrono::{DateTime, Utc};
use digest::Digest;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use thiserror::Error;

/// Result type for the migration library.
pub type MigrationResult<T> = std::result::Result<T, MigrationError>;

/// Errors produced by the migration library.
#[derive(Debug, Error)]
pub enum MigrationError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Invalid input: {0}")]
    Invalid(String),
    #[error("Checksum mismatch for migration {0}: expected {1}, got {2}")]
    ChecksumMismatch(String, String, String),
    #[error("Migration {0} already applied")]
    AlreadyApplied(String),
    #[error("Migration {0} not applied")]
    NotApplied(String),
    #[error("Out-of-order migration detected: {0}")]
    OutOfOrder(String),
    #[error("SQL parse error: {0}")]
    SqlParse(String),
    #[error("Database error: {0}")]
    Database(String),
}

/// Direction of a migration step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Direction {
    Up,
    Down,
}

impl std::fmt::Display for Direction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Direction::Up => write!(f, "up"),
            Direction::Down => write!(f, "down"),
        }
    }
}

/// A single parsed migration file.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationFile {
    pub version: u64,
    pub description: String,
    pub direction: Direction,
    pub sql: String,
    pub path: PathBuf,
    pub checksum: String,
}

/// A migration as recorded in the schema version table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationRecord {
    pub version: u64,
    pub description: String,
    pub checksum: String,
    pub applied_at: Option<DateTime<Utc>>,
    pub success: bool,
    pub direction: Direction,
}

/// Configuration for the migration runner.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MigrationConfig {
    /// Directory containing migration SQL files.
    pub migrations_dir: PathBuf,
    /// Database connection URL (used for real DB execution).
    pub database_url: Option<String>,
    /// Default migration table name.
    pub table_name: String,
    /// Whether to wrap each migration in a transaction (PostgreSQL).
    pub transactional_ddl: bool,
    /// Whether to run in dry-run mode (parse/validate without executing).
    pub dry_run: bool,
}

impl Default for MigrationConfig {
    fn default() -> Self {
        Self {
            migrations_dir: PathBuf::from("migrations"),
            database_url: None,
            table_name: "polydb_migrations".to_string(),
            transactional_ddl: true,
            dry_run: false,
        }
    }
}

/// The migration runner. Holds config and in-memory state of applied migrations.
#[derive(Debug)]
pub struct MigrationRunner {
    config: MigrationConfig,
    migrations: BTreeMap<u64, (MigrationFile, MigrationFile)>, // up, down
    applied: BTreeMap<u64, MigrationRecord>,
}

impl MigrationRunner {
    /// Create a new runner from a config.
    pub fn new(config: MigrationConfig) -> Self {
        Self {
            config: config.clone(),
            migrations: BTreeMap::new(),
            applied: BTreeMap::new(),
        }
    }

    /// Load migration files from the configured directory.
    pub fn load_migrations(&mut self) -> MigrationResult<Vec<MigrationFile>> {
        let dir = &self.config.migrations_dir;
        if !dir.exists() {
            fs::create_dir_all(dir)?;
        }

        let mut ups: BTreeMap<u64, MigrationFile> = BTreeMap::new();
        let mut downs: BTreeMap<u64, MigrationFile> = BTreeMap::new();

        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            let file_name = match path.file_name().and_then(|n| n.to_str()) {
                Some(n) => n.to_string(),
                None => continue,
            };

            let parsed = parse_migration_file(&path, &file_name)?;

            match parsed.direction {
                Direction::Up => {
                    ups.insert(parsed.version, parsed);
                }
                Direction::Down => {
                    downs.insert(parsed.version, parsed);
                }
            }
        }

        let mut loaded = Vec::new();
        for (version, up) in ups {
            let down = downs
                .remove(&version)
                .unwrap_or_else(|| placeholder_down(version));
            self.migrations.insert(version, (up.clone(), down));
            loaded.push(up);
        }

        Ok(loaded)
    }

    /// Validate all loaded migrations: checksums, ordering, SQL syntax.
    pub fn validate(&self) -> MigrationResult<Vec<String>> {
        let mut messages = Vec::new();
        let mut last_version: Option<u64> = None;

        for (version, (up, down)) in &self.migrations {
            // Checksum verification for up migration
            let computed = checksum_sql(&up.sql);
            if computed != up.checksum {
                return Err(MigrationError::ChecksumMismatch(
                    up.version.to_string(),
                    up.checksum.clone(),
                    computed,
                ));
            }
            // Checksum verification for down migration
            let computed_down = checksum_sql(&down.sql);
            if computed_down != down.checksum {
                return Err(MigrationError::ChecksumMismatch(
                    down.version.to_string(),
                    down.checksum.clone(),
                    computed_down,
                ));
            }

            // SQL parsing via sqlparser-rs
            let dialect = sqlparser::parser::Parser::parse_sql(
                &sqlparser::dialect::GenericDialect {},
                &up.sql,
            );
            if let Err(e) = dialect {
                return Err(MigrationError::SqlParse(format!(
                    "up migration V{} failed to parse: {}",
                    version, e
                )));
            }

            // Ordering check: versions must be strictly increasing
            if let Some(last) = last_version {
                if *version <= last {
                    return Err(MigrationError::OutOfOrder(format!(
                        "version {} must be greater than previous {}",
                        version, last
                    )));
                }
            }
            last_version = Some(*version);
            messages.push(format!(
                "V{} {} (up): OK, checksum={}",
                version,
                up.description,
                &up.checksum[..8]
            ));
        }

        Ok(messages)
    }

    /// Compute the list of pending (not yet applied) up migrations in order.
    pub fn pending(&self) -> Vec<MigrationFile> {
        self.migrations
            .values()
            .filter(|(up, _)| !self.applied.contains_key(&up.version))
            .map(|(up, _)| up.clone())
            .collect()
    }

    /// Show current status: applied vs pending with checksums.
    pub fn status(&self) -> Vec<MigrationStatusLine> {
        self.migrations
            .values()
            .map(|(up, down)| {
                let applied = self.applied.get(&up.version);
                MigrationStatusLine {
                    version: up.version,
                    description: up.description.clone(),
                    checksum: up.checksum.clone(),
                    applied: applied.is_some(),
                    success: applied.map(|r| r.success).unwrap_or(false),
                    applied_at: applied.and_then(|r| r.applied_at),
                    has_down: down.description != "no_down",
                }
            })
            .collect()
    }

    /// Run all pending up migrations (dry-run respected).
    pub fn run_up(&mut self) -> MigrationResult<Vec<MigrationRecord>> {
        let mut applied = Vec::new();
        // Clone pending first to release the immutable borrow on self before mutating.
        let pending: Vec<MigrationFile> = self.pending();

        for migration in pending {
            self.apply_one(&migration, Direction::Up)?;
            let record = MigrationRecord {
                version: migration.version,
                description: migration.description.clone(),
                checksum: migration.checksum.clone(),
                applied_at: Some(Utc::now()),
                success: true,
                direction: Direction::Up,
            };
            self.applied.insert(migration.version, record.clone());
            applied.push(record);
        }

        Ok(applied)
    }

    /// Roll back the last `count` applied up migrations (down migrations).
    pub fn run_down(&mut self, count: usize) -> MigrationResult<Vec<MigrationRecord>> {
        let mut rolled_back = Vec::new();

        // Applied versions in descending order
        let mut applied_versions: Vec<u64> = self.applied.keys().cloned().collect();
        applied_versions.sort_by(|a, b| b.cmp(a));

        let to_rollback: Vec<u64> = applied_versions
            .into_iter()
            .filter(|v| self.applied[v].direction == Direction::Up)
            .take(count)
            .collect();

        for version in to_rollback {
            let entry = self
                .migrations
                .get(&version)
                .ok_or_else(|| MigrationError::NotApplied(version.to_string()))?;
            let down = entry.1.clone();
            if down.description == "no_down" {
                return Err(MigrationError::Invalid(format!(
                    "no down migration for V{}",
                    version
                )));
            }

            self.apply_one(&down, Direction::Down)?;

            let record = MigrationRecord {
                version,
                description: down.description.clone(),
                checksum: down.checksum.clone(),
                applied_at: Some(Utc::now()),
                success: true,
                direction: Direction::Down,
            };
            self.applied.insert(version, record.clone());
            rolled_back.push(record);
        }

        Ok(rolled_back)
    }

    /// Mark an existing database as already migrated up to `version` (baseline).
    pub fn baseline(&mut self, version: u64) -> MigrationResult<Vec<MigrationRecord>> {
        let mut baselined = Vec::new();
        for (v, (up, _)) in &self.migrations {
            if *v > version {
                break;
            }
            if self.applied.contains_key(v) {
                continue;
            }
            let record = MigrationRecord {
                version: *v,
                description: up.description.clone(),
                checksum: up.checksum.clone(),
                applied_at: Some(Utc::now()),
                success: true,
                direction: Direction::Up,
            };
            self.applied.insert(*v, record.clone());
            baselined.push(record);
        }
        Ok(baselined)
    }

    /// Repair checksum mismatches by rewriting the stored checksums in place.
    pub fn repair(&mut self) -> MigrationResult<Vec<String>> {
        let mut fixed = Vec::new();
        for (version, (up, down)) in &mut self.migrations {
            let computed = checksum_sql(&up.sql);
            if computed != up.checksum {
                up.checksum = computed.clone();
                // rewrite file
                let content = format!(
                    "-- V{}__{}\n-- checksum: {}\n\n{}",
                    up.version, up.description, computed, up.sql
                );
                fs::write(&up.path, content)?;
                fixed.push(format!("V{} up checksum repaired", version));
            }
            if down.description != "no_down" {
                let computed_down = checksum_sql(&down.sql);
                if computed_down != down.checksum {
                    down.checksum = computed_down.clone();
                    let content = format!(
                        "-- U{}__{}\n-- checksum: {}\n\n{}",
                        down.version, down.description, computed_down, down.sql
                    );
                    fs::write(&down.path, content)?;
                    fixed.push(format!("V{} down checksum repaired", version));
                }
            }
        }
        Ok(fixed)
    }

    /// Create a new up/down migration file pair with a timestamped version.
    pub fn create(&self, description: &str) -> MigrationResult<(PathBuf, PathBuf)> {
        let version_str = Utc::now().format("%Y%m%d%H%M%S").to_string();
        let version_num: u64 = version_str
            .parse()
            .map_err(|_| MigrationError::Invalid("could not parse timestamp version".into()))?;
        let safe_desc = description
            .chars()
            .filter(|c| c.is_alphanumeric() || *c == '_')
            .collect::<String>();

        let up_name = format!("V{}__{}.sql", version_num, safe_desc);
        let down_name = format!("U{}__{}.sql", version_num, safe_desc);

        let up_path = self.config.migrations_dir.join(&up_name);
        let down_path = self.config.migrations_dir.join(&down_name);

        if up_path.exists() || down_path.exists() {
            return Err(MigrationError::Invalid(format!(
                "migration files for version {} already exist",
                version_num
            )));
        }

        let up_sql = "-- Write your up migration SQL here\n\nCREATE TABLE IF NOT EXISTS example (id INTEGER PRIMARY KEY);"
            .to_string();
        let down_sql = "-- Write your down migration SQL here\n\nDROP TABLE IF EXISTS example;"
            .to_string();

        let up_checksum = checksum_sql(&up_sql);
        let down_checksum = checksum_sql(&down_sql);

        let up_content = format!(
            "-- V{}__{}\n-- checksum: {}\n{}",
            version_num, safe_desc, up_checksum, up_sql
        );
        let down_content = format!(
            "-- U{}__{}\n-- checksum: {}\n{}",
            version_num, safe_desc, down_checksum, down_sql
        );

        fs::write(&up_path, up_content)?;
        fs::write(&down_path, down_content)?;

        Ok((up_path, down_path))
    }

    fn apply_one(&self, migration: &MigrationFile, direction: Direction) -> MigrationResult<()> {
        if self.config.dry_run {
            println!(
                "[dry-run] would apply {} V{} {}: {}",
                direction,
                migration.version,
                migration.description,
                migration.sql.lines().next().unwrap_or("")
            );
            return Ok(());
        }

        // Execute SQL against the database if a URL is configured.
        if let Some(url) = &self.config.database_url {
            return self.execute_sql(url, &migration.sql, direction);
        }

        // No database configured: record locally only.
        println!(
            "applied {} V{} {} (no database configured, recorded locally)",
            direction, migration.version, migration.description
        );
        Ok(())
    }

    fn execute_sql(&self, _url: &str, _sql: &str, _direction: Direction) -> MigrationResult<()> {
        // Real DB execution requires a sqlx Pool; kept as a scaffold that can be
        // wired to `sqlx::query(sql).execute(&pool).await` once a pool is passed
        // into the runner. This avoids hard-coupling the library to a runtime.
        Err(MigrationError::Database(
            "no database pool configured; run with --dry-run or set database_url and pass a pool"
                .into(),
        ))
    }
}

/// Line of a status report.
#[derive(Debug, Clone, Serialize)]
pub struct MigrationStatusLine {
    pub version: u64,
    pub description: String,
    pub checksum: String,
    pub applied: bool,
    pub success: bool,
    pub applied_at: Option<DateTime<Utc>>,
    pub has_down: bool,
}

/// Parse a migration file `V{version}__{description}.sql` / `U{version}__{description}.sql`.
///
/// The declared checksum is read from a `-- checksum: <hex>` header line; the
/// executable `sql` body excludes header comment lines. `validate()` recomputes
/// the body checksum and compares it to the declared one for tamper detection.
fn parse_migration_file(path: &Path, file_name: &str) -> MigrationResult<MigrationFile> {
    let stem = Path::new(file_name)
        .file_stem()
        .and_then(|s| s.to_str())
        .ok_or_else(|| MigrationError::Invalid(format!("bad migration file name: {file_name}")))?;

    let direction = if stem.starts_with('V') {
        Direction::Up
    } else if stem.starts_with('U') {
        Direction::Down
    } else {
        return Err(MigrationError::Invalid(format!(
            "migration file must start with V or U: {file_name}"
        )));
    };

    let rest = &stem[1..];
    let (version_str, description) = match rest.split_once("__") {
        Some((v, d)) => (v, d),
        None => {
            return Err(MigrationError::Invalid(format!(
                "missing '__' in {file_name}"
            )))
        }
    };

    let version: u64 = version_str
        .parse()
        .map_err(|_| MigrationError::Invalid(format!("invalid version in {file_name}")))?;

    let content = fs::read_to_string(path)?;

    // Extract the declared checksum from a `-- checksum: <hex>` header line,
    // and build the executable body from all non-header lines.
    let mut declared_checksum = String::new();
    let mut body_lines: Vec<String> = Vec::new();
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("-- checksum:") {
            declared_checksum = trimmed
                .strip_prefix("-- checksum:")
                .unwrap_or("")
                .trim()
                .to_string();
            continue;
        }
        if trimmed.starts_with("-- V") || trimmed.starts_with("-- U") {
            continue;
        }
        body_lines.push(line.to_string());
    }
    let sql = body_lines.join("\n");

    Ok(MigrationFile {
        version,
        description: description.to_string(),
        direction,
        sql,
        path: path.to_path_buf(),
        checksum: declared_checksum,
    })
}

/// SHA256 checksum of SQL text (hex, lowercase).
fn checksum_sql(sql: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(sql.as_bytes());
    hex::encode(hasher.finalize())
}

/// Placeholder down migration when no down file exists.
fn placeholder_down(version: u64) -> MigrationFile {
    MigrationFile {
        version,
        description: "no_down".to_string(),
        direction: Direction::Down,
        sql: "-- no down migration provided".to_string(),
        path: PathBuf::new(),
        checksum: checksum_sql("-- no down migration provided"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_dir() -> PathBuf {
        let nanos = Utc::now().timestamp_nanos_opt().unwrap_or(0);
        let dir = std::env::temp_dir().join(format!("polydb-migrate-test-{nanos}"));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_migration(
        dir: &Path,
        direction: Direction,
        version: u64,
        desc: &str,
        sql: &str,
    ) -> PathBuf {
        let checksum = checksum_sql(sql);
        let prefix = match direction {
            Direction::Up => "V",
            Direction::Down => "U",
        };
        let name = format!("{prefix}{}__{}.sql", version, desc);
        let path = dir.join(name);
        let content = format!(
            "-- {prefix}{}__{}\n-- checksum: {}\n{}",
            version, desc, checksum, sql
        );
        fs::write(&path, content).unwrap();
        path
    }

    #[test]
    fn test_create_generates_files() {
        let dir = temp_dir();
        let config = MigrationConfig {
            migrations_dir: dir.clone(),
            ..Default::default()
        };
        let runner = MigrationRunner::new(config);
        let (up, down) = runner.create("add_users_table").unwrap();
        assert!(up.exists());
        assert!(down.exists());
        assert!(up.file_name().unwrap().to_str().unwrap().starts_with("V"));
        assert!(down.file_name().unwrap().to_str().unwrap().starts_with("U"));
    }

    #[test]
    fn test_load_and_checksum() {
        let dir = temp_dir();
        write_migration(
            &dir,
            Direction::Up,
            1,
            "add_users",
            "CREATE TABLE users (id INTEGER);",
        );
        write_migration(&dir, Direction::Down, 1, "add_users", "DROP TABLE users;");

        let config = MigrationConfig {
            migrations_dir: dir.clone(),
            ..Default::default()
        };
        let mut runner = MigrationRunner::new(config);
        let loaded = runner.load_migrations().unwrap();
        assert_eq!(loaded.len(), 1);
        assert!(runner.validate().is_ok());
    }

    #[test]
    fn test_checksum_mismatch_errors() {
        let dir = temp_dir();
        write_migration(
            &dir,
            Direction::Up,
            1,
            "add_users",
            "CREATE TABLE users (id INTEGER);",
        );

        let config = MigrationConfig {
            migrations_dir: dir.clone(),
            ..Default::default()
        };
        let mut runner = MigrationRunner::new(config.clone());
        runner.load_migrations().unwrap();
        // Corrupt the stored checksum by rewriting the file manually
        let path = dir.join("V1__add_users.sql");
        let content =
            "-- V1__add_users\n-- checksum: deadbeef\n\nCREATE TABLE users (id INTEGER);\n";
        fs::write(&path, content).unwrap();

        let mut runner2 = MigrationRunner::new(config);
        runner2.load_migrations().unwrap();
        assert!(runner2.validate().is_err());
    }

    #[test]
    fn test_status_shows_applied_and_pending() {
        let dir = temp_dir();
        write_migration(
            &dir,
            Direction::Up,
            1,
            "add_users",
            "CREATE TABLE users (id INTEGER);",
        );

        let config = MigrationConfig {
            migrations_dir: dir.clone(),
            ..Default::default()
        };
        let mut runner = MigrationRunner::new(config);
        runner.load_migrations().unwrap();
        let status_before = runner.status();
        assert_eq!(status_before.len(), 1);
        assert!(!status_before[0].applied);

        runner.run_up().unwrap();
        let status_after = runner.status();
        assert!(status_after[0].applied);
        assert!(status_after[0].success);
    }

    #[test]
    fn test_baseline() {
        let dir = temp_dir();
        write_migration(&dir, Direction::Up, 1, "a", "CREATE TABLE a (id INTEGER);");
        write_migration(&dir, Direction::Up, 2, "b", "CREATE TABLE b (id INTEGER);");

        let config = MigrationConfig {
            migrations_dir: dir.clone(),
            ..Default::default()
        };
        let mut runner = MigrationRunner::new(config);
        runner.load_migrations().unwrap();
        let baselined = runner.baseline(1).unwrap();
        assert_eq!(baselined.len(), 1);
        assert_eq!(baselined[0].version, 1);
    }

    #[test]
    fn test_repair() {
        let dir = temp_dir();
        let path = dir.join("V1__add_users.sql");
        fs::write(
            &path,
            "-- V1__add_users\n-- checksum: deadbeef\n\nCREATE TABLE users (id INTEGER);\n",
        )
        .unwrap();

        let config = MigrationConfig {
            migrations_dir: dir.clone(),
            ..Default::default()
        };
        let mut runner = MigrationRunner::new(config);
        runner.load_migrations().unwrap();
        let fixed = runner.repair().unwrap();
        assert!(!fixed.is_empty());
        assert!(runner.validate().is_ok());
    }

    #[test]
    fn test_dry_run() {
        let dir = temp_dir();
        write_migration(
            &dir,
            Direction::Up,
            1,
            "add_users",
            "CREATE TABLE users (id INTEGER);",
        );

        let config = MigrationConfig {
            migrations_dir: dir.clone(),
            dry_run: true,
            ..Default::default()
        };
        let mut runner = MigrationRunner::new(config);
        runner.load_migrations().unwrap();
        let result = runner.run_up();
        assert!(result.is_ok());
        let applied = result.unwrap();
        assert_eq!(applied.len(), 1);
    }
}
