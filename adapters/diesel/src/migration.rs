//! Diesel Migration Support for PolyDB
//!
//! Provides migration utilities compatible with Diesel's migration system.

use diesel::migration::{Migration, MigrationSource, MigrationVersion, RunMigrationsError};
use diesel::connection::Connection;
use crate::connection::PolydbConnection;
use crate::backend::PolydbBackend;
use std::path::Path;
use std::fs;
use std::collections::HashMap;

/// PolyDB migration source using standard Diesel migration directory structure
pub struct PolydbMigrationSource {
    migrations_dir: String,
}

impl PolydbMigrationSource {
    pub fn new(migrations_dir: impl Into<String>) -> Self {
        Self {
            migrations_dir: migrations_dir.into(),
        }
    }
}

impl MigrationSource<PolydbBackend> for PolydbMigrationSource {
    fn migrations(&self) -> Result<Vec<Box<dyn Migration<PolydbBackend>>>, RunMigrationsError> {
        let mut migrations = Vec::new();
        let dir = Path::new(&self.migrations_dir);
        
        if !dir.exists() {
            return Ok(migrations);
        }
        
        let mut entries: Vec<_> = fs::read_dir(dir)?
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().map_or(false, |ext| ext == "sql"))
            .collect();
        
        // Sort by filename (version prefix)
        entries.sort_by_key(|e| e.file_name());
        
        for entry in entries {
            let path = entry.path();
            let filename = path.file_name().unwrap().to_string_lossy();
            
            // Parse version from filename (e.g., "20240101000001_create_users.up.sql")
            if let Some(version_str) = filename.split('_').next() {
                if let Ok(version) = version_str.parse::<i64>() {
                    let sql = fs::read_to_string(&path)?;
                    migrations.push(Box::new(PolydbMigration {
                        version: MigrationVersion::from(version),
                        name: filename.to_string(),
                        sql,
                    }));
                }
            }
        }
        
        Ok(migrations)
    }
}

/// PolyDB migration implementation
pub struct PolydbMigration {
    version: MigrationVersion,
    name: String,
    sql: String,
}

impl Migration<PolydbBackend> for PolydbMigration {
    fn version(&self) -> MigrationVersion {
        self.version
    }
    
    fn name(&self) -> &str {
        &self.name
    }
    
    fn run(&self, conn: &mut dyn Connection<Backend = PolydbBackend>) -> Result<(), RunMigrationsError> {
        let conn = conn as &mut PolydbConnection;
        conn.batch_execute(&self.sql)
            .map_err(|e| RunMigrationsError::QueryError(e))?;
        Ok(())
    }
    
    fn revert(&self, _conn: &mut dyn Connection<Backend = PolydbBackend>) -> Result<(), RunMigrationsError> {
        // For revert, we'd need a corresponding .down.sql file
        // This is a simplified implementation
        Err(RunMigrationsError::ReversionNotSupported(self.name().to_string()))
    }
}

/// Run pending migrations
pub fn run_migrations(conn: &mut PolydbConnection, migrations_dir: &str) -> Result<(), RunMigrationsError> {
    let source = PolydbMigrationSource::new(migrations_dir);
    diesel::migration::run_migrations(conn, &source)
}

/// Revert last migration
pub fn revert_migration(conn: &mut PolydbConnection, migrations_dir: &str) -> Result<(), RunMigrationsError> {
    let source = PolydbMigrationSource::new(migrations_dir);
    diesel::migration::revert_latest_migration(conn, &source)
}

/// Get applied migrations
pub fn get_applied_migrations(conn: &mut PolydbConnection) -> Result<Vec<MigrationVersion>, RunMigrationsError> {
    // Query the __diesel_schema_migrations table
    let rows = conn.query_raw::<(String,)>(
        "SELECT version FROM __diesel_schema_migrations ORDER BY version"
    )?;
    
    Ok(rows.into_iter()
        .filter_map(|row| row.0.parse::<i64>().ok())
        .map(MigrationVersion::from)
        .collect())
}

/// Create migration table if not exists
pub fn ensure_migration_table(conn: &mut PolydbConnection) -> Result<(), RunMigrationsError> {
    conn.batch_execute(r#"
        CREATE TABLE IF NOT EXISTS __diesel_schema_migrations (
            version VARCHAR(50) PRIMARY KEY,
            run_on TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
        )
    "#).map_err(|e| RunMigrationsError::QueryError(e))
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_migration_version() {
        let v1 = MigrationVersion::from(20240101000001i64);
        let v2 = MigrationVersion::from(20240101000002i64);
        assert!(v1 < v2);
    }
}