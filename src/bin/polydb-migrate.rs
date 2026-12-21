//! `polydb-migrate` CLI: schema migration tool for PolyDB.
//!
//! Commands:
//!   create <description>   generate a timestamped V/U migration file pair
//!   up                     apply all pending migrations
//!   down [N]               roll back the last N migrations
//!   status                 show applied/pending migrations with checksums
//!   validate               validate SQL syntax and checksums
//!   repair                 rewrite stored checksums to match file contents
//!   baseline <version>     mark existing DB as migrated up to <version>
//!   ci github|gitlab       generate a CI template that runs migrations

use clap::{Parser, Subcommand};
use polydb::migration::{MigrationConfig, MigrationRunner};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "polydb-migrate")]
#[command(about = "PolyDB schema migration tool", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Commands,

    /// Directory containing migration SQL files.
    #[arg(long, default_value = "migrations")]
    migrations_dir: PathBuf,

    /// Database connection URL (postgres/mysql). Required for real execution.
    #[arg(long)]
    database_url: Option<String>,

    /// Parse and validate without executing any SQL.
    #[arg(long)]
    dry_run: bool,

    /// Wrap each migration in a transaction (PostgreSQL).
    #[arg(long, default_value = "true")]
    transactional_ddl: bool,
}

#[derive(Subcommand)]
enum Commands {
    /// Generate a timestamped up/down migration file pair.
    Create {
        /// Human-readable description, converted to a snake_case suffix.
        description: String,
    },
    /// Apply all pending up migrations.
    Up,
    /// Roll back the last N applied up migrations.
    Down {
        /// Number of migrations to roll back (default 1).
        #[arg(default_value = "1")]
        count: usize,
    },
    /// Show applied vs pending migrations with checksums.
    Status,
    /// Validate SQL syntax and checksums of all migrations.
    Validate,
    /// Rewrite stored checksums to match current file contents.
    Repair,
    /// Mark existing database as migrated up to <version> without applying.
    Baseline {
        /// Version to baseline to.
        version: u64,
    },
    /// Generate a CI template (github or gitlab).
    Ci {
        /// CI platform: github or gitlab.
        platform: String,
    },
}

fn main() {
    let cli = Cli::parse();

    let config = MigrationConfig {
        migrations_dir: cli.migrations_dir.clone(),
        database_url: cli.database_url.clone(),
        dry_run: cli.dry_run,
        transactional_ddl: cli.transactional_ddl,
        ..Default::default()
    };

    let result = match cli.command {
        Commands::Create { description } => {
            let runner = MigrationRunner::new(config);
            match runner.create(&description) {
                Ok((up, down)) => {
                    println!("created {}", up.display());
                    println!("created {}", down.display());
                    Ok(())
                }
                Err(e) => Err(format!("create failed: {e}")),
            }
        }
        Commands::Up => {
            let mut runner = MigrationRunner::new(config);
            match run_loader(&mut runner) {
                Ok(()) => match runner.run_up() {
                    Ok(applied) => {
                        for r in &applied {
                            println!(
                                "applied {} V{} {} (checksum={})",
                                r.direction,
                                r.version,
                                r.description,
                                &r.checksum[..8]
                            );
                        }
                        if applied.is_empty() {
                            println!("no pending migrations");
                        }
                        Ok(())
                    }
                    Err(e) => Err(format!("up failed: {e}")),
                },
                Err(e) => Err(format!("load failed: {e}")),
            }
        }
        Commands::Down { count } => {
            let mut runner = MigrationRunner::new(config);
            match run_loader(&mut runner) {
                Ok(()) => match runner.run_down(count) {
                    Ok(rolled) => {
                        for r in &rolled {
                            println!(
                                "rolled back {} V{} {} (checksum={})",
                                r.direction,
                                r.version,
                                r.description,
                                &r.checksum[..8]
                            );
                        }
                        if rolled.is_empty() {
                            println!("nothing to roll back");
                        }
                        Ok(())
                    }
                    Err(e) => Err(format!("down failed: {e}")),
                },
                Err(e) => Err(format!("load failed: {e}")),
            }
        }
        Commands::Status => {
            let mut runner = MigrationRunner::new(config);
            match run_loader(&mut runner) {
                Ok(()) => {
                    let lines = runner.status();
                    if lines.is_empty() {
                        println!("no migrations found");
                    } else {
                        println!(
                            "{:<8} {:<40} {:<14} {:<10} {:<8} {}",
                            "VERSION",
                            "DESCRIPTION",
                            "CHECKSUM",
                            "APPLIED",
                            "SUCCESS",
                            "APPLIED_AT"
                        );
                        for line in &lines {
                            println!(
                                "{:<8} {:<40} {:<14} {:<10} {:<8} {}",
                                line.version,
                                truncate(&line.description, 38),
                                &line.checksum[..12],
                                line.applied,
                                line.success,
                                line.applied_at
                                    .map(|t| t.to_rfc3339())
                                    .unwrap_or_else(|| "-".to_string())
                            );
                        }
                    }
                    Ok(())
                }
                Err(e) => Err(format!("status failed: {e}")),
            }
        }
        Commands::Validate => {
            let mut runner = MigrationRunner::new(config);
            match run_loader(&mut runner) {
                Ok(()) => match runner.validate() {
                    Ok(messages) => {
                        for m in &messages {
                            println!("{m}");
                        }
                        println!("validation OK ({} migrations)", messages.len());
                        Ok(())
                    }
                    Err(e) => Err(format!("validation failed: {e}")),
                },
                Err(e) => Err(format!("load failed: {e}")),
            }
        }
        Commands::Repair => {
            let mut runner = MigrationRunner::new(config);
            match run_loader(&mut runner) {
                Ok(()) => match runner.repair() {
                    Ok(fixed) => {
                        for f in &fixed {
                            println!("{f}");
                        }
                        if fixed.is_empty() {
                            println!("no checksum mismatches found");
                        }
                        Ok(())
                    }
                    Err(e) => Err(format!("repair failed: {e}")),
                },
                Err(e) => Err(format!("load failed: {e}")),
            }
        }
        Commands::Baseline { version } => {
            let mut runner = MigrationRunner::new(config);
            match run_loader(&mut runner) {
                Ok(()) => match runner.baseline(version) {
                    Ok(baselined) => {
                        for r in &baselined {
                            println!(
                                "baselined {} V{} {} (checksum={})",
                                r.direction,
                                r.version,
                                r.description,
                                &r.checksum[..8]
                            );
                        }
                        if baselined.is_empty() {
                            println!("nothing to baseline");
                        }
                        Ok(())
                    }
                    Err(e) => Err(format!("baseline failed: {e}")),
                },
                Err(e) => Err(format!("load failed: {e}")),
            }
        }
        Commands::Ci { platform } => {
            let template = match platform.as_str() {
                "github" => ci_github(),
                "gitlab" => ci_gitlab(),
                p => {
                    eprintln!("ERROR: unknown CI platform '{p}'; use github or gitlab");
                    std::process::exit(1);
                }
            };
            println!("{template}");
            Ok(())
        }
    };

    if let Err(message) = result {
        eprintln!("ERROR: {message}");
        std::process::exit(1);
    }
}

fn run_loader(runner: &mut MigrationRunner) -> Result<(), String> {
    runner
        .load_migrations()
        .map(|_| ())
        .map_err(|e| format!("{e}"))
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() > max {
        s[..max].to_string()
    } else {
        s.to_string()
    }
}

fn ci_github() -> String {
    String::from(
        "name: polydb-migrate\n\
        on:\n\
          push:\n\
            branches: [main, dev]\n\
        jobs:\n\
          migrate:\n\
            runs-on: ubuntu-latest\n\
            steps:\n\
              - uses: actions/checkout@v4\n\
              - uses: dtolnay/rust-toolchain@stable\n\
              - run: cargo build --bin polydb-migrate\n\
              - run: ./target/debug/polydb-migrate validate\n\
              - run: ./target/debug/polydb-migrate up\n\
                env:\n\
                  POLYDB_MIGRATE_DATABASE_URL: ${{ secrets.DATABASE_URL }}\n\
              - run: ./target/debug/polydb-migrate status\n\
        ",
    )
}

fn ci_gitlab() -> String {
    String::from(
        "stages:\n\
          - migrate\n\
        \n\
        polydb-migrate:\n\
          stage: migrate\n\
          image: rust:latest\n\
          script:\n\
            - cargo build --bin polydb-migrate\n\
            - ./target/debug/polydb-migrate validate\n\
            - ./target/debug/polydb-migrate up\n\
          variables:\n\
            POLYDB_MIGRATE_DATABASE_URL: \"$DATABASE_URL\"\n\
        ",
    )
}
