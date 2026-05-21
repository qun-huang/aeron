//! Catalog migration framework — port of
//! `io.aeron.archive.{ArchiveMigrationPlanner, MigrationUtils, ArchiveMigration_*}`.
//!
//! Each migration step transforms a catalog file from version N to N+1.
//! Migrations run in sequence at startup when the on-disk version is older
//! than `SEMANTIC_VERSION`.

use std::path::Path;

use crate::error::ArchiveResult;
use crate::version::{self, MAJOR_VERSION};

pub mod v0_to_v1;
pub mod v1_to_v2;
pub mod v2_to_v3;

/// A migration step from major-version `from` to major-version `to`.
pub trait MigrationStep {
    #[allow(clippy::wrong_self_convention)]
    fn from_version(&self) -> u8;
    fn to_version(&self) -> u8;
    fn migrate(&self, archive_dir: &Path) -> ArchiveResult<()>;
}

/// Plan and run all migrations to bring `current_major` up to
/// `target_major`. Returns the list of migrations actually executed.
pub fn run_migrations(
    archive_dir: &Path,
    current_major: u8,
    target_major: u8,
) -> ArchiveResult<Vec<u8>> {
    let mut steps: Vec<Box<dyn MigrationStep>> = vec![
        Box::new(v0_to_v1::Migration),
        Box::new(v1_to_v2::Migration),
        Box::new(v2_to_v3::Migration),
    ];
    let mut applied = Vec::new();
    let mut current = current_major;
    while current < target_major {
        let step = steps
            .iter()
            .find(|s| s.from_version() == current)
            .ok_or_else(|| crate::error::ArchiveError::IncompatibleVersion {
                expected: format!("{}.0.0", target_major),
                actual: format!("{}.0.0", current),
            })?;
        step.migrate(archive_dir)?;
        applied.push(step.to_version());
        current = step.to_version();
        // Take ownership to avoid double-application
        let _ = steps;
        steps = vec![
            Box::new(v0_to_v1::Migration),
            Box::new(v1_to_v2::Migration),
            Box::new(v2_to_v3::Migration),
        ];
    }
    Ok(applied)
}

/// `SEMANTIC_VERSION` of the archive software, exposed so tools can compare.
pub fn target_major() -> u8 {
    MAJOR_VERSION
}

/// Decode a stored catalog version and return its major component.
pub fn major_version_of(stored: i32) -> u8 {
    version::major(stored)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn no_migration_when_already_current() {
        let dir = tempdir().unwrap();
        let applied = run_migrations(dir.path(), 3, 3).unwrap();
        assert!(applied.is_empty());
    }

    #[test]
    fn migrates_through_chain() {
        use crate::catalog::{Catalog, SystemEpochClock, DEFAULT_CAPACITY};
        let dir = tempdir().unwrap();
        // Create a real catalog with one recording so the migrations have
        // something to walk over.
        let mut catalog = Catalog::open(
            dir.path(),
            DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            None,
            0,
        )
        .unwrap();
        let _ = catalog
            .add_new_active_recording(
                0,
                100,
                0,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                1,
                2,
                "ch",
                "orig",
                "src",
            )
            .unwrap();
        // Force the catalog header version back to 0.0.0 so the migrator
        // walks v0→v1→v2→v3 in order.
        catalog
            .set_version(crate::version::compose(0, 0, 0))
            .unwrap();
        catalog.close().unwrap();

        let applied = run_migrations(dir.path(), 0, 3).unwrap();
        assert_eq!(applied, vec![1, 2, 3]);

        // Final version should be 3.x.
        let bytes = std::fs::read(dir.path().join("archive.catalog")).unwrap();
        let v = crate::catalog::read_catalog_version(&bytes).unwrap();
        assert_eq!(crate::version::major(v), 3);
    }
}
