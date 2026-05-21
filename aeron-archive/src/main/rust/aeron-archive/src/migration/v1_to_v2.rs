//! Migration v1 → v2. Direct port of `ArchiveMigration_1_2.java`.
//!
//! v1 segment files used `{recordingId}-{segmentPosition}.rec` where
//! `segmentPosition` was relative to the recording's term origin. v2+
//! computes `segmentPosition` relative to the global start-term-base
//! position, i.e. it adds `startTermBasePosition` to every existing
//! segment position. The migration is a no-op for recordings whose
//! `startTermBasePosition == 0` or whose `termLength == segmentLength`
//! (the rename would be identity).

use std::path::Path;

use crate::catalog::{
    parse_segment_file_recording_id, segment_file_name, Catalog, RECORDING_SEGMENT_SUFFIX,
};
use crate::error::{ArchiveError, ArchiveResult};
use crate::migration::MigrationStep;
use crate::version::compose;

pub struct Migration;

impl Migration {
    fn migrate_recording(
        archive_dir: &Path,
        recording_id: i64,
        start_position: i64,
        term_buffer_length: i32,
        segment_file_length: i32,
    ) -> ArchiveResult<()> {
        let term_mask = (term_buffer_length - 1) as i64;
        let start_term_base_position = start_position - (start_position & term_mask);
        if start_term_base_position == 0 || term_buffer_length == segment_file_length {
            return Ok(());
        }
        let prefix = format!("{}-", recording_id);
        // Collect the rename plan first so a directory iteration during
        // the rename loop can't see partial state.
        let mut plan: Vec<(String, String)> = Vec::new();
        for entry in std::fs::read_dir(archive_dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name_str = match name.to_str() {
                Some(s) => s,
                None => continue,
            };
            if !name_str.starts_with(&prefix) || !name_str.ends_with(RECORDING_SEGMENT_SUFFIX) {
                continue;
            }
            if parse_segment_file_recording_id(name_str)? != recording_id {
                continue;
            }
            let dash = name_str
                .find('-')
                .ok_or_else(|| ArchiveError::InvalidFilenameFormat {
                    name: name_str.to_string(),
                })?;
            let pos_start = dash + 1;
            let pos_end = name_str.len() - RECORDING_SEGMENT_SUFFIX.len();
            if pos_end <= pos_start {
                continue;
            }
            let segment_position: i64 = name_str[pos_start..pos_end].parse().map_err(|_| {
                ArchiveError::InvalidAsciiNumber {
                    input: name_str.to_string(),
                }
            })?;
            let new_position = start_term_base_position + segment_position;
            let new_name = segment_file_name(recording_id, new_position);
            if new_name != name_str {
                plan.push((name_str.to_string(), new_name));
            }
        }
        // Sort plan by old position descending so we don't rename file A
        // into a name that's about to be replaced by another file.
        plan.sort_by(|a, b| b.0.cmp(&a.0));
        for (src, dst) in plan {
            std::fs::rename(archive_dir.join(&src), archive_dir.join(&dst))?;
        }
        Ok(())
    }
}

impl MigrationStep for Migration {
    fn from_version(&self) -> u8 {
        1
    }
    fn to_version(&self) -> u8 {
        2
    }
    fn migrate(&self, archive_dir: &Path) -> ArchiveResult<()> {
        let mut catalog = Catalog::open_for_migration(
            archive_dir,
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(crate::catalog::SystemEpochClock),
            None,
            0,
        )?;
        let mut records: Vec<(
            i64,
            i64,
            i32,
            i32,
            aeron_archive_codecs::messages::types::RecordingState,
        )> = Vec::new();
        catalog.for_each(|_, header, descriptor| {
            records.push((
                descriptor.recording_id,
                descriptor.start_position,
                descriptor.term_buffer_length,
                descriptor.segment_file_length,
                header.state,
            ));
        })?;
        for (rec_id, start_pos, term_len, seg_len, state) in records {
            if matches!(
                state,
                aeron_archive_codecs::messages::types::RecordingState::Invalid
            ) {
                continue;
            }
            Self::migrate_recording(archive_dir, rec_id, start_pos, term_len, seg_len)?;
        }
        catalog.set_version(compose(2, 0, 0))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn no_op_when_term_equals_segment() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("7-1024.rec"), b"").unwrap();
        Migration::migrate_recording(dir.path(), 7, 0, 64 * 1024, 64 * 1024).unwrap();
        assert!(dir.path().join("7-1024.rec").exists());
    }

    #[test]
    fn no_op_when_start_term_base_zero() {
        let dir = tempdir().unwrap();
        std::fs::write(dir.path().join("7-1024.rec"), b"").unwrap();
        // start_position=0 → start_term_base_position=0 → no-op.
        Migration::migrate_recording(dir.path(), 7, 0, 64 * 1024, 128 * 1024).unwrap();
        assert!(dir.path().join("7-1024.rec").exists());
    }

    #[test]
    fn renames_when_start_term_offset() {
        let dir = tempdir().unwrap();
        // start_position = 70k → start_term_base = 64k.
        // term=64k, segment=128k → start_term_base != 0 and term != segment.
        std::fs::write(dir.path().join("7-0.rec"), b"").unwrap();
        std::fs::write(dir.path().join("7-128.rec"), b"").unwrap();
        Migration::migrate_recording(dir.path(), 7, 70 * 1024, 64 * 1024, 128 * 1024).unwrap();
        // old positions 0 and 128 → new positions 64k+0 and 64k+128.
        assert!(dir.path().join("7-65536.rec").exists());
        assert!(dir.path().join("7-65664.rec").exists());
        assert!(!dir.path().join("7-0.rec").exists());
        assert!(!dir.path().join("7-128.rec").exists());
    }
}
