//! Migration v0 → v1. Direct port of `ArchiveMigration_0_1.java`.
//!
//! v0 segment files were named `{recordingId}-{segmentIndex}.rec` where
//! `segmentIndex` is an integer counter (0, 1, 2, …). v1+ names them
//! `{recordingId}-{segmentBasePosition}.rec`. The migration walks every
//! recording in the catalog, computes
//! `segmentPosition = (segmentIndex << positionBitsToShift) + segmentBasePosition`
//! for each existing segment file, and renames it.
//!
//! After the per-recording rename pass it bumps the catalog header to
//! semantic version 1.0.0.

use std::path::Path;

use crate::catalog::{
    parse_segment_file_recording_id, segment_file_name, Catalog, RECORDING_SEGMENT_SUFFIX,
};
use crate::error::{ArchiveError, ArchiveResult};
use crate::migration::MigrationStep;
use crate::version::compose;

pub struct Migration;

impl Migration {
    fn position_bits_to_shift(segment_length: i32) -> i32 {
        // Aeron's LogBufferDescriptor.positionBitsToShift; assumes power of 2.
        (segment_length as u32).trailing_zeros() as i32
    }

    fn migrate_recording(
        archive_dir: &Path,
        recording_id: i64,
        start_position: i64,
        segment_length: i32,
    ) -> ArchiveResult<()> {
        let segment_base_position = start_position - (start_position & (segment_length - 1) as i64);
        let position_bits_to_shift = Self::position_bits_to_shift(segment_length);
        let prefix = format!("{}-", recording_id);
        let entries = std::fs::read_dir(archive_dir)?;
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let name_str = match name.to_str() {
                Some(s) => s,
                None => continue,
            };
            if !name_str.starts_with(&prefix) || !name_str.ends_with(RECORDING_SEGMENT_SUFFIX) {
                continue;
            }
            // Verify the file's recording id matches (defensive against
            // collision-ish names).
            if parse_segment_file_recording_id(name_str)? != recording_id {
                continue;
            }
            // The "position" field of a v0 file is actually a segment
            // index (an integer counter, not a stream position).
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
            let segment_index: i64 = name_str[pos_start..pos_end].parse().map_err(|_| {
                ArchiveError::InvalidAsciiNumber {
                    input: name_str.to_string(),
                }
            })?;
            let segment_position =
                (segment_index << position_bits_to_shift) + segment_base_position;
            let new_name = segment_file_name(recording_id, segment_position);
            if new_name == name_str {
                continue;
            }
            std::fs::rename(archive_dir.join(name_str), archive_dir.join(&new_name))?;
        }
        Ok(())
    }
}

impl MigrationStep for Migration {
    fn from_version(&self) -> u8 {
        0
    }
    fn to_version(&self) -> u8 {
        1
    }
    fn migrate(&self, archive_dir: &Path) -> ArchiveResult<()> {
        let mut catalog = Catalog::open_for_migration(
            archive_dir,
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(crate::catalog::SystemEpochClock),
            None,
            0,
        )?;
        // Snapshot the records since rename can affect read_dir.
        let mut records: Vec<(
            i64,
            i64,
            i32,
            aeron_archive_codecs::messages::types::RecordingState,
        )> = Vec::new();
        catalog.for_each(|_, header, descriptor| {
            records.push((
                descriptor.recording_id,
                descriptor.start_position,
                descriptor.segment_file_length,
                header.state,
            ));
        })?;
        for (rec_id, start_pos, seg_len, state) in records {
            if matches!(
                state,
                aeron_archive_codecs::messages::types::RecordingState::Invalid
            ) {
                continue;
            }
            Self::migrate_recording(archive_dir, rec_id, start_pos, seg_len)?;
        }
        // Bump header version to 1.0.0.
        catalog.set_version(compose(1, 0, 0))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn position_bits_to_shift_matches_log2() {
        assert_eq!(Migration::position_bits_to_shift(64 * 1024 * 1024), 26);
        assert_eq!(Migration::position_bits_to_shift(128 * 1024 * 1024), 27);
        assert_eq!(Migration::position_bits_to_shift(1024), 10);
    }

    #[test]
    fn renames_segment_files_using_index_to_position() {
        let dir = tempdir().unwrap();
        // Set up: recording_id=7, start_position=0, segment_length=64 (so
        // bits_to_shift=6). v0 names: "7-0.rec", "7-1.rec", "7-2.rec" →
        // v1 names: "7-0.rec", "7-64.rec", "7-128.rec".
        for i in 0..3 {
            std::fs::write(dir.path().join(format!("7-{}.rec", i)), b"").unwrap();
        }
        Migration::migrate_recording(dir.path(), 7, 0, 64).unwrap();
        assert!(dir.path().join("7-0.rec").exists());
        assert!(dir.path().join("7-64.rec").exists());
        assert!(dir.path().join("7-128.rec").exists());
        assert!(!dir.path().join("7-1.rec").exists());
        assert!(!dir.path().join("7-2.rec").exists());
    }
}
