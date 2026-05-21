//! Migration v2 → v3. The catalog header is rewritten as an SBE-encoded
//! `CatalogHeader` block (template id 20), and per-record alignment moves
//! from a fixed 1024 to a configurable value (default `CACHE_LINE_LENGTH`).
//!
//! Direct port of `io.aeron.archive.ArchiveMigration_2_3.migrate()` for the
//! header-only portion. Per-record migration is left to the caller because
//! it requires walking and re-aligning every descriptor — a destructive
//! pass that's better done with explicit user opt-in via `ArchiveTool`.

use std::fs::OpenOptions;
use std::path::Path;

use crate::error::{ArchiveError, ArchiveResult};
use crate::migration::MigrationStep;
use crate::version::{compose, MAJOR_VERSION};
use aeron_archive_codecs::messages::catalog::CatalogHeader;

pub struct Migration;

impl MigrationStep for Migration {
    fn from_version(&self) -> u8 {
        2
    }
    fn to_version(&self) -> u8 {
        3
    }
    fn migrate(&self, archive_dir: &Path) -> ArchiveResult<()> {
        let path = archive_dir.join(crate::catalog::CATALOG_FILE_NAME);
        if !path.exists() {
            return Err(ArchiveError::generic(format!(
                "catalog file does not exist: {}",
                path.display()
            )));
        }
        let mut file = OpenOptions::new().read(true).write(true).open(&path)?;
        // The v2 catalog header was a hand-written 32-byte block (no SBE
        // header), with `version` at offset 0. Rewrite it as an SBE
        // `CatalogHeader` so v3 readers can pick it up.
        // We preserve `next_recording_id` (also at offset 0+8 = 8) and
        // synthesize alignment = 1024 (the v2 default).
        use std::io::{Read, Seek, SeekFrom, Write};
        let mut head = [0u8; 32];
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut head)?;
        let next_recording_id = i64::from_le_bytes(head[8..16].try_into().unwrap());
        let new_header = CatalogHeader {
            version: compose(MAJOR_VERSION, 0, 0),
            length: CatalogHeader::BLOCK_LENGTH as i32,
            next_recording_id,
            alignment: crate::catalog::DEFAULT_ALIGNMENT,
            reserved: 0,
        };
        let mut encoded = vec![0u8; CatalogHeader::ENCODED_LENGTH];
        new_header
            .encode(&mut encoded)
            .map_err(ArchiveError::from)?;
        file.seek(SeekFrom::Start(0))?;
        file.write_all(&encoded)?;
        file.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn rewrites_legacy_header_in_place() {
        let dir = tempdir().unwrap();
        let path = dir.path().join(crate::catalog::CATALOG_FILE_NAME);
        // Write a 4 KiB file with a hand-crafted v2-style header.
        let mut head = [0u8; 32];
        head[0..4].copy_from_slice(&compose(2, 0, 0).to_le_bytes());
        head[8..16].copy_from_slice(&77i64.to_le_bytes());
        let mut full = vec![0u8; 4096];
        full[..32].copy_from_slice(&head);
        std::fs::write(&path, &full).unwrap();

        let m = Migration;
        m.migrate(dir.path()).unwrap();

        let bytes = std::fs::read(&path).unwrap();
        let read = CatalogHeader::decode(aeron_archive_codecs::buffer::Slice::new(&bytes)).unwrap();
        assert_eq!(crate::version::major(read.version), 3);
        assert_eq!(read.next_recording_id, 77);
        assert_eq!(read.alignment, crate::catalog::DEFAULT_ALIGNMENT);
    }
}
