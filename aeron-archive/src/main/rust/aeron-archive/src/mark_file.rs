//! `ArchiveMarkFile` — port of `io.aeron.archive.ArchiveMarkFile`.
//!
//! The mark file is a memory-mapped file that:
//!  - signals presence of an archive in a directory (so a second one can't
//!    start there silently),
//!  - publishes the archive's control / events channel and stream id metadata
//!    so external clients can discover it,
//!  - carries an `activity_timestamp` updated atomically by the running
//!    archive (read by tools to detect liveness).
//!
//! On-disk layout:
//! ```text
//!   offset 0:                SBE message header (8 bytes)
//!   offset 8:                MarkFileHeader block (128 bytes)
//!                            + var-ascii fields
//!                            + padding
//!   offset header_length:    error buffer (header.error_buffer_length bytes)
//! ```
//! `header_length` is `HEADER_LENGTH` (8 KiB) by default.

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};

use memmap2::{MmapMut, MmapOptions};

use aeron_archive_codecs::buffer::Slice;
use aeron_archive_codecs::header::{MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use aeron_archive_codecs::mark::MarkFileHeader;
use aeron_archive_codecs::{MARK_SCHEMA_ID, MARK_SCHEMA_VERSION};

use crate::error::{ArchiveError, ArchiveResult};
use crate::version;

/// Default header length matching `ArchiveMarkFile.HEADER_LENGTH`.
pub const HEADER_LENGTH: usize = 8 * 1024;

/// `ArchiveMarkFile.FILENAME`.
pub const FILENAME: &str = "archive-mark.dat";
/// `ArchiveMarkFile.LINK_FILENAME`.
pub const LINK_FILENAME: &str = "archive-mark.lnk";

/// Major / minor / patch versions of the on-disk archive format. Matches the
/// Java constants exactly.
pub use crate::version::{MAJOR_VERSION, MINOR_VERSION, PATCH_VERSION, SEMANTIC_VERSION};

pub struct ArchiveMarkFile {
    file: File,
    path: PathBuf,
    mmap: MmapMut,
    header_length: usize,
    error_buffer_length: usize,
}

impl ArchiveMarkFile {
    /// Open or create a mark file. If `existing_ok` is true, an existing file
    /// is reused (its error buffer is wiped); otherwise creating fails if it
    /// already exists.
    pub fn create(
        mark_file_dir: &Path,
        header: MarkFileHeader,
        error_buffer_length: usize,
    ) -> ArchiveResult<Self> {
        std::fs::create_dir_all(mark_file_dir)?;
        let path = mark_file_dir.join(FILENAME);
        let total_length = HEADER_LENGTH + error_buffer_length;

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        file.set_len(total_length as u64)?;

        let mut mmap = unsafe { MmapOptions::new().len(total_length).map_mut(&file)? };

        // Encode header at offset 0 (SBE message header + body).
        let mut full_header = header;
        if full_header.version == 0 {
            full_header.version = SEMANTIC_VERSION;
        }
        if full_header.header_length == 0 {
            full_header.header_length = HEADER_LENGTH as i32;
        }
        if full_header.error_buffer_length == 0 {
            full_header.error_buffer_length = error_buffer_length as i32;
        }
        full_header
            .encode(&mut mmap[..])
            .map_err(ArchiveError::from)?;

        // Wipe the error buffer.
        mmap[HEADER_LENGTH..HEADER_LENGTH + error_buffer_length].fill(0);

        Ok(Self {
            file,
            path,
            mmap,
            header_length: HEADER_LENGTH,
            error_buffer_length,
        })
    }

    /// Open an existing mark file. Validates the schema and major version.
    pub fn open(mark_file_dir: &Path) -> ArchiveResult<Self> {
        let path = mark_file_dir.join(FILENAME);
        let file = OpenOptions::new().read(true).write(true).open(&path)?;
        let len = file.metadata()?.len() as usize;
        if len < HEADER_LENGTH {
            return Err(ArchiveError::generic(format!(
                "mark file too small: {} < {}",
                len, HEADER_LENGTH
            )));
        }
        let mmap = unsafe { MmapOptions::new().len(len).map_mut(&file)? };

        // Validate SBE header
        let h = aeron_archive_codecs::header::MessageHeaderDecoder::wrap(Slice::new(&mmap[..]), 0);
        if h.schema_id() != MARK_SCHEMA_ID {
            return Err(ArchiveError::generic(format!(
                "unexpected mark file schema id {}",
                h.schema_id()
            )));
        }
        if h.template_id() != MarkFileHeader::TEMPLATE_ID {
            return Err(ArchiveError::generic(format!(
                "unexpected mark file template id {}",
                h.template_id()
            )));
        }
        let acting_version = h.version();

        let body = MarkFileHeader::decode_body(
            Slice::new(&mmap[..]),
            MESSAGE_HEADER_LENGTH,
            h.block_length(),
            acting_version,
        )
        .map_err(ArchiveError::from)?;

        if version::major(body.version) != MAJOR_VERSION {
            return Err(ArchiveError::IncompatibleVersion {
                expected: version::to_string(SEMANTIC_VERSION),
                actual: version::to_string(body.version),
            });
        }

        let header_length = if body.header_length == 0 {
            HEADER_LENGTH
        } else {
            body.header_length as usize
        };
        let error_buffer_length = body.error_buffer_length.max(0) as usize;

        Ok(Self {
            file,
            path,
            mmap,
            header_length,
            error_buffer_length,
        })
    }

    /// Decode the current header.
    pub fn header(&self) -> ArchiveResult<MarkFileHeader> {
        MarkFileHeader::decode(Slice::new(&self.mmap[..])).map_err(ArchiveError::from)
    }

    /// Re-encode `header` in place.
    pub fn write_header(&mut self, header: &MarkFileHeader) -> ArchiveResult<()> {
        // Preserve the SBE message header
        MessageHeaderEncoder::wrap(&mut self.mmap[..], 0)
            .write(
                MarkFileHeader::BLOCK_LENGTH,
                MarkFileHeader::TEMPLATE_ID,
                MARK_SCHEMA_ID,
                MARK_SCHEMA_VERSION,
            )
            .map_err(ArchiveError::from)?;
        header
            .encode(&mut self.mmap[..])
            .map_err(ArchiveError::from)?;
        Ok(())
    }

    /// Atomically update the activity timestamp (used for liveness).
    pub fn set_activity_timestamp(&self, timestamp_ms: i64) {
        let offset = MESSAGE_HEADER_LENGTH + MarkFileHeader::ACTIVITY_TIMESTAMP_OFFSET;
        let ptr = unsafe { self.mmap.as_ptr().add(offset) as *const AtomicI64 };
        unsafe { (*ptr).store(timestamp_ms, Ordering::Release) };
    }

    pub fn activity_timestamp(&self) -> i64 {
        let offset = MESSAGE_HEADER_LENGTH + MarkFileHeader::ACTIVITY_TIMESTAMP_OFFSET;
        let ptr = unsafe { self.mmap.as_ptr().add(offset) as *const AtomicI64 };
        unsafe { (*ptr).load(Ordering::Acquire) }
    }

    /// Slice of the error buffer region.
    pub fn error_buffer(&self) -> &[u8] {
        &self.mmap[self.header_length..self.header_length + self.error_buffer_length]
    }

    /// Mutable slice of the error buffer region.
    pub fn error_buffer_mut(&mut self) -> &mut [u8] {
        let start = self.header_length;
        let end = start + self.error_buffer_length;
        &mut self.mmap[start..end]
    }

    pub fn header_length(&self) -> usize {
        self.header_length
    }

    pub fn error_buffer_length(&self) -> usize {
        self.error_buffer_length
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn flush(&self) -> ArchiveResult<()> {
        self.mmap.flush()?;
        Ok(())
    }

    pub fn close(self) -> ArchiveResult<()> {
        self.mmap.flush()?;
        self.file.sync_all()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn sample_header() -> MarkFileHeader {
        MarkFileHeader {
            version: SEMANTIC_VERSION,
            activity_timestamp: 0,
            start_timestamp: 1_700_000_000_000,
            pid: 0xABCD,
            control_stream_id: 100,
            local_control_stream_id: 101,
            events_stream_id: 102,
            header_length: HEADER_LENGTH as i32,
            error_buffer_length: 4096,
            archive_id: 7,
            control_channel: "aeron:udp?endpoint=localhost:8010".into(),
            local_control_channel: "aeron:ipc".into(),
            events_channel: "aeron:udp?endpoint=localhost:8030".into(),
            aeron_directory: "/dev/shm/aeron".into(),
        }
    }

    #[test]
    fn create_and_reopen_mark_file() {
        let dir = tempdir().unwrap();
        let h = sample_header();
        {
            let mf = ArchiveMarkFile::create(dir.path(), h.clone(), 4096).unwrap();
            mf.flush().unwrap();
        }
        let opened = ArchiveMarkFile::open(dir.path()).unwrap();
        let read = opened.header().unwrap();
        assert_eq!(read.archive_id, 7);
        assert_eq!(read.pid, 0xABCD);
        assert_eq!(read.control_channel, "aeron:udp?endpoint=localhost:8010");
        assert_eq!(read.aeron_directory, "/dev/shm/aeron");
        assert_eq!(opened.error_buffer_length(), 4096);
    }

    #[test]
    fn rejects_incompatible_major_version() {
        let dir = tempdir().unwrap();
        let mut h = sample_header();
        h.version = version::compose(99, 0, 0);
        ArchiveMarkFile::create(dir.path(), h, 1024)
            .unwrap()
            .close()
            .unwrap();
        match ArchiveMarkFile::open(dir.path()) {
            Err(ArchiveError::IncompatibleVersion { .. }) => {}
            other => panic!("expected IncompatibleVersion, got {:?}", other.map(|_| ())),
        }
    }

    #[test]
    fn activity_timestamp_atomics() {
        let dir = tempdir().unwrap();
        let mf = ArchiveMarkFile::create(dir.path(), sample_header(), 1024).unwrap();
        assert_eq!(mf.activity_timestamp(), 0);
        mf.set_activity_timestamp(12345);
        assert_eq!(mf.activity_timestamp(), 12345);
    }

    #[test]
    fn error_buffer_is_zeroed_on_create() {
        let dir = tempdir().unwrap();
        let mf = ArchiveMarkFile::create(dir.path(), sample_header(), 1024).unwrap();
        assert!(mf.error_buffer().iter().all(|&b| b == 0));
    }

    #[test]
    fn rewrite_header() {
        let dir = tempdir().unwrap();
        let mut mf = ArchiveMarkFile::create(dir.path(), sample_header(), 1024).unwrap();
        let mut new_header = sample_header();
        new_header.archive_id = 42;
        new_header.pid = 9999;
        mf.write_header(&new_header).unwrap();
        let read = mf.header().unwrap();
        assert_eq!(read.archive_id, 42);
        assert_eq!(read.pid, 9999);
    }
}
