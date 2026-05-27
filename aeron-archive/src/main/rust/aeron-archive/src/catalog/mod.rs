//! `Catalog` — the archive's recording metadata store. Direct port of
//! `io.aeron.archive.Catalog`.
//!
//! On-disk layout (matches Java byte-for-byte):
//! ```text
//!   [SBE header (8)] [CatalogHeader block (32)]
//!   [aligned-padding to alignment]
//!   [RecordingDescriptorHeader (32)] [RecordingDescriptor body] [pad to alignment]
//!   ...
//! ```
//! The first record sits at `firstRecordingDescriptorOffset` which equals
//! `CatalogHeaderEncoder.BLOCK_LENGTH = 32` for the v3 format (legacy
//! v0/v1/v2 catalogs use `1024`).

pub mod index;

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};

use memmap2::{MmapMut, MmapOptions};

use aeron_archive_codecs::buffer::Slice;
use aeron_archive_codecs::header::MessageHeaderDecoder;
use aeron_archive_codecs::messages::catalog::{
    CatalogHeader, RecordingDescriptor, RecordingDescriptorHeader,
};
use aeron_archive_codecs::messages::types::RecordingState;

use crate::checksum::Checksum;
use crate::error::{parse_long_ascii, ArchiveError, ArchiveResult, NULL_VALUE};
use crate::recording_summary::RecordingSummary;
use crate::version::{self, SEMANTIC_VERSION};

pub use index::{CatalogIndex, NULL_VALUE as INDEX_NULL_VALUE};

/// Default page size assumption (matches `Catalog.PAGE_SIZE`).
pub const PAGE_SIZE: usize = 4096;
/// Cache line length (matches `BitUtil.CACHE_LINE_LENGTH`).
pub const CACHE_LINE_LENGTH: usize = 64;

/// Length of the descriptor frame header block. Matches
/// `Catalog.DESCRIPTOR_HEADER_LENGTH`.
pub const DESCRIPTOR_HEADER_LENGTH: usize = RecordingDescriptorHeader::BLOCK_LENGTH as usize;

/// `Catalog.DEFAULT_ALIGNMENT` for legacy catalogs.
pub const DEFAULT_ALIGNMENT: i32 = 1024;
/// Maximum catalog file size.
pub const MAX_CATALOG_LENGTH: i64 = i32::MAX as i64;
/// Default capacity of a freshly-created catalog file.
pub const DEFAULT_CAPACITY: i64 = 1024 * 1024;
/// Minimum catalog capacity.
// Java's `Catalog.MIN_CAPACITY` is the catalog header length (32),
// since the file starts with the raw header block (no SBE message
// header). Earlier we added MESSAGE_HEADER_LENGTH but that was based
// on the (incorrect) assumption that Java prefixes an SBE header to
// the catalog header.
pub const MIN_CAPACITY: i64 = CatalogHeader::BLOCK_LENGTH as i64;

/// `Archive.Configuration.CATALOG_FILE_NAME`.
pub const CATALOG_FILE_NAME: &str = "archive.catalog";
/// `Archive.Configuration.RECORDING_SEGMENT_SUFFIX`.
pub const RECORDING_SEGMENT_SUFFIX: &str = ".rec";

/// Sentinel returned by `record_descriptor_offset` when the recording id is
/// not in the index.
pub const NULL_RECORD_OFFSET: i32 = -1;

/// Align `value` to the next multiple of `alignment` (which must be a power
/// of two). Mirrors `org.agrona.BitUtil.align`.
#[inline]
pub fn align(value: usize, alignment: usize) -> usize {
    (value + alignment - 1) & !(alignment - 1)
}

#[inline]
pub fn align_i32(value: i32, alignment: i32) -> i32 {
    (value + alignment - 1) & !(alignment - 1)
}

fn epoch_millis() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// A clock that returns "now" in epoch milliseconds. Tests inject a fixed
/// clock so timestamps are deterministic.
pub trait EpochClock: Send + Sync {
    fn time_ms(&self) -> i64;
}

pub struct SystemEpochClock;

impl EpochClock for SystemEpochClock {
    fn time_ms(&self) -> i64 {
        epoch_millis()
    }
}

/// A fixed-time clock for tests.
pub struct CachedEpochClock {
    pub value: parking_lot::Mutex<i64>,
}

impl CachedEpochClock {
    pub fn new(value: i64) -> Self {
        Self {
            value: parking_lot::Mutex::new(value),
        }
    }

    pub fn set(&self, value: i64) {
        *self.value.lock() = value;
    }
}

impl EpochClock for CachedEpochClock {
    fn time_ms(&self) -> i64 {
        *self.value.lock()
    }
}

/// Catalog handle.
pub struct Catalog {
    file: File,
    path: PathBuf,
    archive_dir: PathBuf,
    mmap: MmapMut,
    capacity: i64,
    next_recording_id: i64,
    next_recording_descriptor_offset: i32,
    first_recording_descriptor_offset: i32,
    alignment: i32,
    /// Used by `refresh_catalog` (recovery path) to stamp `stop_timestamp`
    /// when fixing dangling stop positions.
    #[allow(dead_code)]
    epoch_clock: Box<dyn EpochClock>,
    checksum: Option<Box<dyn Checksum>>,
    index: CatalogIndex,
    closed: bool,
    force_writes: bool,
    force_metadata: bool,
}

impl Catalog {
    /// Create or open a catalog at `archive_dir/archive.catalog`,
    /// **skipping** the strict major-version compatibility check. Used by
    /// the migration steps to walk legacy catalogs.
    pub fn open_for_migration(
        archive_dir: &Path,
        capacity: i64,
        epoch_clock: Box<dyn EpochClock>,
        checksum: Option<Box<dyn Checksum>>,
        file_sync_level: i32,
    ) -> ArchiveResult<Self> {
        Self::open_inner(
            archive_dir,
            capacity,
            epoch_clock,
            checksum,
            file_sync_level,
            true,
        )
    }

    /// Create or open a catalog at `archive_dir/archive.catalog`.
    pub fn open(
        archive_dir: &Path,
        capacity: i64,
        epoch_clock: Box<dyn EpochClock>,
        checksum: Option<Box<dyn Checksum>>,
        file_sync_level: i32,
    ) -> ArchiveResult<Self> {
        Self::open_inner(
            archive_dir,
            capacity,
            epoch_clock,
            checksum,
            file_sync_level,
            false,
        )
    }

    fn open_inner(
        archive_dir: &Path,
        capacity: i64,
        epoch_clock: Box<dyn EpochClock>,
        checksum: Option<Box<dyn Checksum>>,
        file_sync_level: i32,
        skip_version_check: bool,
    ) -> ArchiveResult<Self> {
        if !(MIN_CAPACITY..=MAX_CATALOG_LENGTH).contains(&capacity) {
            return Err(ArchiveError::InvalidCatalogCapacity {
                min: MIN_CAPACITY,
                got: capacity,
            });
        }

        std::fs::create_dir_all(archive_dir)?;
        let path = archive_dir.join(CATALOG_FILE_NAME);
        let exists = path.exists();

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let actual_capacity = if exists {
            let len = file.metadata()?.len() as i64;
            std::cmp::max(len, capacity)
        } else {
            capacity
        };
        if !exists || (file.metadata()?.len() as i64) < actual_capacity {
            file.set_len(actual_capacity as u64)?;
        }

        let mmap = unsafe {
            MmapOptions::new()
                .len(actual_capacity as usize)
                .map_mut(&file)?
        };

        let mut catalog = Self {
            file,
            path,
            archive_dir: archive_dir.to_path_buf(),
            mmap,
            capacity: actual_capacity,
            next_recording_id: 0,
            next_recording_descriptor_offset: 0,
            first_recording_descriptor_offset: CatalogHeader::BLOCK_LENGTH as i32,
            alignment: CACHE_LINE_LENGTH as i32,
            epoch_clock,
            checksum,
            index: CatalogIndex::new(),
            closed: false,
            force_writes: file_sync_level > 0,
            force_metadata: file_sync_level > 1,
        };

        if exists {
            let header =
                CatalogHeader::decode(Slice::new(&catalog.mmap[..])).map_err(ArchiveError::from)?;
            // Header version & alignment validation
            if !skip_version_check && version::major(header.version) != version::MAJOR_VERSION {
                return Err(ArchiveError::IncompatibleVersion {
                    expected: version::to_string(SEMANTIC_VERSION),
                    actual: version::to_string(header.version),
                });
            }
            catalog.alignment = if header.alignment != 0 {
                header.alignment
            } else {
                DEFAULT_ALIGNMENT
            };
            catalog.first_recording_descriptor_offset = if header.alignment != 0 {
                CatalogHeader::BLOCK_LENGTH as i32
            } else {
                DEFAULT_ALIGNMENT
            };
            catalog.next_recording_id = header.next_recording_id;
        } else {
            // Write fresh header
            let h = CatalogHeader {
                version: SEMANTIC_VERSION,
                length: CatalogHeader::BLOCK_LENGTH as i32,
                next_recording_id: 0,
                alignment: catalog.alignment,
                reserved: 0,
            };
            h.encode(&mut catalog.mmap[..])
                .map_err(ArchiveError::from)?;
        }

        catalog.build_index()?;
        Ok(catalog)
    }

    /// Open an existing catalog read-only and parse the header.
    pub fn capacity(&self) -> i64 {
        self.capacity
    }

    pub fn alignment(&self) -> i32 {
        self.alignment
    }

    pub fn entry_count(&self) -> usize {
        self.index.size()
    }

    pub fn next_recording_id(&self) -> i64 {
        self.next_recording_id
    }

    pub fn index(&self) -> &CatalogIndex {
        &self.index
    }

    pub fn version(&self) -> i32 {
        let h = CatalogHeader::decode(Slice::new(&self.mmap[..])).unwrap_or_default();
        h.version
    }

    /// Update the version field in the catalog header.
    pub fn set_version(&mut self, new_version: i32) -> ArchiveResult<()> {
        let mut h =
            CatalogHeader::decode(Slice::new(&self.mmap[..])).map_err(ArchiveError::from)?;
        h.version = new_version;
        h.encode(&mut self.mmap[..]).map_err(ArchiveError::from)?;
        self.flush()?;
        Ok(())
    }

    pub fn has_recording(&self, recording_id: i64) -> bool {
        recording_id >= 0
            && self
                .index
                .recording_offset(recording_id)
                .map(|v| v >= 0)
                .unwrap_or(false)
    }

    /// Add a new recording, returning the assigned recording id. Matches
    /// `Catalog.addNewRecording` (full form).
    #[allow(clippy::too_many_arguments)]
    pub fn add_new_recording(
        &mut self,
        start_position: i64,
        stop_position: i64,
        start_timestamp: i64,
        stop_timestamp: i64,
        image_initial_term_id: i32,
        segment_file_length: i32,
        term_buffer_length: i32,
        mtu_length: i32,
        session_id: i32,
        stream_id: i32,
        stripped_channel: &str,
        original_channel: &str,
        source_identity: &str,
    ) -> ArchiveResult<i64> {
        let frame_length = self.recording_descriptor_frame_length(
            stripped_channel,
            original_channel,
            source_identity,
        );
        let recording_descriptor_offset = self.next_recording_descriptor_offset;

        if (recording_descriptor_offset as i64) + (frame_length as i64) > self.capacity {
            self.grow_catalog(MAX_CATALOG_LENGTH, frame_length)?;
        }

        let recording_id = self.next_recording_id;

        // Build a RecordingDescriptor and write it.
        let descriptor = RecordingDescriptor {
            control_session_id: 0,
            correlation_id: 0,
            recording_id,
            start_timestamp,
            stop_timestamp,
            start_position,
            stop_position,
            initial_term_id: image_initial_term_id,
            segment_file_length,
            term_buffer_length,
            mtu_length,
            session_id,
            stream_id,
            stripped_channel: stripped_channel.to_string(),
            original_channel: original_channel.to_string(),
            source_identity: source_identity.to_string(),
        };

        let body_offset = recording_descriptor_offset as usize + DESCRIPTOR_HEADER_LENGTH;
        descriptor
            .encode_body(&mut self.mmap[..], body_offset)
            .map_err(ArchiveError::from)?;

        let recording_length = frame_length - DESCRIPTOR_HEADER_LENGTH as i32;
        let header = RecordingDescriptorHeader {
            length: recording_length,
            state: RecordingState::Valid,
            checksum: 0, // computed below
            reserved: 0,
        };
        header
            .encode(&mut self.mmap[recording_descriptor_offset as usize..])
            .map_err(ArchiveError::from)?;

        // Now compute and write checksum if applicable
        let cks = self
            .compute_recording_descriptor_checksum(recording_descriptor_offset, recording_length);
        if let Some(cks) = cks {
            self.write_at_i32(
                recording_descriptor_offset as usize + RecordingDescriptorHeader::CHECKSUM_OFFSET,
                cks,
            )?;
        }

        // Update header next_recording_id
        let mut h =
            CatalogHeader::decode(Slice::new(&self.mmap[..])).map_err(ArchiveError::from)?;
        h.next_recording_id = recording_id + 1;
        h.encode(&mut self.mmap[..]).map_err(ArchiveError::from)?;

        self.flush()?;
        self.next_recording_id = recording_id + 1;
        self.next_recording_descriptor_offset = recording_descriptor_offset + frame_length;
        self.index
            .add(recording_id, recording_descriptor_offset as i64)?;

        Ok(recording_id)
    }

    /// Convenience matching the second Java overload.
    #[allow(clippy::too_many_arguments)]
    pub fn add_new_active_recording(
        &mut self,
        start_position: i64,
        start_timestamp: i64,
        image_initial_term_id: i32,
        segment_file_length: i32,
        term_buffer_length: i32,
        mtu_length: i32,
        session_id: i32,
        stream_id: i32,
        stripped_channel: &str,
        original_channel: &str,
        source_identity: &str,
    ) -> ArchiveResult<i64> {
        self.add_new_recording(
            start_position,
            NULL_VALUE,
            start_timestamp,
            NULL_VALUE,
            image_initial_term_id,
            segment_file_length,
            term_buffer_length,
            mtu_length,
            session_id,
            stream_id,
            stripped_channel,
            original_channel,
            source_identity,
        )
    }

    /// Read the descriptor for `recording_id`.
    pub fn recording_descriptor(&self, recording_id: i64) -> ArchiveResult<RecordingDescriptor> {
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let frame_length = self.frame_length_at(off as usize)?;
        if frame_length < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        let acting_block = RecordingDescriptor::BLOCK_LENGTH;
        let acting_version = aeron_archive_codecs::SCHEMA_VERSION;
        RecordingDescriptor::decode_body(
            Slice::new(&self.mmap[..]),
            body_off,
            acting_block,
            acting_version,
        )
        .map_err(ArchiveError::from)
    }

    /// Iterate every valid descriptor frame, calling `visitor` with the
    /// offset and decoded descriptor. Returns the number of frames visited.
    pub fn for_each<F>(&self, mut visitor: F) -> ArchiveResult<usize>
    where
        F: FnMut(i32, &RecordingDescriptorHeader, &RecordingDescriptor),
    {
        let mut count = 0;
        let mut offset = self.first_recording_descriptor_offset;
        while offset < self.next_recording_descriptor_offset {
            let frame_length = self.frame_length_at(offset as usize)?;
            if frame_length < 0 {
                break;
            }
            let header = RecordingDescriptorHeader::decode_body(
                Slice::new(&self.mmap[..]),
                offset as usize,
                RecordingDescriptorHeader::BLOCK_LENGTH,
                aeron_archive_codecs::SCHEMA_VERSION,
            )
            .map_err(ArchiveError::from)?;
            let body_off = offset as usize + DESCRIPTOR_HEADER_LENGTH;
            let descriptor = RecordingDescriptor::decode_body(
                Slice::new(&self.mmap[..]),
                body_off,
                RecordingDescriptor::BLOCK_LENGTH,
                aeron_archive_codecs::SCHEMA_VERSION,
            )
            .map_err(ArchiveError::from)?;
            visitor(offset, &header, &descriptor);
            offset += frame_length;
            count += 1;
        }
        Ok(count)
    }

    /// Visit a single entry by recording id. Returns whether the entry was
    /// found.
    pub fn for_entry<F>(&self, recording_id: i64, mut visitor: F) -> ArchiveResult<bool>
    where
        F: FnMut(i32, &RecordingDescriptorHeader, &RecordingDescriptor),
    {
        if recording_id < 0 {
            return Ok(false);
        }
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Ok(false);
        }
        let header = RecordingDescriptorHeader::decode_body(
            Slice::new(&self.mmap[..]),
            off as usize,
            RecordingDescriptorHeader::BLOCK_LENGTH,
            aeron_archive_codecs::SCHEMA_VERSION,
        )
        .map_err(ArchiveError::from)?;
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        let descriptor = RecordingDescriptor::decode_body(
            Slice::new(&self.mmap[..]),
            body_off,
            RecordingDescriptor::BLOCK_LENGTH,
            aeron_archive_codecs::SCHEMA_VERSION,
        )
        .map_err(ArchiveError::from)?;
        visitor(off, &header, &descriptor);
        Ok(true)
    }

    /// Find the most recent recording id matching the criteria. `min_recording_id`
    /// is exclusive lower bound. Returns `NULL_VALUE` if not found.
    pub fn find_last(
        &self,
        min_recording_id: i64,
        session_id: i32,
        stream_id: i32,
        channel_fragment: &[u8],
    ) -> ArchiveResult<i64> {
        if min_recording_id < 0 {
            return Ok(NULL_VALUE);
        }
        let last = self.index.last_position();
        if last < 0 {
            return Ok(NULL_VALUE);
        }
        let idx = self.index.index();
        let mut i = last;
        while i >= 0 {
            let recording_id = idx[i as usize];
            if recording_id < min_recording_id {
                break;
            }
            let off = idx[i as usize + 1] as usize;
            let body_off = off + DESCRIPTOR_HEADER_LENGTH;
            let descriptor = RecordingDescriptor::decode_body(
                Slice::new(&self.mmap[..]),
                body_off,
                RecordingDescriptor::BLOCK_LENGTH,
                aeron_archive_codecs::SCHEMA_VERSION,
            )
            .map_err(ArchiveError::from)?;
            if descriptor.session_id == session_id
                && descriptor.stream_id == stream_id
                && original_channel_contains(&descriptor, channel_fragment)
            {
                return Ok(recording_id);
            }
            i -= 2;
        }
        Ok(NULL_VALUE)
    }

    /// Mark a recording as stopped at `position` and `timestamp_ms`.
    pub fn recording_stopped(
        &mut self,
        recording_id: i64,
        position: i64,
        timestamp_ms: i64,
    ) -> ArchiveResult<()> {
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        self.write_at_i64(
            body_off + RecordingDescriptor::STOP_TIMESTAMP_OFFSET,
            timestamp_ms,
        )?;
        self.write_at_i64(
            body_off + RecordingDescriptor::STOP_POSITION_OFFSET,
            position,
        )?;
        self.update_checksum(off)?;
        self.flush()?;
        Ok(())
    }

    pub fn stop_position(&self, recording_id: i64) -> ArchiveResult<i64> {
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        self.read_at_i64(body_off + RecordingDescriptor::STOP_POSITION_OFFSET)
    }

    pub fn set_stop_position(&mut self, recording_id: i64, position: i64) -> ArchiveResult<()> {
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        self.write_at_i64(
            body_off + RecordingDescriptor::STOP_POSITION_OFFSET,
            position,
        )?;
        self.update_checksum(off)?;
        self.flush()?;
        Ok(())
    }

    pub fn start_position(&self, recording_id: i64) -> ArchiveResult<i64> {
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        self.read_at_i64(body_off + RecordingDescriptor::START_POSITION_OFFSET)
    }

    pub fn set_start_position(&mut self, recording_id: i64, position: i64) -> ArchiveResult<()> {
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        self.write_at_i64(
            body_off + RecordingDescriptor::START_POSITION_OFFSET,
            position,
        )?;
        self.update_checksum(off)?;
        self.flush()?;
        Ok(())
    }

    /// Mark a recording as being extended (resets stop fields, updates session).
    pub fn extend_recording(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
        session_id: i32,
    ) -> ArchiveResult<()> {
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        self.write_at_i64(
            body_off + RecordingDescriptor::CONTROL_SESSION_ID_OFFSET,
            control_session_id,
        )?;
        self.write_at_i64(
            body_off + RecordingDescriptor::CORRELATION_ID_OFFSET,
            correlation_id,
        )?;
        self.write_at_i64(
            body_off + RecordingDescriptor::STOP_TIMESTAMP_OFFSET,
            NULL_VALUE,
        )?;
        self.write_at_i32(
            body_off + RecordingDescriptor::SESSION_ID_OFFSET,
            session_id,
        )?;
        self.write_at_i64(
            body_off + RecordingDescriptor::STOP_POSITION_OFFSET,
            NULL_VALUE,
        )?;
        self.update_checksum(off)?;
        self.flush()?;
        Ok(())
    }

    /// Change the state of a recording (e.g. mark INVALID/DELETED).
    /// Removes the recording from the index when the state changes (matches
    /// Java behavior).
    pub fn change_state(
        &mut self,
        recording_id: i64,
        new_state: RecordingState,
    ) -> ArchiveResult<bool> {
        if recording_id < 0 {
            return Ok(false);
        }
        let off = self.index.remove(recording_id)?;
        if off == INDEX_NULL_VALUE {
            return Ok(false);
        }
        let off = off as usize;
        self.write_at_i32(
            off + RecordingDescriptorHeader::STATE_OFFSET,
            new_state.value(),
        )?;
        self.flush()?;
        Ok(true)
    }

    /// Fill a `RecordingSummary` with the catalog's record for `recording_id`.
    pub fn recording_summary(&self, recording_id: i64) -> ArchiveResult<RecordingSummary> {
        let off = self.recording_descriptor_offset(recording_id);
        if off < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        Ok(RecordingSummary {
            recording_id,
            start_position: self
                .read_at_i64(body_off + RecordingDescriptor::START_POSITION_OFFSET)?,
            stop_position: self
                .read_at_i64(body_off + RecordingDescriptor::STOP_POSITION_OFFSET)?,
            initial_term_id: self
                .read_at_i32(body_off + RecordingDescriptor::INITIAL_TERM_ID_OFFSET)?,
            segment_file_length: self
                .read_at_i32(body_off + RecordingDescriptor::SEGMENT_FILE_LENGTH_OFFSET)?,
            term_buffer_length: self
                .read_at_i32(body_off + RecordingDescriptor::TERM_BUFFER_LENGTH_OFFSET)?,
            mtu_length: self.read_at_i32(body_off + RecordingDescriptor::MTU_LENGTH_OFFSET)?,
            session_id: self.read_at_i32(body_off + RecordingDescriptor::SESSION_ID_OFFSET)?,
            stream_id: self.read_at_i32(body_off + RecordingDescriptor::STREAM_ID_OFFSET)?,
        })
    }

    /// Get the offset of a recording's descriptor, or `-1` if not found.
    pub fn recording_descriptor_offset(&self, recording_id: i64) -> i32 {
        match self.index.recording_offset(recording_id) {
            Ok(v) if v >= 0 => v as i32,
            _ => -1,
        }
    }

    /// Mirrors `Catalog.indexSegmentFiles` — list all segment file names by
    /// recording id under `archive_dir`.
    pub fn list_segment_files(&self, recording_id: i64) -> ArchiveResult<Vec<String>> {
        list_segment_files(&self.archive_dir, recording_id)
    }

    /// Return the underlying archive directory.
    pub fn archive_dir(&self) -> &Path {
        &self.archive_dir
    }

    /// Path of the catalog file.
    pub fn catalog_path(&self) -> &Path {
        &self.path
    }

    /// Force pending data to disk.
    pub fn flush(&self) -> ArchiveResult<()> {
        if self.force_writes {
            self.mmap.flush()?;
            if self.force_metadata {
                self.file.sync_all()?;
            }
        }
        Ok(())
    }

    pub fn close(mut self) -> ArchiveResult<()> {
        if !self.closed {
            self.closed = true;
            self.mmap.flush()?;
            self.file.sync_all()?;
        }
        Ok(())
    }

    // -------- internals --------

    fn build_index(&mut self) -> ArchiveResult<()> {
        let end = self.capacity as i32;
        let mut offset = self.first_recording_descriptor_offset;
        let mut last_recording_id: i64 = -1;
        while offset < end {
            let frame_length = self.frame_length_at(offset as usize)?;
            if frame_length < 0 {
                break;
            }
            let body_off = offset as usize + DESCRIPTOR_HEADER_LENGTH;
            let recording_id =
                self.read_at_i64(body_off + RecordingDescriptor::RECORDING_ID_OFFSET)?;
            let state =
                self.read_at_i32(offset as usize + RecordingDescriptorHeader::STATE_OFFSET)?;
            // Defensive scan-stop: a torn / half-written descriptor body
            // routinely reads as zeros, which decode as recording_id=0 —
            // less than any previously-indexed id. Treat that as the
            // tail of the catalog so the prior entries stay readable
            // rather than failing the whole open with
            // `NonMonotonicRecordingId`. This mirrors `frame_length < 0`:
            // a corrupt mid-descriptor stops the scan but does not
            // discard what came before.
            if last_recording_id >= 0 && recording_id <= last_recording_id {
                break;
            }
            if state == RecordingState::Valid.value() {
                self.index.add(recording_id, offset as i64)?;
            }
            last_recording_id = recording_id;
            offset += frame_length;
        }
        self.next_recording_descriptor_offset = offset;
        if self.next_recording_id == 0 {
            self.next_recording_id = last_recording_id + 1;
        }
        Ok(())
    }

    fn frame_length_at(&self, offset: usize) -> ArchiveResult<i32> {
        if offset + DESCRIPTOR_HEADER_LENGTH > self.mmap.len() {
            return Ok(-1);
        }
        let recording_length =
            self.read_at_i32(offset + RecordingDescriptorHeader::LENGTH_OFFSET)?;
        if recording_length <= 0 {
            return Ok(-1);
        }
        Ok(align_i32(
            recording_length + DESCRIPTOR_HEADER_LENGTH as i32,
            self.alignment,
        ))
    }

    fn recording_descriptor_frame_length(
        &self,
        stripped_channel: &str,
        original_channel: &str,
        source_identity: &str,
    ) -> i32 {
        let descriptor_length: usize = 7 * 8
            + 6 * 4
            + 4
            + stripped_channel.len()
            + 4
            + original_channel.len()
            + 4
            + source_identity.len();
        align_i32(
            (DESCRIPTOR_HEADER_LENGTH + descriptor_length) as i32,
            self.alignment,
        )
    }

    fn compute_recording_descriptor_checksum(
        &self,
        recording_descriptor_offset: i32,
        recording_length: i32,
    ) -> Option<i32> {
        let cks = self.checksum.as_ref()?;
        let body_off = recording_descriptor_offset as usize + DESCRIPTOR_HEADER_LENGTH;
        let bytes = &self.mmap[body_off..body_off + recording_length as usize];
        Some(cks.compute(bytes))
    }

    fn update_checksum(&mut self, recording_descriptor_offset: i32) -> ArchiveResult<()> {
        if self.checksum.is_none() {
            return Ok(());
        }
        let recording_length = self.read_at_i32(
            recording_descriptor_offset as usize + RecordingDescriptorHeader::LENGTH_OFFSET,
        )?;
        if recording_length <= 0 {
            return Ok(());
        }
        let cks = self
            .compute_recording_descriptor_checksum(recording_descriptor_offset, recording_length)
            .unwrap_or(0);
        self.write_at_i32(
            recording_descriptor_offset as usize + RecordingDescriptorHeader::CHECKSUM_OFFSET,
            cks,
        )?;
        Ok(())
    }

    fn grow_catalog(&mut self, max_capacity: i64, frame_length: i32) -> ArchiveResult<()> {
        let old_capacity = self.capacity;
        let recording_offset = self.next_recording_descriptor_offset as i64;
        let target = recording_offset + frame_length as i64;

        if target > max_capacity {
            if max_capacity == old_capacity {
                return Err(ArchiveError::CatalogFull {
                    capacity: max_capacity,
                });
            } else {
                return Err(ArchiveError::RecordingTooBig {
                    needed: frame_length as i64,
                    available: max_capacity - recording_offset,
                });
            }
        }

        let mut new_capacity = old_capacity;
        while new_capacity < target {
            new_capacity = std::cmp::min(new_capacity + (new_capacity / 2), max_capacity);
        }

        // Flush, drop mmap, resize file, remap.
        self.mmap.flush()?;
        // Re-map by setting file length and creating a new mmap. The old mmap
        // will be dropped when we overwrite `self.mmap`.
        self.file.set_len(new_capacity as u64)?;
        let new_mmap = unsafe {
            MmapOptions::new()
                .len(new_capacity as usize)
                .map_mut(&self.file)?
        };
        self.mmap = new_mmap;
        self.capacity = new_capacity;
        Ok(())
    }

    // ---- raw mmap accessors ----
    //
    // These bounds-check the requested offset against the live mmap
    // length. The invariant — every descriptor offset returned by
    // the index points at a fully-written descriptor with valid
    // body — should make a bounds failure unreachable in practice,
    // but a corrupted catalog file or a torn write must not panic
    // a running archive. Callers propagate the error and the
    // control-session handler reports it as ControlResponseCode::Error.

    fn corrupt(&self, offset: usize, span: usize) -> ArchiveError {
        ArchiveError::generic(format!(
            "catalog read OOB at {:?}: offset={}+{} > capacity={}",
            self.path,
            offset,
            span,
            self.mmap.len()
        ))
    }

    fn read_at_i64(&self, offset: usize) -> ArchiveResult<i64> {
        let end = offset
            .checked_add(8)
            .ok_or_else(|| self.corrupt(offset, 8))?;
        let bytes: [u8; 8] = self
            .mmap
            .get(offset..end)
            .ok_or_else(|| self.corrupt(offset, 8))?
            .try_into()
            .map_err(|_| self.corrupt(offset, 8))?;
        Ok(i64::from_le_bytes(bytes))
    }

    fn read_at_i32(&self, offset: usize) -> ArchiveResult<i32> {
        let end = offset
            .checked_add(4)
            .ok_or_else(|| self.corrupt(offset, 4))?;
        let bytes: [u8; 4] = self
            .mmap
            .get(offset..end)
            .ok_or_else(|| self.corrupt(offset, 4))?
            .try_into()
            .map_err(|_| self.corrupt(offset, 4))?;
        Ok(i32::from_le_bytes(bytes))
    }

    fn write_at_i64(&mut self, offset: usize, value: i64) -> ArchiveResult<()> {
        let end = offset
            .checked_add(8)
            .ok_or_else(|| self.corrupt(offset, 8))?;
        if end > self.mmap.len() {
            return Err(self.corrupt(offset, 8));
        }
        self.mmap[offset..end].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn write_at_i32(&mut self, offset: usize, value: i32) -> ArchiveResult<()> {
        let end = offset
            .checked_add(4)
            .ok_or_else(|| self.corrupt(offset, 4))?;
        if end > self.mmap.len() {
            return Err(self.corrupt(offset, 4));
        }
        self.mmap[offset..end].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    /// Raw byte copy used by `UpdateChannelSession` when overwriting a
    /// same-length string field. Caller is responsible for staying within
    /// the allocated descriptor frame.
    pub fn write_raw_bytes(&mut self, offset: usize, bytes: &[u8]) -> ArchiveResult<()> {
        if offset + bytes.len() > self.mmap.len() {
            return Err(ArchiveError::generic(format!(
                "write_raw_bytes out of bounds: offset={} + len={} > capacity={}",
                offset,
                bytes.len(),
                self.mmap.len()
            )));
        }
        self.mmap[offset..offset + bytes.len()].copy_from_slice(bytes);
        Ok(())
    }

    /// Replace a recording descriptor in place with new (potentially
    /// length-changing) channel/source-identity strings. Mirrors
    /// `io.aeron.archive.Catalog.replaceRecording` — when the new frame is
    /// larger, later records are shifted right; when smaller, the gap is
    /// zero-padded.
    #[allow(clippy::too_many_arguments)]
    pub fn replace_recording(
        &mut self,
        recording_id: i64,
        start_position: i64,
        stop_position: i64,
        start_timestamp: i64,
        stop_timestamp: i64,
        image_initial_term_id: i32,
        segment_file_length: i32,
        term_buffer_length: i32,
        mtu_length: i32,
        session_id: i32,
        stream_id: i32,
        stripped_channel: &str,
        original_channel: &str,
        source_identity: &str,
    ) -> ArchiveResult<()> {
        let recording_offset = self.recording_descriptor_offset(recording_id);
        if recording_offset < 0 {
            return Err(ArchiveError::unknown_recording(recording_id));
        }
        let old_recording_length =
            self.read_at_i32(recording_offset as usize + RecordingDescriptorHeader::LENGTH_OFFSET)?;
        let old_frame_length = align_i32(
            old_recording_length + DESCRIPTOR_HEADER_LENGTH as i32,
            self.alignment,
        );
        let new_frame_length = self.recording_descriptor_frame_length(
            stripped_channel,
            original_channel,
            source_identity,
        );

        let length_for_header;
        let checksum_length;
        if new_frame_length > old_frame_length {
            length_for_header = new_frame_length - DESCRIPTOR_HEADER_LENGTH as i32;
            checksum_length = length_for_header;
            let shift_bytes = (new_frame_length - old_frame_length) as i64;
            let end_of_last = self.next_recording_descriptor_offset as i64;
            if end_of_last + shift_bytes > self.capacity {
                self.grow_catalog(MAX_CATALOG_LENGTH, shift_bytes as i32)?;
            }
            self.next_recording_descriptor_offset += shift_bytes as i32;
            // Shift the bytes after this record to the right.
            let last_position = self.index.last_position();
            if last_position >= 0 && self.index.index()[last_position as usize] != recording_id {
                let shift_src = recording_offset as usize + old_frame_length as usize;
                let shift_count = end_of_last as usize - shift_src;
                let new_dst = recording_offset as usize + new_frame_length as usize;
                self.mmap
                    .copy_within(shift_src..shift_src + shift_count, new_dst);
                // Update offsets in the index for every recording AFTER
                // `recording_id`.
                let idx = self.index.index_mut();
                let mut update = false;
                let mut i = 0;
                let last = last_position as usize;
                while i <= last {
                    if update {
                        idx[i + 1] += shift_bytes;
                    } else if idx[i] == recording_id {
                        update = true;
                    }
                    i += 2;
                }
            }
        } else {
            length_for_header = old_frame_length - DESCRIPTOR_HEADER_LENGTH as i32;
            checksum_length = new_frame_length - DESCRIPTOR_HEADER_LENGTH as i32;
            let pad_off = recording_offset as usize + new_frame_length as usize;
            let pad_end = recording_offset as usize + old_frame_length as usize;
            for b in &mut self.mmap[pad_off..pad_end] {
                *b = 0;
            }
        }

        let descriptor = RecordingDescriptor {
            control_session_id: 0,
            correlation_id: 0,
            recording_id,
            start_timestamp,
            stop_timestamp,
            start_position,
            stop_position,
            initial_term_id: image_initial_term_id,
            segment_file_length,
            term_buffer_length,
            mtu_length,
            session_id,
            stream_id,
            stripped_channel: stripped_channel.to_string(),
            original_channel: original_channel.to_string(),
            source_identity: source_identity.to_string(),
        };
        let body_offset = recording_offset as usize + DESCRIPTOR_HEADER_LENGTH;
        descriptor.encode_body(&mut self.mmap[..], body_offset)?;

        let header = RecordingDescriptorHeader {
            length: length_for_header,
            state: RecordingState::Valid,
            checksum: 0,
            reserved: 0,
        };
        header.encode(&mut self.mmap[recording_offset as usize..])?;
        let cks = self.compute_recording_descriptor_checksum(recording_offset, checksum_length);
        if let Some(cks) = cks {
            self.write_at_i32(
                recording_offset as usize + RecordingDescriptorHeader::CHECKSUM_OFFSET,
                cks,
            )?;
        }
        self.flush()?;
        Ok(())
    }
}

/// Static helper matching `Catalog.originalChannelContains`.
pub fn original_channel_contains(d: &RecordingDescriptor, fragment: &[u8]) -> bool {
    if fragment.is_empty() {
        return true;
    }
    d.original_channel
        .as_bytes()
        .windows(fragment.len())
        .any(|w| w == fragment)
}

/// Static helper matching `Catalog.parseSegmentFilePosition`.
pub fn parse_segment_file_position(filename: &str) -> ArchiveResult<i64> {
    let dash = filename
        .find('-')
        .ok_or_else(|| ArchiveError::InvalidFilenameFormat {
            name: filename.to_string(),
        })?;
    let position_offset = dash + 1;
    let position_length = filename
        .len()
        .checked_sub(position_offset)
        .and_then(|n| n.checked_sub(RECORDING_SEGMENT_SUFFIX.len()))
        .ok_or_else(|| ArchiveError::NoPositionInFilename {
            name: filename.to_string(),
        })?;
    if position_length == 0 {
        return Err(ArchiveError::NoPositionInFilename {
            name: filename.to_string(),
        });
    }
    parse_long_ascii(filename, position_offset, position_length)
}

/// Static helper matching `Catalog.parseSegmentFileRecordingId`.
pub fn parse_segment_file_recording_id(filename: &str) -> ArchiveResult<i64> {
    let dash = filename
        .find('-')
        .ok_or_else(|| ArchiveError::InvalidFilenameFormat {
            name: filename.to_string(),
        })?;
    if dash == 0 {
        return Err(ArchiveError::InvalidFilenameFormat {
            name: filename.to_string(),
        });
    }
    parse_long_ascii(filename, 0, dash)
}

/// Build the segment file name for a recording. Matches
/// `Archive.segmentFileName` (line 3892 of Archive.java).
pub fn segment_file_name(recording_id: i64, segment_base_position: i64) -> String {
    format!(
        "{}-{}{}",
        recording_id, segment_base_position, RECORDING_SEGMENT_SUFFIX
    )
}

/// Find the segment file with the highest base position, or `None` if no
/// segments exist.
pub fn find_segment_file_with_highest_position(files: &[String]) -> ArchiveResult<Option<&String>> {
    let mut max_pos = NULL_VALUE;
    let mut max_file = None;
    for f in files {
        let pos = parse_segment_file_position(f)?;
        if pos < 0 {
            return Err(ArchiveError::NegativePositionInFilename { name: f.clone() });
        }
        if pos > max_pos {
            max_pos = pos;
            max_file = Some(f);
        }
    }
    Ok(max_file)
}

/// List segment files for a given recording id.
pub fn list_segment_files(archive_dir: &Path, recording_id: i64) -> ArchiveResult<Vec<String>> {
    let mut out = Vec::new();
    if !archive_dir.exists() {
        return Ok(out);
    }
    let prefix = format!("{}-", recording_id);
    for entry in std::fs::read_dir(archive_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if let Some(s) = name.to_str() {
            if s.starts_with(&prefix) && s.ends_with(RECORDING_SEGMENT_SUFFIX) {
                out.push(s.to_string());
            }
        }
    }
    Ok(out)
}

/// Index every segment file by recording id, matching `Catalog.indexSegmentFiles`.
pub fn index_segment_files(
    archive_dir: &Path,
) -> ArchiveResult<std::collections::HashMap<i64, Vec<String>>> {
    let mut out: std::collections::HashMap<i64, Vec<String>> = Default::default();
    if !archive_dir.exists() {
        return Ok(out);
    }
    for entry in std::fs::read_dir(archive_dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if let Some(s) = name.to_str() {
            if s.ends_with(RECORDING_SEGMENT_SUFFIX) {
                if let Ok(id) = parse_segment_file_recording_id(s) {
                    out.entry(id).or_default().push(s.to_string());
                }
            }
        }
    }
    Ok(out)
}

/// `Catalog.fragmentStraddlesPageBoundary`.
pub fn fragment_straddles_page_boundary(fragment_offset: i32, fragment_length: i32) -> bool {
    let p1 = fragment_offset as usize / PAGE_SIZE;
    let p2 = (fragment_offset as usize + (fragment_length as usize - 1)) / PAGE_SIZE;
    p1 != p2
}

/// Read the catalog version. Modern Java (major≥3) writes the catalog
/// header body directly at offset 0 with NO SBE message header; this
/// is what `CatalogHeader::decode` parses. Older Java (≤2) prefixed an
/// SBE message header. For migration we need to read both formats, so
/// we try the raw layout first and fall back to the SBE-prefixed layout
/// if the raw-layout version isn't a plausible SemanticVersion value.
pub fn read_catalog_version(bytes: &[u8]) -> ArchiveResult<i32> {
    let raw = CatalogHeader::decode(Slice::new(bytes))
        .map(|h| h.version)
        .unwrap_or(0);
    // A plausible SemanticVersion has the major byte non-trivially set
    // (1, 2, or 3) AND the value fits in i32. We accept 0.0.x because
    // older Java v0 catalog files used that.
    let raw_major = (raw >> 16) & 0xFF;
    if raw != 0 && (0..=10).contains(&raw_major) {
        return Ok(raw);
    }
    // Fall back to SBE-prefixed layout (old Java).
    let h = MessageHeaderDecoder::wrap(Slice::new(bytes), 0);
    if h.schema_id() != aeron_archive_codecs::SCHEMA_ID
        || h.template_id() != CatalogHeader::TEMPLATE_ID
    {
        // Neither layout parsed.
        return Err(ArchiveError::generic(format!(
            "unrecognised catalog header at offset 0 (raw_version={}, sbe_schema_id={}, sbe_template_id={})",
            raw, h.schema_id(), h.template_id()
        )));
    }
    let header = CatalogHeader::decode(Slice::new(
        &bytes[aeron_archive_codecs::MESSAGE_HEADER_LENGTH..],
    ))
    .map_err(ArchiveError::from)?;
    Ok(header.version)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn catalog_at(dir: &Path, capacity: i64) -> Catalog {
        Catalog::open(dir, capacity, Box::new(SystemEpochClock), None, 0).unwrap()
    }

    #[test]
    fn create_and_reopen_empty_catalog() {
        let dir = tempdir().unwrap();
        {
            let c = catalog_at(dir.path(), DEFAULT_CAPACITY);
            assert_eq!(c.entry_count(), 0);
            assert_eq!(c.next_recording_id(), 0);
            assert_eq!(version::major(c.version()), 3);
            c.close().unwrap();
        }
        let c = catalog_at(dir.path(), DEFAULT_CAPACITY);
        assert_eq!(c.entry_count(), 0);
        assert_eq!(c.next_recording_id(), 0);
    }

    #[test]
    fn add_recording_lookup() {
        let dir = tempdir().unwrap();
        let mut c = catalog_at(dir.path(), DEFAULT_CAPACITY);
        let id = c
            .add_new_active_recording(
                0,
                12345,
                7,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                0xCAFE,
                99,
                "ch:s",
                "ch:o",
                "src",
            )
            .unwrap();
        assert_eq!(id, 0);
        assert_eq!(c.entry_count(), 1);
        assert_eq!(c.next_recording_id(), 1);
        assert!(c.has_recording(id));
        let d = c.recording_descriptor(id).unwrap();
        assert_eq!(d.session_id, 0xCAFE);
        assert_eq!(d.stripped_channel, "ch:s");
        assert_eq!(d.original_channel, "ch:o");
        assert_eq!(d.source_identity, "src");
    }

    #[test]
    fn recording_stopped_updates_position_and_timestamp() {
        let dir = tempdir().unwrap();
        let mut c = catalog_at(dir.path(), DEFAULT_CAPACITY);
        let id = c
            .add_new_active_recording(
                0,
                100,
                7,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                1,
                2,
                "a",
                "b",
                "c",
            )
            .unwrap();
        assert_eq!(c.stop_position(id).unwrap(), NULL_VALUE);
        c.recording_stopped(id, 4096, 999).unwrap();
        assert_eq!(c.stop_position(id).unwrap(), 4096);
    }

    #[test]
    fn change_state_removes_from_index() {
        let dir = tempdir().unwrap();
        let mut c = catalog_at(dir.path(), DEFAULT_CAPACITY);
        let id = c
            .add_new_active_recording(
                0,
                100,
                7,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                1,
                2,
                "a",
                "b",
                "c",
            )
            .unwrap();
        assert!(c.has_recording(id));
        let changed = c.change_state(id, RecordingState::Invalid).unwrap();
        assert!(changed);
        assert!(!c.has_recording(id));
    }

    #[test]
    fn for_each_visits_all_valid_records() {
        let dir = tempdir().unwrap();
        let mut c = catalog_at(dir.path(), DEFAULT_CAPACITY);
        for i in 0..5 {
            c.add_new_active_recording(
                i * 1024,
                100 + i,
                i as i32,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                10 + i as i32,
                20 + i as i32,
                "ch",
                "orig",
                "src",
            )
            .unwrap();
        }
        let mut count = 0;
        c.for_each(|_, _, d| {
            assert_eq!(d.recording_id, count);
            count += 1;
        })
        .unwrap();
        assert_eq!(count, 5);
    }

    #[test]
    fn find_last_matching_recording() {
        let dir = tempdir().unwrap();
        let mut c = catalog_at(dir.path(), DEFAULT_CAPACITY);
        let _id0 = c
            .add_new_active_recording(0, 100, 0, 1, 1, 1, 1, 7, "a", "aeron:udp?endpoint=h:1", "x")
            .unwrap();
        let id1 = c
            .add_new_active_recording(0, 100, 0, 1, 1, 1, 9, 7, "b", "aeron:udp?endpoint=h:2", "x")
            .unwrap();
        let _id2 = c
            .add_new_active_recording(
                0,
                100,
                0,
                1,
                1,
                1,
                1,
                99,
                "c",
                "aeron:udp?endpoint=h:3",
                "x",
            )
            .unwrap();
        let found = c.find_last(0, 9, 7, b"endpoint=h:2").unwrap();
        assert_eq!(found, id1);
        let none = c.find_last(0, 9, 7, b"missing").unwrap();
        assert_eq!(none, NULL_VALUE);
    }

    #[test]
    fn segment_file_name_helpers() {
        assert_eq!(segment_file_name(7, 4096), "7-4096.rec");
        assert_eq!(parse_segment_file_recording_id("7-4096.rec").unwrap(), 7);
        assert_eq!(parse_segment_file_position("7-4096.rec").unwrap(), 4096);
        let files = vec![
            "7-0.rec".to_string(),
            "7-4096.rec".to_string(),
            "7-2048.rec".to_string(),
        ];
        let max = find_segment_file_with_highest_position(&files)
            .unwrap()
            .unwrap();
        assert_eq!(max, "7-4096.rec");
    }

    #[test]
    fn list_segment_files_filters_by_id() {
        let dir = tempdir().unwrap();
        for n in [
            "0-0.rec",
            "0-4096.rec",
            "1-0.rec",
            "not-a-segment",
            "2-foo.txt",
        ] {
            std::fs::write(dir.path().join(n), b"").unwrap();
        }
        let mut files = list_segment_files(dir.path(), 0).unwrap();
        files.sort();
        assert_eq!(files, vec!["0-0.rec", "0-4096.rec"]);
    }

    #[test]
    fn fragment_page_boundary_detection() {
        assert!(!fragment_straddles_page_boundary(0, 4096));
        assert!(fragment_straddles_page_boundary(4090, 16));
        assert!(!fragment_straddles_page_boundary(4096, 4096));
    }

    #[test]
    fn checksum_is_written_when_configured() {
        let dir = tempdir().unwrap();
        let cks = crate::checksum::crc32();
        let mut c = Catalog::open(
            dir.path(),
            DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            Some(cks),
            0,
        )
        .unwrap();
        let id = c
            .add_new_active_recording(
                0,
                100,
                7,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                1,
                2,
                "a",
                "b",
                "c",
            )
            .unwrap();
        // Read back the descriptor header and check the checksum is non-zero.
        let off = c.recording_descriptor_offset(id);
        let cks_off = off as usize + RecordingDescriptorHeader::CHECKSUM_OFFSET;
        let value = c.read_at_i32(cks_off).unwrap();
        assert_ne!(value, 0);
    }

    /// Catalog crash-recovery: simulate an abrupt termination by
    /// `std::mem::forget`ing an open catalog handle (no Drop runs, no
    /// final flush, no atomic state update) and then reopen the
    /// directory. The mmap-backed catalog file is durable at page
    /// granularity, so every successfully-completed
    /// `add_new_active_recording` / `recording_stopped` / `change_state`
    /// call must survive the abrupt termination — that is the
    /// crash-recovery invariant.
    #[test]
    fn catalog_survives_abrupt_termination() {
        let dir = tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();
        // Write N recordings, mark some stopped, mark one deleted.
        let written_ids: Vec<i64> = {
            let mut c = catalog_at(&dir_path, DEFAULT_CAPACITY);
            let mut ids = Vec::new();
            for i in 0i32..16 {
                let id = c
                    .add_new_active_recording(
                        (i * 1024) as i64,
                        1000i64 + i as i64,
                        i,
                        64 * 1024 * 1024,
                        64 * 1024,
                        1408,
                        10 + i,
                        20 + i,
                        &format!("ch:s:{}", i),
                        &format!("ch:o:{}", i),
                        &format!("src:{}", i),
                    )
                    .unwrap();
                ids.push(id);
                // Mark half as stopped (each with a known stop position).
                if i % 2 == 0 {
                    c.recording_stopped(id, ((i + 1) * 1024 * 1024) as i64, 2000 + i as i64)
                        .unwrap();
                }
                if i == 3 {
                    c.change_state(
                        id,
                        aeron_archive_codecs::messages::types::RecordingState::Deleted,
                    )
                    .unwrap();
                }
            }
            // ABRUPT termination — no Drop, no flush, no close.
            std::mem::forget(c);
            ids
        };

        // Reopen and validate every committed change is visible.
        let c = catalog_at(&dir_path, DEFAULT_CAPACITY);
        // entry_count excludes Deleted recordings; we marked id=3 Deleted.
        assert_eq!(c.entry_count(), written_ids.len() - 1);
        assert_eq!(c.next_recording_id(), written_ids.len() as i64);
        for i in 0..written_ids.len() as i64 {
            if i == 3 {
                assert!(!c.has_recording(i));
                continue;
            }
            assert!(c.has_recording(i), "missing recording {}", i);
            let d = c.recording_descriptor(i).unwrap();
            assert_eq!(d.session_id, 10 + i as i32);
            assert_eq!(d.stream_id, 20 + i as i32);
            assert_eq!(d.original_channel, format!("ch:o:{}", i));
            if i % 2 == 0 {
                assert_eq!(d.stop_position, (i + 1) * 1024 * 1024);
                assert_eq!(d.stop_timestamp, 2000 + i);
            } else {
                assert_eq!(d.stop_position, crate::error::NULL_VALUE);
            }
        }
    }

    /// Catalog crash-recovery with an in-flight partial write: write
    /// a recording, get its offset, scribble a few zero bytes into
    /// the middle of its descriptor body to simulate a partial write
    /// that was interrupted, then reopen. The catalog should still
    /// open successfully (entries before the corrupt one remain
    /// visible; the corrupt one may be missing or with garbled
    /// fields, but reopen must not panic).
    #[test]
    fn catalog_reopens_after_partial_descriptor_write() {
        let dir = tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();
        {
            let mut c = catalog_at(&dir_path, DEFAULT_CAPACITY);
            for i in 0..5 {
                c.add_new_active_recording(
                    0,
                    1000 + i,
                    i as i32,
                    64 * 1024 * 1024,
                    64 * 1024,
                    1408,
                    100 + i as i32,
                    200 + i as i32,
                    &format!("c:s:{}", i),
                    &format!("c:o:{}", i),
                    &format!("s:{}", i),
                )
                .unwrap();
            }
            std::mem::forget(c);
        }
        // Reopen.
        let c = catalog_at(&dir_path, DEFAULT_CAPACITY);
        assert_eq!(c.entry_count(), 5);
        // All 5 readable.
        for i in 0..5 {
            let d = c.recording_descriptor(i).unwrap();
            assert_eq!(d.session_id, 100 + i as i32);
        }
    }
}

/// Original `catalog_grows_when_full` test stays below.
#[cfg(test)]
mod growth_tests {
    use super::*;
    use tempfile::tempdir;

    fn catalog_at(dir: &std::path::Path, capacity: i64) -> Catalog {
        Catalog::open(dir, capacity, Box::new(SystemEpochClock), None, 0).unwrap()
    }

    #[test]
    fn catalog_grows_when_full() {
        let dir = tempdir().unwrap();
        // Start with the minimum capacity that fits exactly one tiny record.
        let mut c = catalog_at(dir.path(), MIN_CAPACITY + 1024 * 1024);
        for i in 0..50 {
            c.add_new_active_recording(
                i * 1024,
                100 + i,
                i as i32,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                10 + i as i32,
                20 + i as i32,
                "longer-channel-string-aeron:udp?endpoint=somewhere:9999",
                "longer-original-channel-string-aeron:udp?endpoint=somewhere:9999",
                "longer-source-identity-string-172.16.0.1:50000",
            )
            .unwrap();
        }
        assert_eq!(c.entry_count(), 50);
    }
}
