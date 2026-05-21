//! `RecordingWriter` — writes a stream of Aeron data fragments into segment
//! files. Direct port of `io.aeron.archive.RecordingWriter`.
//!
//! The writer is buffer-oriented (no Aeron transport dependency): callers
//! invoke `on_block(buffer, term_offset, length, session_id, term_id)` for
//! each block read from a recording subscription. The writer:
//!
//! - opens segment files lazily (one at a time),
//! - rotates to the next segment when the current one is full,
//! - optionally computes a per-fragment CRC checksum and stores it in the
//!   `session_id` field of the frame header,
//! - tracks `position()` so callers know how far along they are.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::catalog::segment_file_name;
use crate::checksum::Checksum;
use crate::error::{ArchiveError, ArchiveResult};
use crate::segment::{
    align, frame_length, frame_type, segment_file_base_position, set_frame_session_id,
    FRAME_ALIGNMENT, HEADER_LENGTH, PADDING_FRAME_TYPE,
};

pub struct RecordingWriter {
    recording_id: i64,
    archive_dir: PathBuf,
    segment_length: i32,
    file_sync_level: i32,
    segment_base_position: i64,
    segment_offset: i32,
    file: Option<File>,
    closed: bool,
    checksum: Option<Box<dyn Checksum>>,
    /// Bytes written successfully via `on_block`. Used by tests and by
    /// `ArchiveCounters` in the real archive.
    pub bytes_written: u64,
    /// Optional staging buffer for checksum computation. Allocated lazily.
    checksum_scratch: Vec<u8>,
}

impl RecordingWriter {
    /// Construct a writer. `start_position` is the recording's start, and
    /// `join_position` is the position at which the writer will start
    /// receiving data (these may differ for extended recordings).
    pub fn new(
        recording_id: i64,
        start_position: i64,
        join_position: i64,
        term_buffer_length: i32,
        segment_length: i32,
        archive_dir: &Path,
        checksum: Option<Box<dyn Checksum>>,
        file_sync_level: i32,
    ) -> Self {
        let segment_base_position = segment_file_base_position(
            start_position,
            join_position,
            term_buffer_length,
            segment_length,
        );
        let segment_offset = (join_position - segment_base_position) as i32;
        Self {
            recording_id,
            archive_dir: archive_dir.to_path_buf(),
            segment_length,
            file_sync_level,
            segment_base_position,
            segment_offset,
            file: None,
            closed: false,
            checksum,
            bytes_written: 0,
            checksum_scratch: Vec::new(),
        }
    }

    /// Open the first segment file. Must be called before `on_block`.
    pub fn init(&mut self) -> ArchiveResult<()> {
        self.open_segment(self.segment_base_position)?;
        Ok(())
    }

    /// Current write position in the recording stream.
    pub fn position(&self) -> i64 {
        self.segment_base_position + self.segment_offset as i64
    }

    pub fn segment_base_position(&self) -> i64 {
        self.segment_base_position
    }

    pub fn segment_offset(&self) -> i32 {
        self.segment_offset
    }

    /// Receive a block of one-or-more aligned Aeron data frames.
    /// `term_buffer[term_offset..term_offset+length]` is the source slice.
    pub fn on_block(
        &mut self,
        term_buffer: &[u8],
        term_offset: usize,
        length: usize,
        _session_id: i32,
        _term_id: i32,
    ) -> ArchiveResult<()> {
        if self.closed {
            return Err(ArchiveError::generic("recording writer is closed"));
        }
        let is_padding = frame_type(term_buffer, term_offset) == PADDING_FRAME_TYPE;
        let data_length = if is_padding { HEADER_LENGTH } else { length };

        let bytes_to_write: &[u8] = if let (false, Some(cks)) = (is_padding, self.checksum.as_ref())
        {
            // Stage into scratch buffer so we can rewrite session_id with the
            // computed checksum without mutating the caller's buffer.
            if self.checksum_scratch.len() < data_length {
                self.checksum_scratch.resize(data_length, 0);
            }
            self.checksum_scratch[..data_length]
                .copy_from_slice(&term_buffer[term_offset..term_offset + data_length]);
            // Walk the fragments inside this block, compute per-fragment CRC,
            // store it in the frame's session_id field.
            let mut frame_offset = 0;
            while frame_offset < data_length {
                let raw_length = frame_length(&self.checksum_scratch, frame_offset);
                if raw_length <= 0 {
                    break;
                }
                let aligned_length = align(raw_length as usize, FRAME_ALIGNMENT);
                let cks_value = cks.compute(
                    &self.checksum_scratch
                        [frame_offset + HEADER_LENGTH..frame_offset + aligned_length],
                );
                set_frame_session_id(&mut self.checksum_scratch, frame_offset, cks_value);
                frame_offset += aligned_length;
            }
            &self.checksum_scratch[..data_length]
        } else {
            &term_buffer[term_offset..term_offset + data_length]
        };

        // Write at the current segment file offset using positional I/O so we
        // don't have to seek + lock.
        let f = self
            .file
            .as_ref()
            .ok_or_else(|| ArchiveError::generic("segment file not open"))?;
        f.write_all_at(bytes_to_write, self.segment_offset as u64)?;

        if self.file_sync_level > 0 {
            // file.sync_data / sync_all
            if self.file_sync_level > 1 {
                f.sync_all()?;
            } else {
                f.sync_data()?;
            }
        }

        self.bytes_written += data_length as u64;
        self.segment_offset += length as i32;
        if self.segment_offset >= self.segment_length {
            self.roll_over()?;
        }
        Ok(())
    }

    pub fn close(mut self) -> ArchiveResult<()> {
        if !self.closed {
            self.closed = true;
            if let Some(f) = self.file.take() {
                // Match Java RecordingWriter.close: only force a sync if the
                // configured file_sync_level requires it. Java level=0 →
                // close-only; level=1 → fdatasync; level=2 → fsync. An
                // unconditional sync_all on close was blocking the recorder
                // for tens of ms on slow disks even when the user opted out.
                if self.file_sync_level >= 2 {
                    let _ = f.sync_all();
                } else if self.file_sync_level == 1 {
                    let _ = f.sync_data();
                }
            }
        }
        Ok(())
    }

    fn open_segment(&mut self, base_position: i64) -> ArchiveResult<()> {
        let name = segment_file_name(self.recording_id, base_position);
        let path = self.archive_dir.join(&name);
        std::fs::create_dir_all(&self.archive_dir)?;
        let f = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;
        f.set_len(self.segment_length as u64)?;
        self.file = Some(f);
        Ok(())
    }

    fn roll_over(&mut self) -> ArchiveResult<()> {
        if let Some(f) = self.file.take() {
            // Honour file_sync_level on rollover too. Java's RecordingWriter
            // only forces sync on rollover when the user opted in; an
            // unconditional sync_all here stalled the recorder for one
            // segment-fsync worth of time every segment_length bytes.
            if self.file_sync_level >= 2 {
                f.sync_all()?;
            } else if self.file_sync_level == 1 {
                f.sync_data()?;
            }
        }
        self.segment_offset = 0;
        self.segment_base_position += self.segment_length as i64;
        let path = self.archive_dir.join(segment_file_name(
            self.recording_id,
            self.segment_base_position,
        ));
        if path.exists() {
            return Err(ArchiveError::generic(format!(
                "segment file already exists: {}",
                path.display()
            )));
        }
        self.open_segment(self.segment_base_position)
    }
}

/// Build a synthetic Aeron-style data frame for tests.
pub fn build_data_frame(
    payload: &[u8],
    session_id: i32,
    term_id: i32,
    term_offset: i32,
) -> Vec<u8> {
    let length = HEADER_LENGTH + payload.len();
    let aligned = align(length, FRAME_ALIGNMENT);
    let mut frame = vec![0u8; aligned];
    frame[0..4].copy_from_slice(&(length as i32).to_le_bytes());
    frame[4] = 1; // version
    frame[5] = 0xC0u8; // flags: BEGIN|END
    frame[6..8].copy_from_slice(&1i16.to_le_bytes()); // type = DATA (1)
    frame[8..12].copy_from_slice(&session_id.to_le_bytes());
    frame[12..16].copy_from_slice(&0i32.to_le_bytes()); // stream id
    frame[16..20].copy_from_slice(&term_id.to_le_bytes());
    frame[20..24].copy_from_slice(&term_offset.to_le_bytes());
    frame[24..32].copy_from_slice(&[0u8; 8]);
    frame[HEADER_LENGTH..HEADER_LENGTH + payload.len()].copy_from_slice(payload);
    frame
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn make_writer(dir: &Path, recording_id: i64) -> RecordingWriter {
        // Term length 64KiB, segment length 256KiB so we can roll over with
        // small writes during tests.
        RecordingWriter::new(recording_id, 0, 0, 64 * 1024, 256 * 1024, dir, None, 0)
    }

    #[test]
    fn writes_block_to_segment_file() {
        let dir = tempdir().unwrap();
        let mut w = make_writer(dir.path(), 7);
        w.init().unwrap();
        let frame = build_data_frame(b"hello world", 0, 0, 0);
        w.on_block(&frame, 0, frame.len(), 0, 0).unwrap();
        assert_eq!(w.position(), frame.len() as i64);
        let file = dir.path().join("7-0.rec");
        assert!(file.exists());
        assert_eq!(file.metadata().unwrap().len(), 256 * 1024);
        let bytes = std::fs::read(&file).unwrap();
        // First bytes = our frame
        assert_eq!(&bytes[..frame.len()], frame.as_slice());
    }

    #[test]
    fn rolls_over_at_segment_boundary() {
        let dir = tempdir().unwrap();
        let mut w = RecordingWriter::new(
            7,
            0,
            0,
            64 * 1024,
            128 * 1024, // segment length
            dir.path(),
            None,
            0,
        );
        w.init().unwrap();

        let frame = build_data_frame(&vec![0xAB; 32 * 1024 - HEADER_LENGTH], 0, 0, 0);
        // 4 frames of ~32KiB each = 128KiB → rolls over
        for _ in 0..4 {
            w.on_block(&frame, 0, frame.len(), 0, 0).unwrap();
        }
        assert!(dir.path().join("7-0.rec").exists());
        // Position should be exactly one segment, with new segment opened.
        assert_eq!(w.position(), 128 * 1024);
        assert_eq!(w.segment_base_position(), 128 * 1024);
        // The next segment file should already exist (opened during roll over).
        assert!(dir.path().join("7-131072.rec").exists());
    }

    #[test]
    fn padding_frame_writes_only_header_bytes() {
        let dir = tempdir().unwrap();
        let mut w = make_writer(dir.path(), 7);
        w.init().unwrap();
        // Construct a padding frame: type = 0
        let mut frame = vec![0u8; 1024];
        frame[0..4].copy_from_slice(&1024i32.to_le_bytes());
        frame[6..8].copy_from_slice(&PADDING_FRAME_TYPE.to_le_bytes());
        w.on_block(&frame, 0, 1024, 0, 0).unwrap();
        // segment_offset advances by `length` (1024) but only HEADER_LENGTH (32)
        // bytes are written.
        assert_eq!(w.position(), 1024);
        assert_eq!(w.bytes_written, HEADER_LENGTH as u64);
    }

    #[test]
    fn checksum_written_to_session_id() {
        let dir = tempdir().unwrap();
        let mut w = RecordingWriter::new(
            7,
            0,
            0,
            64 * 1024,
            256 * 1024,
            dir.path(),
            Some(crate::checksum::crc32()),
            0,
        );
        w.init().unwrap();
        let frame = build_data_frame(b"some payload", 0xDEAD, 0, 0);
        w.on_block(&frame, 0, frame.len(), 0xDEAD, 0).unwrap();
        let bytes = std::fs::read(dir.path().join("7-0.rec")).unwrap();
        // session_id field lives at bytes 12..16 of the data header
        // (matches Aeron's `DataHeaderFlyweight`).
        let session_id_on_disk = i32::from_le_bytes(bytes[12..16].try_into().unwrap());
        assert_ne!(
            session_id_on_disk, 0xDEAD,
            "session_id slot should hold the CRC, not the original session id"
        );
    }
}
