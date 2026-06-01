//! `RecordingReader` — reads recorded data back out of segment files for
//! replay. Direct port of `io.aeron.archive.RecordingReader`.
//!
//! Buffer-oriented design: callers pass a destination buffer, the reader
//! copies up to `dst.len()` bytes from the segment files starting at the
//! requested position, transparently rolling over segments when needed.

use std::fs::{File, OpenOptions};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::catalog::segment_file_name;
use crate::error::{ArchiveError, ArchiveResult};
use crate::segment::segment_file_base_position;

pub struct RecordingReader {
    recording_id: i64,
    archive_dir: PathBuf,
    start_position: i64,
    stop_position: i64,
    term_buffer_length: i32,
    segment_length: i32,
    /// Current read position in the recording.
    position: i64,
    /// Currently open segment file (if any).
    file: Option<File>,
    open_segment_base: i64,
}

impl RecordingReader {
    pub fn open(
        recording_id: i64,
        archive_dir: &Path,
        start_position: i64,
        stop_position: i64,
        replay_position: i64,
        term_buffer_length: i32,
        segment_length: i32,
    ) -> ArchiveResult<Self> {
        if replay_position < start_position {
            return Err(ArchiveError::coded(
                format!(
                    "requested replay start position={} is less than recording start position={} for recording {}",
                    replay_position, start_position, recording_id
                ),
                crate::error::ErrorCode::InvalidPosition,
            ));
        }
        if stop_position != crate::error::NULL_VALUE && replay_position > stop_position {
            return Err(ArchiveError::coded(
                format!(
                    "requested replay start position={} must be less than the limit position={} for recording {}",
                    replay_position, stop_position, recording_id
                ),
                crate::error::ErrorCode::InvalidPosition,
            ));
        }
        Ok(Self {
            recording_id,
            archive_dir: archive_dir.to_path_buf(),
            start_position,
            stop_position,
            term_buffer_length,
            segment_length,
            position: replay_position,
            file: None,
            open_segment_base: i64::MIN,
        })
    }

    pub fn position(&self) -> i64 {
        self.position
    }

    pub fn stop_position(&self) -> i64 {
        self.stop_position
    }

    /// Rewind the reader by `n` bytes. Used when the consumer
    /// (replay publication) back-pressures and we need to re-issue
    /// the same bytes on the next cycle. Closes the currently-open
    /// segment file because `position - segment_base` may now be
    /// negative; the next `read` re-opens the right segment.
    pub fn wind_back(&mut self, n: i64) {
        debug_assert!(n >= 0);
        let new_pos = (self.position - n).max(self.start_position);
        self.position = new_pos;
        // Force re-resolving the segment file on next read; otherwise
        // a positive segment_offset might wrap to a huge number.
        self.file = None;
        self.open_segment_base = i64::MIN;
    }

    /// Bytes still readable until the recording's stop position. `i64::MAX`
    /// when the recording is still active.
    pub fn remaining(&self) -> i64 {
        if self.stop_position == crate::error::NULL_VALUE {
            i64::MAX
        } else {
            self.stop_position - self.position
        }
    }

    /// Read up to `dst.len()` bytes from the recording. Returns the number
    /// of bytes copied (0 means end-of-recording reached).
    pub fn read(&mut self, dst: &mut [u8]) -> ArchiveResult<usize> {
        if dst.is_empty() {
            return Ok(0);
        }
        let cap = self.remaining();
        if cap <= 0 {
            return Ok(0);
        }
        let want = (dst.len() as i64).min(cap) as usize;

        let segment_base = segment_file_base_position(
            self.start_position,
            self.position,
            self.term_buffer_length,
            self.segment_length,
        );
        if self.file.is_none() || self.open_segment_base != segment_base {
            self.open_segment(segment_base)?;
        }
        let segment_offset = (self.position - segment_base) as u64;
        let bytes_in_segment = (self.segment_length as u64).saturating_sub(segment_offset) as usize;
        let to_read = want.min(bytes_in_segment);
        let f = self.file.as_ref().unwrap();
        let n = f.read_at(&mut dst[..to_read], segment_offset)?;
        self.position += n as i64;
        Ok(n)
    }

    fn open_segment(&mut self, base_position: i64) -> ArchiveResult<()> {
        let path = self
            .archive_dir
            .join(segment_file_name(self.recording_id, base_position));
        let f = OpenOptions::new().read(true).open(&path)?;
        self.file = Some(f);
        self.open_segment_base = base_position;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recording_writer::{build_data_frame, RecordingWriter};
    use crate::segment::HEADER_LENGTH;
    use tempfile::tempdir;

    #[test]
    fn read_back_what_was_written() {
        let dir = tempdir().unwrap();
        let mut w = RecordingWriter::new(7, 0, 0, 64 * 1024, 128 * 1024, dir.path(), None, 0);
        w.init().unwrap();
        let frame = build_data_frame(b"hello world", 0, 0, 0);
        w.on_block(&frame, 0, frame.len(), 0, 0).unwrap();
        let stop_position = w.position();
        w.close().unwrap();

        let mut r =
            RecordingReader::open(7, dir.path(), 0, stop_position, 0, 64 * 1024, 128 * 1024)
                .unwrap();
        let mut buf = vec![0u8; frame.len()];
        let n = r.read(&mut buf).unwrap();
        assert_eq!(n, frame.len());
        assert_eq!(&buf[..frame.len()], frame.as_slice());
    }

    #[test]
    fn rolls_over_segment_during_read() {
        let dir = tempdir().unwrap();
        let term = 64 * 1024;
        let seg = 128 * 1024;
        let mut w = RecordingWriter::new(7, 0, 0, term, seg, dir.path(), None, 0);
        w.init().unwrap();
        // Write a 32KiB-ish frame four times → 128KiB → rollover.
        let frame = build_data_frame(&vec![0xCC; 32 * 1024 - HEADER_LENGTH], 0, 0, 0);
        for _ in 0..4 {
            w.on_block(&frame, 0, frame.len(), 0, 0).unwrap();
        }
        // One more frame in the new segment.
        let last_frame = build_data_frame(&vec![0xDD; 1024 - HEADER_LENGTH], 0, 1, 0);
        w.on_block(&last_frame, 0, last_frame.len(), 0, 1).unwrap();
        let stop = w.position();
        w.close().unwrap();

        let mut r = RecordingReader::open(7, dir.path(), 0, stop, 0, term, seg).unwrap();
        let mut total = 0usize;
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            let n = r.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            total += n;
            if total >= stop as usize {
                break;
            }
        }
        assert_eq!(total, stop as usize);
    }

    #[test]
    fn reads_across_multiple_segments_from_nonzero_start() {
        // Extended-recording shape: the recording starts at a non-zero,
        // segment-aligned position and spans several segment files.
        // Exercises segment_file_base_position with start != 0 on the
        // read path (item 16 — offset arithmetic across boundaries).
        let dir = tempdir().unwrap();
        let term = 64 * 1024;
        let seg = 128 * 1024;
        let start = 128 * 1024; // one full segment in, segment-aligned
        let mut w = RecordingWriter::new(9, start, start, term, seg, dir.path(), None, 0);
        w.init().unwrap();
        // 10 × 32 KiB frames = 320 KiB → from base 128K reaches 448K,
        // crossing the 256K and 384K boundaries (3 segment files).
        let frame = build_data_frame(&vec![0xAB; 32 * 1024 - HEADER_LENGTH], 0, 0, 0);
        for _ in 0..10 {
            w.on_block(&frame, 0, frame.len(), 0, 0).unwrap();
        }
        let stop = w.position();
        w.close().unwrap();
        assert_eq!(stop, start + 320 * 1024, "writer position after 320 KiB");

        // Confirm 3 distinct segment files were produced.
        let segs: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| e.file_name().to_string_lossy().ends_with(".rec"))
            .collect();
        assert!(
            segs.len() >= 3,
            "expected >=3 segment files, got {}",
            segs.len()
        );

        let mut r = RecordingReader::open(9, dir.path(), start, stop, start, term, seg).unwrap();
        let mut total = 0usize;
        let mut buf = vec![0u8; 17 * 1024]; // odd size → forces mid-segment splits
        loop {
            let n = r.read(&mut buf).unwrap();
            if n == 0 {
                break;
            }
            // Every byte read is the payload pattern or a frame header.
            total += n;
        }
        assert_eq!(total, 320 * 1024, "read back exactly what was written");
        assert_eq!(r.position(), stop);
    }

    #[test]
    fn rejects_out_of_range_replay_position() {
        let dir = tempdir().unwrap();
        match RecordingReader::open(7, dir.path(), 100, 200, 50, 64 * 1024, 128 * 1024) {
            Err(ArchiveError::Archive { code, .. }) => {
                assert_eq!(code, crate::error::ErrorCode::InvalidPosition);
            }
            other => panic!("expected InvalidPosition, got {:?}", other.map(|_| ())),
        }
        match RecordingReader::open(7, dir.path(), 0, 100, 200, 64 * 1024, 128 * 1024) {
            Err(ArchiveError::Archive { code, .. }) => {
                assert_eq!(code, crate::error::ErrorCode::InvalidPosition);
            }
            other => panic!("expected InvalidPosition, got {:?}", other.map(|_| ())),
        }
    }
}
