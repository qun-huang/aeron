//! `ReplaySession` — port of `io.aeron.archive.ReplaySession`.
//!
//! Reads recorded data from segment files via a `RecordingReader` and pushes
//! it to a target `RecordingEventsPublication` (the replay sink). The state
//! machine is `Init → Replay → Inactive`. We reuse `RecordingEventsPublication`
//! as a generic "send these bytes" sink — the wrapper trait is the same.

use std::path::Path;

use crate::error::ArchiveResult;
use crate::recording_reader::RecordingReader;
use crate::server::publication::RecordingEventsPublication;
use crate::server::session::Session;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplaySessionState {
    Init,
    Replaying,
    Inactive,
    Done,
}

pub struct ReplaySession<P: RecordingEventsPublication> {
    correlation_id: i64,
    replay_session_id: i64,
    sink: P,
    reader: RecordingReader,
    block_length_limit: usize,
    state: ReplaySessionState,
    is_aborted: bool,
    abort_reason: Option<String>,
    /// Bytes copied so far, for telemetry.
    pub bytes_replayed: u64,
    /// How many bytes were requested at construction; `i64::MAX` means
    /// "follow live".
    requested_length: i64,
    requested_position: i64,
}

impl<P: RecordingEventsPublication> ReplaySession<P> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        correlation_id: i64,
        replay_session_id: i64,
        recording_id: i64,
        archive_dir: &Path,
        start_position: i64,
        stop_position: i64,
        replay_position: i64,
        replay_length: i64,
        term_buffer_length: i32,
        segment_length: i32,
        block_length_limit: usize,
        sink: P,
    ) -> ArchiveResult<Self> {
        let reader = RecordingReader::open(
            recording_id,
            archive_dir,
            start_position,
            stop_position,
            replay_position,
            term_buffer_length,
            segment_length,
        )?;
        Ok(Self {
            correlation_id,
            replay_session_id,
            sink,
            reader,
            block_length_limit,
            state: ReplaySessionState::Init,
            is_aborted: false,
            abort_reason: None,
            bytes_replayed: 0,
            requested_length: replay_length,
            requested_position: replay_position,
        })
    }

    pub fn replay_session_id(&self) -> i64 {
        self.replay_session_id
    }

    pub fn correlation_id(&self) -> i64 {
        self.correlation_id
    }

    pub fn state(&self) -> ReplaySessionState {
        self.state
    }

    fn target_position(&self) -> Option<i64> {
        if self.requested_length < 0 || self.requested_length == i64::MAX {
            None
        } else {
            Some(self.requested_position + self.requested_length)
        }
    }

    fn replay_step(&mut self) -> ArchiveResult<usize> {
        // Decide how many bytes to read this step.
        let mut budget = self.block_length_limit;
        if let Some(target) = self.target_position() {
            let remaining = (target - self.reader.position()).max(0) as usize;
            if remaining == 0 {
                self.state = ReplaySessionState::Inactive;
                return Ok(0);
            }
            budget = budget.min(remaining);
        }
        let mut buf = vec![0u8; budget];
        let n = self.reader.read(&mut buf)?;
        if n == 0 {
            // End of recording — for unbounded replays we'd wait, for bounded
            // we transition to inactive.
            if self.reader.stop_position() != crate::error::NULL_VALUE {
                self.state = ReplaySessionState::Inactive;
            }
            return Ok(0);
        }
        if !self.sink.offer(&buf[..n]) {
            // Backpressure - try again next iteration.
            return Ok(0);
        }
        self.bytes_replayed += n as u64;
        Ok(n)
    }
}

impl<P: RecordingEventsPublication + 'static> Session for ReplaySession<P> {
    fn session_id(&self) -> i64 {
        self.replay_session_id
    }

    fn is_done(&self) -> bool {
        matches!(self.state, ReplaySessionState::Done)
    }

    fn do_work(&mut self) -> usize {
        if self.is_aborted
            && !matches!(
                self.state,
                ReplaySessionState::Inactive | ReplaySessionState::Done
            )
        {
            self.state = ReplaySessionState::Inactive;
        }
        match self.state {
            ReplaySessionState::Init => {
                self.state = ReplaySessionState::Replaying;
                1
            }
            ReplaySessionState::Replaying => self.replay_step().unwrap_or(0),
            ReplaySessionState::Inactive => {
                self.state = ReplaySessionState::Done;
                1
            }
            ReplaySessionState::Done => 0,
        }
    }

    fn abort(&mut self, reason: &str) {
        self.is_aborted = true;
        self.abort_reason = Some(reason.to_string());
    }

    fn close(&mut self) {}
}

/// Bytes-only sink for tests and as a building block for replay over an
/// abstract publication.
#[derive(Default)]
pub struct CaptureSink {
    pub bytes: parking_lot::Mutex<Vec<u8>>,
}

impl CaptureSink {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn snapshot(&self) -> Vec<u8> {
        self.bytes.lock().clone()
    }
}

impl RecordingEventsPublication for CaptureSink {
    fn offer(&self, bytes: &[u8]) -> bool {
        self.bytes.lock().extend_from_slice(bytes);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recording_writer::{build_data_frame, RecordingWriter};
    use std::sync::Arc;
    use tempfile::tempdir;

    struct ArcSink(Arc<CaptureSink>);
    impl RecordingEventsPublication for ArcSink {
        fn offer(&self, b: &[u8]) -> bool {
            self.0.offer(b)
        }
    }

    fn write_some_data(dir: &Path, recording_id: i64) -> i64 {
        let mut w = RecordingWriter::new(recording_id, 0, 0, 64 * 1024, 128 * 1024, dir, None, 0);
        w.init().unwrap();
        let f1 = build_data_frame(&[0xAA; 100], 0, 0, 0);
        let f2 = build_data_frame(&[0xBB; 200], 0, 0, 128);
        w.on_block(&f1, 0, f1.len(), 0, 0).unwrap();
        w.on_block(&f2, 0, f2.len(), 0, 0).unwrap();
        let stop = w.position();
        w.close().unwrap();
        stop
    }

    #[test]
    fn replay_full_recording() {
        let dir = tempdir().unwrap();
        let stop = write_some_data(dir.path(), 1);
        let sink = Arc::new(CaptureSink::new());
        let mut s = ReplaySession::new(
            42,
            7,
            1,
            dir.path(),
            0,
            stop,
            0,
            stop,
            64 * 1024,
            128 * 1024,
            4096,
            ArcSink(sink.clone()),
        )
        .unwrap();
        for _ in 0..50 {
            s.do_work();
            if s.is_done() {
                break;
            }
        }
        assert!(s.is_done());
        let captured = sink.snapshot();
        assert_eq!(captured.len(), stop as usize);
    }

    #[test]
    fn replay_with_bounded_length_stops_at_limit() {
        let dir = tempdir().unwrap();
        let stop = write_some_data(dir.path(), 2);
        let sink = Arc::new(CaptureSink::new());
        let mut s = ReplaySession::new(
            1,
            5,
            2,
            dir.path(),
            0,
            stop,
            0,
            64,
            64 * 1024,
            128 * 1024,
            4096,
            ArcSink(sink.clone()),
        )
        .unwrap();
        for _ in 0..50 {
            s.do_work();
            if s.is_done() {
                break;
            }
        }
        assert!(s.is_done());
        // Should have replayed exactly 64 bytes.
        assert_eq!(sink.snapshot().len(), 64);
    }

    #[test]
    fn abort_stops_replay() {
        let dir = tempdir().unwrap();
        let stop = write_some_data(dir.path(), 3);
        let sink = Arc::new(CaptureSink::new());
        let mut s = ReplaySession::new(
            1,
            5,
            3,
            dir.path(),
            0,
            stop,
            0,
            stop,
            64 * 1024,
            128 * 1024,
            4096,
            ArcSink(sink.clone()),
        )
        .unwrap();
        s.do_work(); // Init → Replaying
        s.abort("user requested");
        for _ in 0..3 {
            s.do_work();
        }
        assert!(s.is_done());
    }
}
