//! `RecordingSession` — port of `io.aeron.archive.RecordingSession`.
//!
//! Drives a `RecordingWriter` from an `ImageBlockSource`, pushing
//! recording-events as it makes progress. State machine matches Java exactly:
//!
//! ```text
//!         abort()
//! INIT → RECORDING → INACTIVE → STOPPED
//!         ↑    ↓                   ↑
//!     end of stream          close cleanup
//! ```

use std::path::Path;

use crate::checksum::Checksum;
use crate::error::{ArchiveError, ArchiveResult};
use crate::recording_writer::RecordingWriter;
use crate::server::counter::Counter;
use crate::server::image::ImageBlockSource;
use crate::server::publication::RecordingEventsPublication;
use crate::server::recording_events_proxy::RecordingEventsProxy;
use crate::server::session::Session;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordingSessionState {
    Init,
    Recording,
    Inactive,
    Stopped,
}

pub struct RecordingSession<I: ImageBlockSource, P: RecordingEventsPublication> {
    correlation_id: i64,
    recording_id: i64,
    original_channel: String,
    stream_id: i32,
    source_identity: String,
    block_length_limit: usize,
    image: I,
    /// Position counter publishing how much has been recorded.
    position: Counter,
    writer: RecordingWriter,
    /// Optional events proxy. `None` disables progress events.
    events: Option<RecordingEventsProxy<P>>,
    state: RecordingSessionState,
    is_aborted: bool,
    abort_reason: Option<String>,
    error_message: Option<String>,
    is_auto_stop: bool,
    progress_event_position: i64,
}

impl<I: ImageBlockSource, P: RecordingEventsPublication> RecordingSession<I, P> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        correlation_id: i64,
        recording_id: i64,
        start_position: i64,
        segment_length: i32,
        original_channel: &str,
        stream_id: i32,
        source_identity: &str,
        image: I,
        archive_dir: &Path,
        events: Option<RecordingEventsProxy<P>>,
        is_auto_stop: bool,
        checksum: Option<Box<dyn Checksum>>,
        file_io_max_length: i32,
        file_sync_level: i32,
    ) -> Self {
        let join_position = image.join_position();
        let term_buffer_length = image.term_buffer_length();
        let block_length_limit = (term_buffer_length as usize).min(file_io_max_length as usize);
        let writer = RecordingWriter::new(
            recording_id,
            start_position,
            join_position,
            term_buffer_length,
            segment_length,
            archive_dir,
            checksum,
            file_sync_level,
        );
        Self {
            correlation_id,
            recording_id,
            original_channel: original_channel.to_string(),
            stream_id,
            source_identity: source_identity.to_string(),
            block_length_limit,
            image,
            position: Counter::with_value(join_position),
            writer,
            events,
            state: RecordingSessionState::Init,
            is_aborted: false,
            abort_reason: None,
            error_message: None,
            is_auto_stop,
            progress_event_position: join_position,
        }
    }

    pub fn correlation_id(&self) -> i64 {
        self.correlation_id
    }
    pub fn recording_id(&self) -> i64 {
        self.recording_id
    }
    pub fn state(&self) -> RecordingSessionState {
        self.state
    }
    pub fn is_auto_stop(&self) -> bool {
        self.is_auto_stop
    }
    pub fn position_counter(&self) -> Counter {
        self.position.clone()
    }
    pub fn recorded_position(&self) -> i64 {
        if self.position.is_closed() {
            crate::error::NULL_VALUE
        } else {
            self.position.get()
        }
    }
    pub fn error_message(&self) -> Option<&str> {
        self.error_message.as_deref()
    }

    fn enter_state(&mut self, new_state: RecordingSessionState) {
        self.state = new_state;
    }

    fn init_step(&mut self) -> ArchiveResult<usize> {
        self.writer.init()?;
        if let Some(ev) = self.events.as_mut() {
            ev.started(
                self.recording_id,
                self.image.join_position(),
                self.image.session_id(),
                self.stream_id,
                &self.original_channel,
                &self.source_identity,
            )?;
        }
        self.enter_state(RecordingSessionState::Recording);
        Ok(1)
    }

    fn record_step(&mut self) -> ArchiveResult<usize> {
        // Single iteration: try to consume one block.
        let block_length_limit = self.block_length_limit;
        let writer = &mut self.writer;
        let position = &self.position;
        let mut write_err: Option<ArchiveError> = None;
        let consumed = self
            .image
            .block_poll(block_length_limit, &mut |buf, off, len, sid, tid| {
                if write_err.is_some() {
                    return;
                }
                if let Err(e) = writer.on_block(buf, off, len, sid, tid) {
                    write_err = Some(e);
                } else {
                    position.set(writer.position());
                }
            });
        if let Some(e) = write_err {
            self.error_message = Some(e.to_string());
            self.enter_state(RecordingSessionState::Inactive);
            return Err(e);
        }
        // If we wrote anything, emit a progress event for the new position.
        if consumed > 0 {
            if let Some(ev) = self.events.as_mut() {
                let new_pos = self.position.get();
                if new_pos != self.progress_event_position {
                    ev.progress(self.recording_id, self.image.join_position(), new_pos)?;
                    self.progress_event_position = new_pos;
                }
            }
        }
        // End-of-stream / closed image → become inactive.
        if self.image.is_end_of_stream() || self.image.is_closed() {
            self.enter_state(RecordingSessionState::Inactive);
        }
        Ok(consumed.min(1))
    }

    fn inactive_step(&mut self) -> ArchiveResult<usize> {
        // Final step: emit a stopped event and transition to Stopped.
        if let Some(ev) = self.events.as_mut() {
            ev.stopped(
                self.recording_id,
                self.image.join_position(),
                self.position.get_plain(),
            )?;
        }
        self.enter_state(RecordingSessionState::Stopped);
        Ok(1)
    }
}

impl<I: ImageBlockSource + Send, P: RecordingEventsPublication + 'static> Session
    for RecordingSession<I, P>
{
    fn session_id(&self) -> i64 {
        self.recording_id
    }

    fn is_done(&self) -> bool {
        matches!(self.state, RecordingSessionState::Stopped)
    }

    fn do_work(&mut self) -> usize {
        if self.is_aborted
            && !matches!(
                self.state,
                RecordingSessionState::Inactive | RecordingSessionState::Stopped
            )
        {
            self.enter_state(RecordingSessionState::Inactive);
            self.error_message = self.abort_reason.clone();
        }
        let mut work = 0;
        let result = match self.state {
            RecordingSessionState::Init => self.init_step(),
            RecordingSessionState::Recording => self.record_step(),
            RecordingSessionState::Inactive => self.inactive_step(),
            RecordingSessionState::Stopped => Ok(0),
        };
        match result {
            Ok(n) => work += n,
            Err(_e) => {
                // Error already captured in error_message via record_step;
                // session will transition through Inactive→Stopped.
                self.enter_state(RecordingSessionState::Inactive);
            }
        }
        work
    }

    fn abort(&mut self, reason: &str) {
        self.is_aborted = true;
        self.abort_reason = Some(reason.to_string());
    }

    fn close(&mut self) {
        self.position.close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::recording_writer::build_data_frame;
    use crate::server::image::MockImage;
    use crate::server::publication::MockPublication;
    use std::sync::Arc;
    use tempfile::tempdir;

    struct ArcPub(Arc<MockPublication>);
    impl RecordingEventsPublication for ArcPub {
        fn offer(&self, bytes: &[u8]) -> bool {
            self.0.offer(bytes)
        }
    }

    fn make_session(
        dir: &Path,
        events_pub: Option<Arc<MockPublication>>,
    ) -> RecordingSession<MockImage, ArcPub> {
        let mut img = MockImage::new(0, 64 * 1024, 7);
        // Push two blocks of data to record.
        let f1 = build_data_frame(b"frame-1", 7, 0, 0);
        let f2 = build_data_frame(b"frame-2", 7, 0, 32);
        img.push_block(f1);
        img.push_block(f2);
        img.end_of_stream();
        RecordingSession::new(
            1,
            42,
            0,
            128 * 1024,
            "aeron:udp",
            9,
            "src",
            img,
            dir,
            events_pub.map(|p| RecordingEventsProxy::new(ArcPub(p))),
            false,
            None,
            64 * 1024,
            0,
        )
    }

    #[test]
    fn drives_state_machine_to_completion() {
        let dir = tempdir().unwrap();
        let mut s = make_session(dir.path(), None);
        // do_work in INIT → opens segment file, transitions to RECORDING.
        assert_eq!(s.state(), RecordingSessionState::Init);
        s.do_work();
        assert_eq!(s.state(), RecordingSessionState::Recording);

        // Two blocks to consume; do_work consumes one at a time.
        s.do_work();
        s.do_work();
        // Third do_work sees end_of_stream and transitions to Inactive.
        s.do_work();
        assert!(matches!(
            s.state(),
            RecordingSessionState::Inactive | RecordingSessionState::Stopped
        ));
        // Final do_work: Inactive → Stopped
        s.do_work();
        assert_eq!(s.state(), RecordingSessionState::Stopped);
        assert!(s.is_done());
    }

    #[test]
    fn emits_started_progress_stopped_events() {
        let dir = tempdir().unwrap();
        let pub_ = Arc::new(MockPublication::new());
        let mut s = make_session(dir.path(), Some(pub_.clone()));
        for _ in 0..6 {
            s.do_work();
            if s.is_done() {
                break;
            }
        }
        let frames = pub_.frames();
        // We expect: started, progress (or several), stopped.
        assert!(!frames.is_empty());
        let started_id = aeron_archive_codecs::messages::RecordingStarted::TEMPLATE_ID;
        let stopped_id = aeron_archive_codecs::messages::RecordingStopped::TEMPLATE_ID;
        let first_template = aeron_archive_codecs::header::MessageHeaderDecoder::wrap(
            aeron_archive_codecs::buffer::Slice::new(&frames[0]),
            0,
        )
        .template_id();
        assert_eq!(first_template, started_id);
        let last_template = aeron_archive_codecs::header::MessageHeaderDecoder::wrap(
            aeron_archive_codecs::buffer::Slice::new(frames.last().unwrap()),
            0,
        )
        .template_id();
        assert_eq!(last_template, stopped_id);
    }

    #[test]
    fn abort_drives_to_inactive() {
        let dir = tempdir().unwrap();
        let mut s = make_session(dir.path(), None);
        s.do_work(); // INIT → RECORDING
        s.abort("test abort");
        s.do_work(); // RECORDING → INACTIVE (because is_aborted)
        s.do_work(); // INACTIVE → STOPPED
        assert!(s.is_done());
    }
}
