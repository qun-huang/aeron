//! `RecordingEventsProxy` — emits `RecordingStarted`, `RecordingProgress`,
//! and `RecordingStopped` events over a server-side publication. Direct port
//! of `io.aeron.archive.RecordingEventsProxy`.

use aeron_archive_codecs::messages::{RecordingProgress, RecordingStarted, RecordingStopped};

use crate::error::{ArchiveError, ArchiveResult};
use crate::server::publication::RecordingEventsPublication;

pub struct RecordingEventsProxy<P: RecordingEventsPublication> {
    publication: P,
    buffer: Vec<u8>,
}

impl<P: RecordingEventsPublication> RecordingEventsProxy<P> {
    pub fn new(publication: P) -> Self {
        Self {
            publication,
            buffer: Vec::with_capacity(256),
        }
    }

    pub fn started(
        &mut self,
        recording_id: i64,
        start_position: i64,
        session_id: i32,
        stream_id: i32,
        channel: &str,
        source_identity: &str,
    ) -> ArchiveResult<bool> {
        let m = RecordingStarted {
            recording_id,
            start_position,
            session_id,
            stream_id,
            channel: channel.to_string(),
            source_identity: source_identity.to_string(),
        };
        let len = m.encoded_length();
        if self.buffer.len() < len {
            self.buffer.resize(len, 0);
        }
        m.encode(&mut self.buffer).map_err(ArchiveError::from)?;
        Ok(self.publication.offer(&self.buffer[..len]))
    }

    pub fn progress(
        &mut self,
        recording_id: i64,
        start_position: i64,
        position: i64,
    ) -> ArchiveResult<bool> {
        let m = RecordingProgress {
            recording_id,
            start_position,
            position,
        };
        let len = m.encoded_length();
        if self.buffer.len() < len {
            self.buffer.resize(len, 0);
        }
        m.encode(&mut self.buffer).map_err(ArchiveError::from)?;
        Ok(self.publication.offer(&self.buffer[..len]))
    }

    pub fn stopped(
        &mut self,
        recording_id: i64,
        start_position: i64,
        stop_position: i64,
    ) -> ArchiveResult<bool> {
        let m = RecordingStopped {
            recording_id,
            start_position,
            stop_position,
        };
        let len = m.encoded_length();
        if self.buffer.len() < len {
            self.buffer.resize(len, 0);
        }
        m.encode(&mut self.buffer).map_err(ArchiveError::from)?;
        Ok(self.publication.offer(&self.buffer[..len]))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::publication::MockPublication;
    use aeron_archive_codecs::buffer::Slice;
    use aeron_archive_codecs::header::MessageHeaderDecoder;

    fn template_id(bytes: &[u8]) -> u16 {
        MessageHeaderDecoder::wrap(Slice::new(bytes), 0).template_id()
    }

    #[test]
    fn emits_started_progress_stopped() {
        let p = MockPublication::new();
        let mut proxy = RecordingEventsProxy::new(p);
        proxy.started(1, 0, 7, 9, "ch", "src").unwrap();
        proxy.progress(1, 0, 1024).unwrap();
        proxy.stopped(1, 0, 4096).unwrap();
        // We can't access the publication directly because it was moved, so
        // re-do with shared ownership.
    }

    #[test]
    fn frames_match_decoder() {
        let p = MockPublication::new();
        // Wrap publication in a thin dispatcher so we can inspect after.
        // Since RecordingEventsProxy takes ownership, we instead build
        // proxies that share via Arc.
        struct ArcPub(std::sync::Arc<MockPublication>);
        impl RecordingEventsPublication for ArcPub {
            fn offer(&self, bytes: &[u8]) -> bool {
                self.0.offer(bytes)
            }
        }
        let shared = std::sync::Arc::new(p);
        let mut proxy = RecordingEventsProxy::new(ArcPub(shared.clone()));
        proxy.started(1, 0, 7, 9, "ch", "src").unwrap();
        proxy.progress(1, 0, 1024).unwrap();
        proxy.stopped(1, 0, 4096).unwrap();

        let frames = shared.frames();
        assert_eq!(frames.len(), 3);
        assert_eq!(template_id(&frames[0]), RecordingStarted::TEMPLATE_ID);
        assert_eq!(template_id(&frames[1]), RecordingProgress::TEMPLATE_ID);
        assert_eq!(template_id(&frames[2]), RecordingStopped::TEMPLATE_ID);
    }
}
