//! `RecordingEventsPoller` — port of
//! `io.aeron.archive.client.RecordingEventsPoller`. Decodes
//! `RecordingStarted` (101), `RecordingProgress` (102), and
//! `RecordingStopped` (103) from the recording events stream.

use aeron_archive_codecs::buffer::Slice;
use aeron_archive_codecs::header::MessageHeaderDecoder;
use aeron_archive_codecs::messages::{RecordingProgress, RecordingStarted, RecordingStopped};
use aeron_archive_codecs::SCHEMA_ID;

use crate::client::transport::FragmentSource;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RecordingEvent {
    Started(RecordingStarted),
    Progress(RecordingProgress),
    Stopped(RecordingStopped),
    Unknown { template_id: u16, body: Vec<u8> },
}

#[derive(Default)]
pub struct RecordingEventsPoller {
    last: Option<RecordingEvent>,
    fragments_consumed: usize,
}

impl RecordingEventsPoller {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn poll<S: FragmentSource>(&mut self, source: &S, fragment_limit: usize) -> usize {
        let mut last_event: Option<RecordingEvent> = None;
        let n = source.poll(fragment_limit, |frame| {
            last_event = Some(decode_recording_event(frame));
        });
        self.fragments_consumed += n;
        if let Some(ev) = last_event {
            self.last = Some(ev);
        }
        n
    }

    pub fn last_event(&self) -> Option<&RecordingEvent> {
        self.last.as_ref()
    }

    pub fn fragments_consumed(&self) -> usize {
        self.fragments_consumed
    }
}

pub fn decode_recording_event(frame: &[u8]) -> RecordingEvent {
    let h = MessageHeaderDecoder::wrap(Slice::new(frame), 0);
    if h.schema_id() != SCHEMA_ID {
        return RecordingEvent::Unknown {
            template_id: h.template_id(),
            body: frame.to_vec(),
        };
    }
    match h.template_id() {
        RecordingStarted::TEMPLATE_ID => RecordingStarted::decode(Slice::new(frame))
            .map(RecordingEvent::Started)
            .unwrap_or(RecordingEvent::Unknown {
                template_id: RecordingStarted::TEMPLATE_ID,
                body: frame.to_vec(),
            }),
        RecordingProgress::TEMPLATE_ID => RecordingProgress::decode(Slice::new(frame))
            .map(RecordingEvent::Progress)
            .unwrap_or(RecordingEvent::Unknown {
                template_id: RecordingProgress::TEMPLATE_ID,
                body: frame.to_vec(),
            }),
        RecordingStopped::TEMPLATE_ID => RecordingStopped::decode(Slice::new(frame))
            .map(RecordingEvent::Stopped)
            .unwrap_or(RecordingEvent::Unknown {
                template_id: RecordingStopped::TEMPLATE_ID,
                body: frame.to_vec(),
            }),
        other => RecordingEvent::Unknown {
            template_id: other,
            body: frame.to_vec(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::transport::ReplayFragmentSource;

    fn frame_started() -> Vec<u8> {
        let m = RecordingStarted {
            recording_id: 1,
            start_position: 0,
            session_id: 7,
            stream_id: 9,
            channel: "ch".into(),
            source_identity: "src".into(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        buf
    }

    fn frame_progress(pos: i64) -> Vec<u8> {
        let m = RecordingProgress {
            recording_id: 1,
            start_position: 0,
            position: pos,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        buf
    }

    #[test]
    fn poll_decodes_each_event_type() {
        let src = ReplayFragmentSource::new();
        src.push(frame_started());
        src.push(frame_progress(1024));

        let m = RecordingStopped {
            recording_id: 1,
            start_position: 0,
            stop_position: 4096,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        src.push(buf);

        let mut p = RecordingEventsPoller::new();
        p.poll(&src, 10);
        assert!(matches!(
            p.last_event().unwrap(),
            RecordingEvent::Stopped(_)
        ));
        assert_eq!(p.fragments_consumed(), 3);
    }
}
