//! `RecordingSignalPoller` — port of
//! `io.aeron.archive.client.RecordingSignalPoller`. Decodes
//! `RecordingSignalEvent` (template 24) and any interleaved `ControlResponse`
//! frames.

use aeron_archive_codecs::messages::{
    ControlResponse, ControlResponseCode, RecordingSignal, RecordingSignalEvent,
};

use crate::client::control_response_poller::{decode_event, ControlResponseEvent};
use crate::client::transport::FragmentSource;

pub struct RecordingSignalPoller {
    control_session_id: i64,
    last_signal: Option<RecordingSignalEvent>,
    last_response: Option<ControlResponse>,
    fragments_consumed: usize,
}

impl RecordingSignalPoller {
    pub fn new(control_session_id: i64) -> Self {
        Self {
            control_session_id,
            last_signal: None,
            last_response: None,
            fragments_consumed: 0,
        }
    }

    pub fn poll<S: FragmentSource>(&mut self, source: &S, fragment_limit: usize) -> usize {
        let mut frames: Vec<Vec<u8>> = Vec::new();
        let consumed = source.poll(fragment_limit, |f| frames.push(f.to_vec()));
        self.fragments_consumed += consumed;
        for frame in frames {
            match decode_event(&frame) {
                ControlResponseEvent::SignalEvent(s) => {
                    if s.control_session_id == self.control_session_id {
                        self.last_signal = Some(s);
                    }
                }
                ControlResponseEvent::Response(r) => {
                    if r.control_session_id == self.control_session_id {
                        self.last_response = Some(r);
                    }
                }
                _ => {}
            }
        }
        consumed
    }

    pub fn last_signal(&self) -> Option<&RecordingSignalEvent> {
        self.last_signal.as_ref()
    }

    pub fn last_response(&self) -> Option<&ControlResponse> {
        self.last_response.as_ref()
    }

    pub fn fragments_consumed(&self) -> usize {
        self.fragments_consumed
    }

    /// Convenience: was the last response an ERROR-coded response?
    pub fn is_last_response_error(&self) -> bool {
        matches!(
            self.last_response.as_ref().map(|r| r.code),
            Some(ControlResponseCode::Error)
        )
    }

    /// Convenience: did the last signal indicate a START?
    pub fn is_last_signal_start(&self) -> bool {
        matches!(
            self.last_signal.as_ref().map(|s| s.signal),
            Some(RecordingSignal::Start)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::transport::ReplayFragmentSource;

    fn signal_frame(session: i64, sig: RecordingSignal) -> Vec<u8> {
        let m = RecordingSignalEvent {
            control_session_id: session,
            correlation_id: 0,
            recording_id: 1,
            subscription_id: 2,
            position: 100,
            signal: sig,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        buf
    }

    #[test]
    fn captures_matching_signal() {
        let src = ReplayFragmentSource::new();
        src.push(signal_frame(1, RecordingSignal::Start));
        let mut p = RecordingSignalPoller::new(1);
        p.poll(&src, 10);
        assert!(p.is_last_signal_start());
    }

    #[test]
    fn ignores_signals_for_other_sessions() {
        let src = ReplayFragmentSource::new();
        src.push(signal_frame(99, RecordingSignal::Start));
        let mut p = RecordingSignalPoller::new(1);
        p.poll(&src, 10);
        assert!(p.last_signal().is_none());
    }
}
