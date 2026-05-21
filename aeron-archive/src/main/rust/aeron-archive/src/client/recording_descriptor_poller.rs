//! `RecordingDescriptorPoller` — port of
//! `io.aeron.archive.client.RecordingDescriptorPoller`. Filters incoming
//! frames to `RecordingDescriptor` matching a control session +
//! correlation id, accumulates them, stops at `record_count`.

use aeron_archive_codecs::messages::RecordingDescriptor;

use crate::client::control_response_poller::{decode_event, ControlResponseEvent};
use crate::client::transport::FragmentSource;

pub struct RecordingDescriptorPoller {
    control_session_id: i64,
    correlation_id: i64,
    expected_record_count: usize,
    descriptors: Vec<RecordingDescriptor>,
    /// Last `ControlResponse` (e.g. with code `RECORDING_UNKNOWN`).
    pub last_response: Option<aeron_archive_codecs::messages::ControlResponse>,
    is_dispatch_complete: bool,
}

impl RecordingDescriptorPoller {
    pub fn new(control_session_id: i64) -> Self {
        Self {
            control_session_id,
            correlation_id: 0,
            expected_record_count: 0,
            descriptors: Vec::new(),
            last_response: None,
            is_dispatch_complete: false,
        }
    }

    /// Reset for a new request: filter on `correlation_id`, accept up to
    /// `record_count` descriptors.
    pub fn reset(&mut self, correlation_id: i64, record_count: usize) -> &mut Self {
        self.correlation_id = correlation_id;
        self.expected_record_count = record_count;
        self.descriptors.clear();
        self.last_response = None;
        self.is_dispatch_complete = false;
        self
    }

    pub fn descriptors(&self) -> &[RecordingDescriptor] {
        &self.descriptors
    }

    pub fn is_dispatch_complete(&self) -> bool {
        self.is_dispatch_complete
    }

    pub fn remaining_record_count(&self) -> usize {
        self.expected_record_count
            .saturating_sub(self.descriptors.len())
    }

    /// Drain up to `fragment_limit` fragments. Returns the number consumed.
    pub fn poll<S: FragmentSource>(&mut self, source: &S, fragment_limit: usize) -> usize {
        if self.is_dispatch_complete {
            return 0;
        }
        let mut consumed = 0;
        let target_session = self.control_session_id;
        let target_correlation = self.correlation_id;
        // Take a snapshot via internal RefCell-free pattern: collect frames
        // first so the borrow checker is happy with `self` mutation in the
        // closure.
        let mut frames: Vec<Vec<u8>> = Vec::new();
        consumed += source.poll(fragment_limit, |frame| frames.push(frame.to_vec()));
        for frame in frames {
            let ev = decode_event(&frame);
            match ev {
                ControlResponseEvent::RecordingDescriptor(d) => {
                    if d.control_session_id == target_session
                        && d.correlation_id == target_correlation
                    {
                        self.descriptors.push(d);
                        if self.descriptors.len() >= self.expected_record_count {
                            self.is_dispatch_complete = true;
                            break;
                        }
                    }
                }
                ControlResponseEvent::Response(r) => {
                    if r.control_session_id == target_session
                        && r.correlation_id == target_correlation
                    {
                        self.last_response = Some(r);
                        // RECORDING_UNKNOWN ends the dispatch
                        if let Some(resp) = &self.last_response {
                            if matches!(
                                resp.code,
                                aeron_archive_codecs::messages::ControlResponseCode::RecordingUnknown
                                    | aeron_archive_codecs::messages::ControlResponseCode::Error
                            ) {
                                self.is_dispatch_complete = true;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        consumed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::transport::ReplayFragmentSource;

    fn make_descriptor(corr_id: i64, recording_id: i64) -> Vec<u8> {
        let d = RecordingDescriptor {
            control_session_id: 1,
            correlation_id: corr_id,
            recording_id,
            stripped_channel: "ch".into(),
            original_channel: "orig".into(),
            source_identity: "src".into(),
            ..Default::default()
        };
        let mut buf = vec![0u8; d.encoded_length()];
        d.encode(&mut buf).unwrap();
        buf
    }

    fn make_response(
        corr_id: i64,
        code: aeron_archive_codecs::messages::ControlResponseCode,
    ) -> Vec<u8> {
        let r = aeron_archive_codecs::messages::ControlResponse {
            control_session_id: 1,
            correlation_id: corr_id,
            code,
            ..Default::default()
        };
        let mut buf = vec![0u8; r.encoded_length()];
        r.encode(&mut buf).unwrap();
        buf
    }

    #[test]
    fn collects_filtered_descriptors() {
        let src = ReplayFragmentSource::new();
        src.push(make_descriptor(1, 1));
        src.push(make_descriptor(99, 999)); // wrong correlation id, ignored
        src.push(make_descriptor(1, 2));
        src.push(make_descriptor(1, 3));

        let mut p = RecordingDescriptorPoller::new(1);
        p.reset(1, 3);
        p.poll(&src, 10);
        assert_eq!(p.descriptors().len(), 3);
        assert!(p.is_dispatch_complete());
        let ids: Vec<i64> = p.descriptors().iter().map(|d| d.recording_id).collect();
        assert_eq!(ids, vec![1, 2, 3]);
    }

    #[test]
    fn recording_unknown_response_ends_dispatch() {
        let src = ReplayFragmentSource::new();
        src.push(make_response(
            1,
            aeron_archive_codecs::messages::ControlResponseCode::RecordingUnknown,
        ));
        let mut p = RecordingDescriptorPoller::new(1);
        p.reset(1, 10);
        p.poll(&src, 10);
        assert!(p.is_dispatch_complete());
        assert!(p.descriptors().is_empty());
        assert!(p.last_response.is_some());
    }
}
