//! `ControlResponsePoller` — port of
//! `io.aeron.archive.client.ControlResponsePoller`.
//!
//! Pulls fragments from a `FragmentSource`, dispatches them to one of the
//! known control-protocol responses (ControlResponse, RecordingDescriptor,
//! RecordingSubscriptionDescriptor, RecordingSignalEvent, Challenge), and
//! exposes the most recent decoded event.

use aeron_archive_codecs::buffer::Slice;
use aeron_archive_codecs::header::MessageHeaderDecoder;
use aeron_archive_codecs::messages::{
    Challenge, ControlResponse, ControlResponseCode, RecordingDescriptor, RecordingSignal,
    RecordingSignalEvent, RecordingSubscriptionDescriptor,
};
use aeron_archive_codecs::SCHEMA_ID;

use crate::client::transport::FragmentSource;

/// One decoded event emitted by `ControlResponsePoller::poll_once`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlResponseEvent {
    Response(ControlResponse),
    RecordingDescriptor(RecordingDescriptor),
    SubscriptionDescriptor(RecordingSubscriptionDescriptor),
    SignalEvent(RecordingSignalEvent),
    Challenge(Challenge),
    /// Frame had a recognised schema id but unknown template id.
    Unknown {
        template_id: u16,
        body: Vec<u8>,
    },
    /// Frame had an unknown schema id (skipped).
    OtherSchema {
        schema_id: u16,
        body: Vec<u8>,
    },
}

#[derive(Default)]
pub struct ControlResponsePoller {
    /// Most recently decoded event from the latest `poll` (kept for
    /// back-compat with the original API).
    last: Option<ControlResponseEvent>,
    /// FIFO queue of every event observed since the last drain.
    /// Callers that need to match a specific correlation id under
    /// bursty traffic (where one `poll(N)` decodes more than one
    /// event — e.g. signal events interleaved with OK responses)
    /// should drain via `take_next_event()` rather than relying on
    /// `last_event()`, which would silently drop everything but the
    /// latest.
    events: std::collections::VecDeque<ControlResponseEvent>,
    fragments_consumed: usize,
}

impl ControlResponsePoller {
    pub fn new() -> Self {
        Self::default()
    }

    /// Drain up to `fragment_limit` fragments from `source`. Each
    /// decoded event is appended to the internal queue *and* recorded
    /// as `last` (for back-compat); call `take_next_event` to
    /// consume in FIFO order, or `last_event`/`take_last_event` to
    /// observe the most-recent event only.
    pub fn poll<S: FragmentSource>(&mut self, source: &S, fragment_limit: usize) -> usize {
        let events = &mut self.events;
        let mut last: Option<ControlResponseEvent> = None;
        let n = source.poll(fragment_limit, |frame| {
            let ev = decode_event(frame);
            events.push_back(ev.clone());
            last = Some(ev);
        });
        self.fragments_consumed = self.fragments_consumed.saturating_add(n);
        if last.is_some() {
            self.last = last;
        }
        n
    }

    /// Most recently decoded event, if any.
    pub fn last_event(&self) -> Option<&ControlResponseEvent> {
        self.last.as_ref()
    }

    pub fn take_last_event(&mut self) -> Option<ControlResponseEvent> {
        self.last.take()
    }

    /// Drain events in FIFO order. Returns `None` once the queue
    /// is empty. Pair with a `poll` loop:
    /// ```ignore
    /// loop {
    ///     poller.poll(&fs, 16);
    ///     while let Some(ev) = poller.take_next_event() { ... }
    /// }
    /// ```
    pub fn take_next_event(&mut self) -> Option<ControlResponseEvent> {
        self.events.pop_front()
    }

    pub fn fragments_consumed(&self) -> usize {
        self.fragments_consumed
    }

    /// Convenience: wait for a `ControlResponse` matching the given
    /// correlation id by polling repeatedly. Returns the decoded response or
    /// `None` if `attempts` ran out.
    pub fn await_response<S: FragmentSource>(
        &mut self,
        source: &S,
        correlation_id: i64,
        attempts: usize,
    ) -> Option<ControlResponse> {
        // Pull one fragment at a time so we don't lose events that arrive in
        // the same poll batch. Sleep briefly when the source is empty —
        // network/IPC fragments arrive on the order of microseconds so a
        // tight no-sleep loop would burn a CPU and starve the publisher.
        for i in 0..attempts {
            let n = self.poll(source, 1);
            if n == 0 {
                if i > 0 {
                    std::thread::sleep(std::time::Duration::from_micros(100));
                }
                continue;
            }
            if let Some(ControlResponseEvent::Response(r)) = self.last_event() {
                if r.correlation_id == correlation_id {
                    return Some(r.clone());
                }
            }
        }
        None
    }
}

/// Static helper: decode a single SBE-framed fragment into the appropriate
/// event variant. Public so other pollers can share the dispatch logic.
pub fn decode_event(frame: &[u8]) -> ControlResponseEvent {
    let h = MessageHeaderDecoder::wrap(Slice::new(frame), 0);
    if h.schema_id() != SCHEMA_ID {
        return ControlResponseEvent::OtherSchema {
            schema_id: h.schema_id(),
            body: frame.to_vec(),
        };
    }
    match h.template_id() {
        ControlResponse::TEMPLATE_ID => ControlResponse::decode(Slice::new(frame))
            .map(ControlResponseEvent::Response)
            .unwrap_or(ControlResponseEvent::Unknown {
                template_id: ControlResponse::TEMPLATE_ID,
                body: frame.to_vec(),
            }),
        RecordingDescriptor::TEMPLATE_ID => RecordingDescriptor::decode(Slice::new(frame))
            .map(ControlResponseEvent::RecordingDescriptor)
            .unwrap_or(ControlResponseEvent::Unknown {
                template_id: RecordingDescriptor::TEMPLATE_ID,
                body: frame.to_vec(),
            }),
        RecordingSubscriptionDescriptor::TEMPLATE_ID => {
            RecordingSubscriptionDescriptor::decode(Slice::new(frame))
                .map(ControlResponseEvent::SubscriptionDescriptor)
                .unwrap_or(ControlResponseEvent::Unknown {
                    template_id: RecordingSubscriptionDescriptor::TEMPLATE_ID,
                    body: frame.to_vec(),
                })
        }
        RecordingSignalEvent::TEMPLATE_ID => RecordingSignalEvent::decode(Slice::new(frame))
            .map(ControlResponseEvent::SignalEvent)
            .unwrap_or(ControlResponseEvent::Unknown {
                template_id: RecordingSignalEvent::TEMPLATE_ID,
                body: frame.to_vec(),
            }),
        Challenge::TEMPLATE_ID => Challenge::decode(Slice::new(frame))
            .map(ControlResponseEvent::Challenge)
            .unwrap_or(ControlResponseEvent::Unknown {
                template_id: Challenge::TEMPLATE_ID,
                body: frame.to_vec(),
            }),
        other => ControlResponseEvent::Unknown {
            template_id: other,
            body: frame.to_vec(),
        },
    }
}

/// Convenience: extract the error code value from a `ControlResponse`.
pub fn is_error(resp: &ControlResponse) -> bool {
    matches!(resp.code, ControlResponseCode::Error)
}

/// Convenience: extract the recording-id from a `RecordingSignalEvent` if
/// the signal is `START`.
pub fn is_start_signal(s: &RecordingSignalEvent) -> bool {
    matches!(s.signal, RecordingSignal::Start)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::transport::ReplayFragmentSource;

    fn frame_for_response(r: &ControlResponse) -> Vec<u8> {
        let mut buf = vec![0u8; r.encoded_length()];
        r.encode(&mut buf).unwrap();
        buf
    }

    #[test]
    fn decodes_control_response() {
        let r = ControlResponse {
            control_session_id: 1,
            correlation_id: 7,
            relevant_id: 99,
            code: ControlResponseCode::Ok,
            version: 0x0d_0000,
            error_message: String::new(),
        };
        let src = ReplayFragmentSource::new();
        src.push(frame_for_response(&r));
        let mut p = ControlResponsePoller::new();
        let n = p.poll(&src, 1);
        assert_eq!(n, 1);
        match p.last_event().unwrap() {
            ControlResponseEvent::Response(decoded) => assert_eq!(decoded, &r),
            other => panic!("unexpected event: {:?}", other),
        }
    }

    #[test]
    fn decodes_recording_descriptor() {
        let d = RecordingDescriptor {
            recording_id: 42,
            stripped_channel: "ch".into(),
            original_channel: "orig".into(),
            source_identity: "src".into(),
            ..Default::default()
        };
        let mut buf = vec![0u8; d.encoded_length()];
        d.encode(&mut buf).unwrap();
        let src = ReplayFragmentSource::new();
        src.push(buf);
        let mut p = ControlResponsePoller::new();
        p.poll(&src, 1);
        match p.last_event().unwrap() {
            ControlResponseEvent::RecordingDescriptor(decoded) => assert_eq!(decoded, &d),
            other => panic!("unexpected event: {:?}", other),
        }
    }

    #[test]
    fn await_response_matches_by_correlation_id() {
        let src = ReplayFragmentSource::new();
        for cid in [10, 20, 30] {
            let r = ControlResponse {
                correlation_id: cid,
                code: ControlResponseCode::Ok,
                ..Default::default()
            };
            src.push(frame_for_response(&r));
        }
        let mut p = ControlResponsePoller::new();
        let r = p.await_response(&src, 20, 10).unwrap();
        assert_eq!(r.correlation_id, 20);
    }

    #[test]
    fn unknown_template_id_carries_through() {
        let src = ReplayFragmentSource::new();
        // Hand-craft a frame with valid schema but unused template id 9999.
        let mut frame = vec![0u8; 16];
        frame[0..2].copy_from_slice(&8u16.to_le_bytes()); // block_length
        frame[2..4].copy_from_slice(&9999u16.to_le_bytes());
        frame[4..6].copy_from_slice(&SCHEMA_ID.to_le_bytes());
        frame[6..8].copy_from_slice(&13u16.to_le_bytes());
        src.push(frame);
        let mut p = ControlResponsePoller::new();
        p.poll(&src, 1);
        match p.last_event().unwrap() {
            ControlResponseEvent::Unknown { template_id, .. } => assert_eq!(*template_id, 9999),
            other => panic!("unexpected event: {:?}", other),
        }
    }

    #[test]
    fn other_schema_carries_through() {
        let src = ReplayFragmentSource::new();
        let mut frame = vec![0u8; 16];
        frame[4..6].copy_from_slice(&12345u16.to_le_bytes()); // schema_id
        src.push(frame);
        let mut p = ControlResponsePoller::new();
        p.poll(&src, 1);
        assert!(matches!(
            p.last_event().unwrap(),
            ControlResponseEvent::OtherSchema {
                schema_id: 12345,
                ..
            }
        ));
    }
}
