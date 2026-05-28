//! `ControlResponseProxy` — port of `io.aeron.archive.ControlResponseProxy`.
//!
//! Encodes server-side responses (control responses, recording descriptors,
//! recording subscription descriptors, recording signal events) and offers
//! them on the client's response publication.

use aeron_archive_codecs::messages::{
    Challenge, ControlResponse, ControlResponseCode, RecordingDescriptor, RecordingSignal,
    RecordingSignalEvent, RecordingSubscriptionDescriptor,
};

use crate::error::{ArchiveError, ArchiveResult};
use crate::server::publication::RecordingEventsPublication;

pub struct ControlResponseProxy<P: RecordingEventsPublication> {
    publication: P,
    buffer: Vec<u8>,
}

impl<P: RecordingEventsPublication> ControlResponseProxy<P> {
    pub fn new(publication: P) -> Self {
        Self {
            publication,
            buffer: Vec::with_capacity(256),
        }
    }

    /// Borrow the underlying publication — used by the conductor's
    /// pending-connect-reply driver to call `is_connected` without
    /// sending anything.
    pub fn publication(&self) -> &P {
        &self.publication
    }

    pub fn send_response(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        relevant_id: i64,
        code: ControlResponseCode,
        version: i32,
        error_message: &str,
    ) -> ArchiveResult<bool> {
        let m = ControlResponse {
            control_session_id,
            correlation_id,
            relevant_id,
            code,
            version,
            error_message: error_message.to_string(),
        };
        self.send(&m)
    }

    pub fn send_ok(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        relevant_id: i64,
        version: i32,
    ) -> ArchiveResult<bool> {
        self.send_response(
            control_session_id,
            correlation_id,
            relevant_id,
            ControlResponseCode::Ok,
            version,
            "",
        )
    }

    pub fn send_error(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        error_code: i64,
        message: &str,
    ) -> ArchiveResult<bool> {
        self.send_response(
            control_session_id,
            correlation_id,
            error_code,
            ControlResponseCode::Error,
            0,
            message,
        )
    }

    pub fn send_recording_unknown(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        recording_id: i64,
    ) -> ArchiveResult<bool> {
        self.send_response(
            control_session_id,
            correlation_id,
            recording_id,
            ControlResponseCode::RecordingUnknown,
            0,
            &format!("unknown recording id: {}", recording_id),
        )
    }

    pub fn send_subscription_unknown(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        subscription_id: i64,
    ) -> ArchiveResult<bool> {
        self.send_response(
            control_session_id,
            correlation_id,
            subscription_id,
            ControlResponseCode::SubscriptionUnknown,
            0,
            &format!("unknown subscription id: {}", subscription_id),
        )
    }

    pub fn send_descriptor(&mut self, descriptor: &RecordingDescriptor) -> ArchiveResult<bool> {
        self.send(descriptor)
    }

    pub fn send_subscription_descriptor(
        &mut self,
        descriptor: &RecordingSubscriptionDescriptor,
    ) -> ArchiveResult<bool> {
        self.send(descriptor)
    }

    pub fn send_recording_signal(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        recording_id: i64,
        subscription_id: i64,
        position: i64,
        signal: RecordingSignal,
    ) -> ArchiveResult<bool> {
        let m = RecordingSignalEvent {
            control_session_id,
            correlation_id,
            recording_id,
            subscription_id,
            position,
            signal,
        };
        self.send(&m)
    }

    pub fn send_challenge(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        version: i32,
        encoded_challenge: &[u8],
    ) -> ArchiveResult<bool> {
        let m = Challenge {
            control_session_id,
            correlation_id,
            version,
            encoded_challenge: encoded_challenge.to_vec(),
        };
        self.send(&m)
    }

    fn send<E: Encodable>(&mut self, m: &E) -> ArchiveResult<bool> {
        let len = m.encoded_length();
        if self.buffer.len() < len {
            self.buffer.resize(len, 0);
        }
        m.encode(&mut self.buffer).map_err(ArchiveError::from)?;
        Ok(self.publication.offer(&self.buffer[..len]))
    }
}

trait Encodable {
    fn encoded_length(&self) -> usize;
    fn encode(&self, buf: &mut [u8]) -> aeron_archive_codecs::buffer::DecodeResult<usize>;
}

macro_rules! impl_encodable {
    ($($t:ty),+) => { $(
        impl Encodable for $t {
            fn encoded_length(&self) -> usize { Self::encoded_length(self) }
            fn encode(&self, buf: &mut [u8]) -> aeron_archive_codecs::buffer::DecodeResult<usize> {
                Self::encode(self, buf)
            }
        }
    )+ }
}

impl_encodable!(
    ControlResponse,
    RecordingDescriptor,
    RecordingSubscriptionDescriptor,
    RecordingSignalEvent,
    Challenge
);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::publication::MockPublication;
    use aeron_archive_codecs::buffer::Slice;
    use aeron_archive_codecs::header::MessageHeaderDecoder;
    use std::sync::Arc;

    struct ArcPub(Arc<MockPublication>);
    impl RecordingEventsPublication for ArcPub {
        fn offer(&self, b: &[u8]) -> bool {
            self.0.offer(b)
        }
    }

    #[test]
    fn sends_ok_error_unknown() {
        let p = Arc::new(MockPublication::new());
        let mut proxy = ControlResponseProxy::new(ArcPub(p.clone()));
        proxy.send_ok(1, 100, 7, 0).unwrap();
        proxy.send_error(1, 101, 5, "boom").unwrap();
        proxy.send_recording_unknown(1, 102, 99).unwrap();
        proxy.send_subscription_unknown(1, 103, 88).unwrap();
        let frames = p.frames();
        assert_eq!(frames.len(), 4);
        for f in &frames {
            let h = MessageHeaderDecoder::wrap(Slice::new(f), 0);
            assert_eq!(h.template_id(), ControlResponse::TEMPLATE_ID);
        }
    }

    #[test]
    fn sends_signal_and_descriptor() {
        let p = Arc::new(MockPublication::new());
        let mut proxy = ControlResponseProxy::new(ArcPub(p.clone()));
        proxy
            .send_recording_signal(1, 100, 7, 0, 0, RecordingSignal::Start)
            .unwrap();

        let d = RecordingDescriptor {
            recording_id: 7,
            stripped_channel: "ch".into(),
            original_channel: "orig".into(),
            source_identity: "src".into(),
            ..Default::default()
        };
        proxy.send_descriptor(&d).unwrap();

        let frames = p.frames();
        assert_eq!(frames.len(), 2);
        let h0 = MessageHeaderDecoder::wrap(Slice::new(&frames[0]), 0);
        let h1 = MessageHeaderDecoder::wrap(Slice::new(&frames[1]), 0);
        assert_eq!(h0.template_id(), RecordingSignalEvent::TEMPLATE_ID);
        assert_eq!(h1.template_id(), RecordingDescriptor::TEMPLATE_ID);
    }
}
