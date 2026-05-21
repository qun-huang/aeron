//! `RecordingSubscriptionDescriptorPoller` — port of
//! `io.aeron.archive.client.RecordingSubscriptionDescriptorPoller`. Same
//! shape as `RecordingDescriptorPoller` but for the
//! `RecordingSubscriptionDescriptor` (template id 23).

use aeron_archive_codecs::messages::{ControlResponseCode, RecordingSubscriptionDescriptor};

use crate::client::control_response_poller::{decode_event, ControlResponseEvent};
use crate::client::transport::FragmentSource;

pub struct RecordingSubscriptionDescriptorPoller {
    control_session_id: i64,
    correlation_id: i64,
    expected_record_count: usize,
    descriptors: Vec<RecordingSubscriptionDescriptor>,
    pub last_response: Option<aeron_archive_codecs::messages::ControlResponse>,
    is_dispatch_complete: bool,
}

impl RecordingSubscriptionDescriptorPoller {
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

    pub fn reset(&mut self, correlation_id: i64, record_count: usize) -> &mut Self {
        self.correlation_id = correlation_id;
        self.expected_record_count = record_count;
        self.descriptors.clear();
        self.last_response = None;
        self.is_dispatch_complete = false;
        self
    }

    pub fn descriptors(&self) -> &[RecordingSubscriptionDescriptor] {
        &self.descriptors
    }

    pub fn is_dispatch_complete(&self) -> bool {
        self.is_dispatch_complete
    }

    pub fn poll<S: FragmentSource>(&mut self, source: &S, fragment_limit: usize) -> usize {
        if self.is_dispatch_complete {
            return 0;
        }
        let mut frames: Vec<Vec<u8>> = Vec::new();
        let consumed = source.poll(fragment_limit, |f| frames.push(f.to_vec()));
        for frame in frames {
            match decode_event(&frame) {
                ControlResponseEvent::SubscriptionDescriptor(d) => {
                    if d.control_session_id == self.control_session_id
                        && d.correlation_id == self.correlation_id
                    {
                        self.descriptors.push(d);
                        if self.descriptors.len() >= self.expected_record_count {
                            self.is_dispatch_complete = true;
                            break;
                        }
                    }
                }
                ControlResponseEvent::Response(r) => {
                    if r.control_session_id == self.control_session_id
                        && r.correlation_id == self.correlation_id
                    {
                        self.last_response = Some(r);
                        if let Some(resp) = &self.last_response {
                            if matches!(
                                resp.code,
                                ControlResponseCode::SubscriptionUnknown
                                    | ControlResponseCode::Error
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

    fn make_subscription(corr_id: i64, sub_id: i64) -> Vec<u8> {
        let d = RecordingSubscriptionDescriptor {
            control_session_id: 1,
            correlation_id: corr_id,
            subscription_id: sub_id,
            stream_id: 7,
            stripped_channel: "aeron:udp".into(),
        };
        let mut buf = vec![0u8; d.encoded_length()];
        d.encode(&mut buf).unwrap();
        buf
    }

    #[test]
    fn collects_subscription_descriptors() {
        let src = ReplayFragmentSource::new();
        src.push(make_subscription(1, 100));
        src.push(make_subscription(1, 200));
        let mut p = RecordingSubscriptionDescriptorPoller::new(1);
        p.reset(1, 2);
        p.poll(&src, 10);
        assert!(p.is_dispatch_complete());
        assert_eq!(p.descriptors().len(), 2);
    }
}
