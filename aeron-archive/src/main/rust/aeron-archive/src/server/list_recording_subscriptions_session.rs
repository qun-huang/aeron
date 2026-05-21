//! `ListRecordingSubscriptionsSession` — port of
//! `io.aeron.archive.ListRecordingSubscriptionsSession`. Iterates over
//! active recording subscriptions tracked by the conductor and emits
//! `RecordingSubscriptionDescriptor` frames.

use crate::error::ArchiveResult;
use crate::server::control_response_proxy::ControlResponseProxy;
use crate::server::publication::RecordingEventsPublication;

/// Subscription state tracked by the conductor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordingSubscription {
    pub subscription_id: i64,
    pub stream_id: i32,
    pub stripped_channel: String,
}

pub struct ListRecordingSubscriptionsSession<'a, P: RecordingEventsPublication + 'static> {
    correlation_id: i64,
    control_session_id: i64,
    pseudo_index: i32,
    subscription_count: i32,
    apply_stream_id: bool,
    stream_id: i32,
    channel_fragment: Vec<u8>,
    subscriptions: &'a [RecordingSubscription],
    proxy: &'a mut ControlResponseProxy<P>,
}

impl<'a, P: RecordingEventsPublication + 'static> ListRecordingSubscriptionsSession<'a, P> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        control_session_id: i64,
        correlation_id: i64,
        pseudo_index: i32,
        subscription_count: i32,
        apply_stream_id: bool,
        stream_id: i32,
        channel_fragment: Vec<u8>,
        subscriptions: &'a [RecordingSubscription],
        proxy: &'a mut ControlResponseProxy<P>,
    ) -> Self {
        Self {
            correlation_id,
            control_session_id,
            pseudo_index,
            subscription_count,
            apply_stream_id,
            stream_id,
            channel_fragment,
            subscriptions,
            proxy,
        }
    }

    pub fn run(&mut self) -> ArchiveResult<()> {
        let mut sent = 0i32;
        let mut index = 0i32;
        for sub in self.subscriptions {
            if sent >= self.subscription_count {
                break;
            }
            // Apply pseudo_index: skip until we've passed pseudo_index entries.
            if index < self.pseudo_index {
                index += 1;
                continue;
            }
            if self.apply_stream_id && sub.stream_id != self.stream_id {
                index += 1;
                continue;
            }
            if !self.channel_fragment.is_empty()
                && !sub
                    .stripped_channel
                    .as_bytes()
                    .windows(self.channel_fragment.len())
                    .any(|w| w == self.channel_fragment)
            {
                index += 1;
                continue;
            }
            let descriptor = aeron_archive_codecs::messages::RecordingSubscriptionDescriptor {
                control_session_id: self.control_session_id,
                correlation_id: self.correlation_id,
                subscription_id: sub.subscription_id,
                stream_id: sub.stream_id,
                stripped_channel: sub.stripped_channel.clone(),
            };
            self.proxy.send_subscription_descriptor(&descriptor)?;
            sent += 1;
            index += 1;
        }
        // Tally OK response.
        self.proxy
            .send_ok(self.control_session_id, self.correlation_id, sent as i64, 0)?;
        Ok(())
    }
}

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

    fn subscription(id: i64, stream_id: i32, ch: &str) -> RecordingSubscription {
        RecordingSubscription {
            subscription_id: id,
            stream_id,
            stripped_channel: ch.to_string(),
        }
    }

    #[test]
    fn lists_filtered_by_stream_id() {
        let p = Arc::new(MockPublication::new());
        let mut proxy = ControlResponseProxy::new(ArcPub(p.clone()));
        let subs = vec![
            subscription(100, 7, "aeron:udp?endpoint=h:1"),
            subscription(101, 99, "aeron:udp?endpoint=h:2"),
            subscription(102, 7, "aeron:udp?endpoint=h:3"),
        ];
        let mut s = ListRecordingSubscriptionsSession::new(
            1,
            99,
            0,
            10,
            true,
            7,
            b"".to_vec(),
            &subs,
            &mut proxy,
        );
        s.run().unwrap();
        let frames = p.frames();
        let descriptor_id =
            aeron_archive_codecs::messages::RecordingSubscriptionDescriptor::TEMPLATE_ID;
        let count = frames
            .iter()
            .filter(|f| MessageHeaderDecoder::wrap(Slice::new(f), 0).template_id() == descriptor_id)
            .count();
        assert_eq!(count, 2);
    }

    #[test]
    fn lists_filtered_by_channel_fragment() {
        let p = Arc::new(MockPublication::new());
        let mut proxy = ControlResponseProxy::new(ArcPub(p.clone()));
        let subs = vec![
            subscription(1, 7, "aeron:udp?endpoint=h:1"),
            subscription(2, 7, "aeron:ipc"),
            subscription(3, 7, "aeron:udp?endpoint=h:2"),
        ];
        let mut s = ListRecordingSubscriptionsSession::new(
            1,
            99,
            0,
            10,
            false,
            0,
            b"udp".to_vec(),
            &subs,
            &mut proxy,
        );
        s.run().unwrap();
        let frames = p.frames();
        let descriptor_id =
            aeron_archive_codecs::messages::RecordingSubscriptionDescriptor::TEMPLATE_ID;
        let count = frames
            .iter()
            .filter(|f| MessageHeaderDecoder::wrap(Slice::new(f), 0).template_id() == descriptor_id)
            .count();
        assert_eq!(count, 2);
    }
}
