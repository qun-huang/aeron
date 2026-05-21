//! `ArchiveProxy` — encodes outgoing control protocol requests and offers
//! them to a `ControlPublication`. Direct port of
//! `io.aeron.archive.client.ArchiveProxy`.
//!
//! Methods are organised so each one corresponds 1:1 with a Java method;
//! callers can build an idiomatic Rust facade on top.

use aeron_archive_codecs::messages::types::{BooleanType, SourceLocation};
use aeron_archive_codecs::messages::{
    ArchiveIdRequest, AttachSegmentsRequest, AuthConnectRequest, BoundedReplayRequest, Challenge,
    ChallengeResponse, CloseSessionRequest, ConnectRequest, DeleteDetachedSegmentsRequest,
    DetachSegmentsRequest, ExtendRecordingRequest, ExtendRecordingRequest2,
    FindLastMatchingRecordingRequest, KeepAliveRequest, ListRecordingRequest,
    ListRecordingSubscriptionsRequest, ListRecordingsForUriRequest, ListRecordingsRequest,
    MaxRecordedPositionRequest, MigrateSegmentsRequest, Ping, PurgeRecordingRequest,
    PurgeSegmentsRequest, RecordingPositionRequest, ReplayRequest, ReplayTokenRequest,
    ReplicateRequest2, StartPositionRequest, StartRecordingRequest, StartRecordingRequest2,
    StopAllReplaysRequest, StopPositionRequest, StopRecordingByIdentityRequest,
    StopRecordingRequest, StopRecordingSubscriptionRequest, StopReplayRequest,
    StopReplicationRequest, TruncateRecordingRequest, UpdateChannelRequest,
};

use crate::client::{ControlPublication, OfferResult, ReplayParams, ReplicationParams};
use crate::error::{ArchiveError, ArchiveResult};

/// Maximum number of times the proxy will retry an `offer` before giving up.
/// Matches the Java default (`DEFAULT_MAX_RETRY_ATTEMPTS = 3`).
pub const DEFAULT_MAX_RETRY_ATTEMPTS: usize = 3;

/// Encoder over a `ControlPublication`.
pub struct ArchiveProxy<'a, P: ControlPublication + ?Sized> {
    publication: &'a P,
    max_retry_attempts: usize,
    buffer: Vec<u8>,
}

impl<'a, P: ControlPublication + ?Sized> ArchiveProxy<'a, P> {
    pub fn new(publication: &'a P) -> Self {
        Self {
            publication,
            max_retry_attempts: DEFAULT_MAX_RETRY_ATTEMPTS,
            buffer: Vec::with_capacity(256),
        }
    }

    pub fn with_retries(publication: &'a P, max_retry_attempts: usize) -> Self {
        Self {
            publication,
            max_retry_attempts,
            buffer: Vec::with_capacity(256),
        }
    }

    fn offer(&mut self, length: usize) -> ArchiveResult<bool> {
        let mut attempts = self.max_retry_attempts;
        loop {
            match self.publication.offer(&self.buffer[..length]) {
                OfferResult::Sent(_) => return Ok(true),
                OfferResult::BackPressured | OfferResult::AdminAction => {
                    if attempts == 0 {
                        return Ok(false);
                    }
                    attempts -= 1;
                    std::thread::yield_now();
                }
                OfferResult::Closed => {
                    return Err(ArchiveError::generic("publication closed"));
                }
                OfferResult::NotConnected => return Ok(false),
                OfferResult::MaxPositionExceeded => {
                    return Err(ArchiveError::generic("max position exceeded"));
                }
            }
        }
    }

    fn ensure_capacity(&mut self, length: usize) {
        if self.buffer.len() < length {
            self.buffer.resize(length, 0);
        }
    }

    // ---- Connect / close / auth / heartbeat ----

    pub fn connect(
        &mut self,
        response_channel: &str,
        response_stream_id: i32,
        correlation_id: i64,
        version: i32,
    ) -> ArchiveResult<bool> {
        let m = ConnectRequest {
            correlation_id,
            response_stream_id,
            version,
            response_channel: response_channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn auth_connect(
        &mut self,
        response_channel: &str,
        response_stream_id: i32,
        correlation_id: i64,
        version: i32,
        encoded_credentials: &[u8],
        client_info: &str,
    ) -> ArchiveResult<bool> {
        let m = AuthConnectRequest {
            correlation_id,
            response_stream_id,
            version,
            response_channel: response_channel.to_string(),
            encoded_credentials: encoded_credentials.to_vec(),
            client_info: client_info.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn close_session(&mut self, control_session_id: i64) -> ArchiveResult<bool> {
        let m = CloseSessionRequest { control_session_id };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn keep_alive(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = KeepAliveRequest {
            control_session_id,
            correlation_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn ping(&mut self, control_session_id: i64) -> ArchiveResult<bool> {
        let m = Ping { control_session_id };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn challenge_response(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
        encoded_credentials: &[u8],
    ) -> ArchiveResult<bool> {
        let m = ChallengeResponse {
            control_session_id,
            correlation_id,
            encoded_credentials: encoded_credentials.to_vec(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    /// Encode a server-side `Challenge` (used by the test harness; the
    /// archive itself sends this via `ControlSessionProxy`).
    pub fn challenge(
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
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn archive_id(
        &mut self,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ArchiveIdRequest {
            control_session_id,
            correlation_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    // ---- Recording ----

    pub fn start_recording(
        &mut self,
        channel: &str,
        stream_id: i32,
        source_location: SourceLocation,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StartRecordingRequest {
            control_session_id,
            correlation_id,
            stream_id,
            source_location,
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn start_recording2(
        &mut self,
        channel: &str,
        stream_id: i32,
        source_location: SourceLocation,
        auto_stop: bool,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StartRecordingRequest2 {
            control_session_id,
            correlation_id,
            stream_id,
            source_location,
            auto_stop: BooleanType::from(auto_stop),
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn stop_recording(
        &mut self,
        channel: &str,
        stream_id: i32,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StopRecordingRequest {
            control_session_id,
            correlation_id,
            stream_id,
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn stop_recording_subscription(
        &mut self,
        subscription_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StopRecordingSubscriptionRequest {
            control_session_id,
            correlation_id,
            subscription_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn stop_recording_by_identity(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StopRecordingByIdentityRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn extend_recording(
        &mut self,
        channel: &str,
        stream_id: i32,
        source_location: SourceLocation,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ExtendRecordingRequest {
            control_session_id,
            correlation_id,
            recording_id,
            stream_id,
            source_location,
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn extend_recording2(
        &mut self,
        channel: &str,
        stream_id: i32,
        source_location: SourceLocation,
        auto_stop: bool,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ExtendRecordingRequest2 {
            control_session_id,
            correlation_id,
            recording_id,
            stream_id,
            source_location,
            auto_stop: BooleanType::from(auto_stop),
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn truncate_recording(
        &mut self,
        recording_id: i64,
        position: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = TruncateRecordingRequest {
            control_session_id,
            correlation_id,
            recording_id,
            position,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn update_channel(
        &mut self,
        recording_id: i64,
        channel: &str,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = UpdateChannelRequest {
            control_session_id,
            correlation_id,
            recording_id,
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn purge_recording(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = PurgeRecordingRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    // ---- Listing / queries ----

    pub fn list_recording(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ListRecordingRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn list_recordings(
        &mut self,
        from_recording_id: i64,
        record_count: i32,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ListRecordingsRequest {
            control_session_id,
            correlation_id,
            from_recording_id,
            record_count,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn list_recordings_for_uri(
        &mut self,
        from_recording_id: i64,
        record_count: i32,
        channel: &str,
        stream_id: i32,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ListRecordingsForUriRequest {
            control_session_id,
            correlation_id,
            from_recording_id,
            record_count,
            stream_id,
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn list_recording_subscriptions(
        &mut self,
        pseudo_index: i32,
        subscription_count: i32,
        channel: &str,
        stream_id: i32,
        apply_stream_id: bool,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ListRecordingSubscriptionsRequest {
            control_session_id,
            correlation_id,
            pseudo_index,
            subscription_count,
            apply_stream_id: BooleanType::from(apply_stream_id),
            stream_id,
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn find_last_matching_recording(
        &mut self,
        min_recording_id: i64,
        channel: &str,
        stream_id: i32,
        session_id: i32,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = FindLastMatchingRecordingRequest {
            control_session_id,
            correlation_id,
            min_recording_id,
            session_id,
            stream_id,
            channel: channel.to_string(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn recording_position(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = RecordingPositionRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn start_position(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StartPositionRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn stop_position(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StopPositionRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn max_recorded_position(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = MaxRecordedPositionRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    // ---- Replay ----

    /// Send either a `ReplayRequest` or a `BoundedReplayRequest` based on
    /// whether `params` is bounded.
    pub fn replay(
        &mut self,
        recording_id: i64,
        replay_channel: &str,
        replay_stream_id: i32,
        params: &ReplayParams,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        if params.is_bounded() {
            let m = BoundedReplayRequest {
                control_session_id,
                correlation_id,
                recording_id,
                position: params.position,
                length: params.length,
                limit_counter_id: params.bounding_limit_counter_id,
                replay_stream_id,
                file_io_max_length: params.file_io_max_length,
                replay_token: params.replay_token,
                replay_channel: replay_channel.to_string(),
            };
            self.ensure_capacity(m.encoded_length());
            let n = m.encode(&mut self.buffer)?;
            self.offer(n)
        } else {
            let m = ReplayRequest {
                control_session_id,
                correlation_id,
                recording_id,
                position: params.position,
                length: params.length,
                replay_stream_id,
                file_io_max_length: params.file_io_max_length,
                replay_token: params.replay_token,
                replay_channel: replay_channel.to_string(),
            };
            self.ensure_capacity(m.encoded_length());
            let n = m.encode(&mut self.buffer)?;
            self.offer(n)
        }
    }

    pub fn stop_replay(
        &mut self,
        replay_session_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StopReplayRequest {
            control_session_id,
            correlation_id,
            replay_session_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn stop_all_replays(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StopAllReplaysRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn replay_token(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ReplayTokenRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    // ---- Replication ----

    pub fn replicate(
        &mut self,
        src_recording_id: i64,
        src_control_stream_id: i32,
        src_control_channel: &str,
        params: &ReplicationParams,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = ReplicateRequest2 {
            control_session_id,
            correlation_id,
            src_recording_id,
            dst_recording_id: params.dst_recording_id,
            stop_position: params.stop_position,
            channel_tag_id: params.channel_tag_id,
            subscription_tag_id: params.subscription_tag_id,
            src_control_stream_id,
            file_io_max_length: params.file_io_max_length,
            replication_session_id: params.replication_session_id,
            src_control_channel: src_control_channel.to_string(),
            live_destination: params.live_destination.clone().unwrap_or_default(),
            replication_channel: params.replication_channel.clone().unwrap_or_default(),
            encoded_credentials: params.encoded_credentials.clone(),
            src_response_channel: params.src_response_channel.clone().unwrap_or_default(),
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn stop_replication(
        &mut self,
        replication_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = StopReplicationRequest {
            control_session_id,
            correlation_id,
            replication_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    // ---- Segment maintenance ----

    pub fn detach_segments(
        &mut self,
        recording_id: i64,
        new_start_position: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = DetachSegmentsRequest {
            control_session_id,
            correlation_id,
            recording_id,
            new_start_position,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn delete_detached_segments(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = DeleteDetachedSegmentsRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn purge_segments(
        &mut self,
        recording_id: i64,
        new_start_position: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = PurgeSegmentsRequest {
            control_session_id,
            correlation_id,
            recording_id,
            new_start_position,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn attach_segments(
        &mut self,
        recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = AttachSegmentsRequest {
            control_session_id,
            correlation_id,
            recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }

    pub fn migrate_segments(
        &mut self,
        src_recording_id: i64,
        dst_recording_id: i64,
        control_session_id: i64,
        correlation_id: i64,
    ) -> ArchiveResult<bool> {
        let m = MigrateSegmentsRequest {
            control_session_id,
            correlation_id,
            src_recording_id,
            dst_recording_id,
        };
        self.ensure_capacity(m.encoded_length());
        let n = m.encode(&mut self.buffer)?;
        self.offer(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::transport::CapturePublication;
    use aeron_archive_codecs::buffer::Slice;
    use aeron_archive_codecs::header::MessageHeaderDecoder;

    fn template_id(bytes: &[u8]) -> u16 {
        MessageHeaderDecoder::wrap(Slice::new(bytes), 0).template_id()
    }

    #[test]
    fn connect_emits_correct_template_id_and_payload() {
        let pub_ = CapturePublication::new();
        let mut proxy = ArchiveProxy::new(&pub_);
        let ok = proxy.connect("aeron:udp", 1, 99, 0x0d_0000).unwrap();
        assert!(ok);
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), ConnectRequest::TEMPLATE_ID);
        let msg = ConnectRequest::decode(Slice::new(&frame)).unwrap();
        assert_eq!(msg.correlation_id, 99);
        assert_eq!(msg.response_stream_id, 1);
        assert_eq!(msg.response_channel, "aeron:udp");
    }

    #[test]
    fn replay_uses_bounded_when_param_set() {
        let pub_ = CapturePublication::new();
        let mut proxy = ArchiveProxy::new(&pub_);

        // Unbounded
        let mut p = ReplayParams::new();
        p.position(0).length(100);
        proxy.replay(1, "aeron:ipc", 7, &p, 1, 1).unwrap();
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), ReplayRequest::TEMPLATE_ID);

        // Bounded
        p.bounding_limit_counter_id(99);
        proxy.replay(1, "aeron:ipc", 7, &p, 1, 2).unwrap();
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), BoundedReplayRequest::TEMPLATE_ID);
    }

    #[test]
    fn replicate_emits_replicate2() {
        let pub_ = CapturePublication::new();
        let mut proxy = ArchiveProxy::new(&pub_);
        let mut params = ReplicationParams::new();
        params
            .stop_position(100)
            .dst_recording_id(7)
            .live_destination("aeron:udp?endpoint=h:1234")
            .replication_channel("aeron:udp?endpoint=h:5678");
        proxy
            .replicate(99, 7, "aeron:udp?endpoint=src:8010", &params, 1, 2)
            .unwrap();
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), ReplicateRequest2::TEMPLATE_ID);
        let msg = ReplicateRequest2::decode(Slice::new(&frame)).unwrap();
        assert_eq!(msg.dst_recording_id, 7);
        assert_eq!(msg.stop_position, 100);
        assert_eq!(msg.live_destination, "aeron:udp?endpoint=h:1234");
        assert_eq!(msg.replication_channel, "aeron:udp?endpoint=h:5678");
    }

    #[test]
    fn covers_every_recording_command() {
        let pub_ = CapturePublication::new();
        let mut proxy = ArchiveProxy::new(&pub_);

        proxy
            .start_recording("ch", 7, SourceLocation::Local, 1, 1)
            .unwrap();
        proxy
            .start_recording2("ch", 7, SourceLocation::Local, true, 1, 2)
            .unwrap();
        proxy.stop_recording("ch", 7, 1, 3).unwrap();
        proxy.stop_recording_subscription(99, 1, 4).unwrap();
        proxy.stop_recording_by_identity(7, 1, 5).unwrap();
        proxy
            .extend_recording("ch", 7, SourceLocation::Local, 1, 1, 6)
            .unwrap();
        proxy
            .extend_recording2("ch", 7, SourceLocation::Local, false, 1, 1, 7)
            .unwrap();
        proxy.truncate_recording(1, 4096, 1, 8).unwrap();
        proxy.update_channel(1, "ch", 1, 9).unwrap();
        proxy.purge_recording(1, 1, 10).unwrap();

        let ids: Vec<u16> = pub_.frames().iter().map(|f| template_id(f)).collect();
        assert_eq!(
            ids,
            vec![
                StartRecordingRequest::TEMPLATE_ID,
                StartRecordingRequest2::TEMPLATE_ID,
                StopRecordingRequest::TEMPLATE_ID,
                StopRecordingSubscriptionRequest::TEMPLATE_ID,
                StopRecordingByIdentityRequest::TEMPLATE_ID,
                ExtendRecordingRequest::TEMPLATE_ID,
                ExtendRecordingRequest2::TEMPLATE_ID,
                TruncateRecordingRequest::TEMPLATE_ID,
                UpdateChannelRequest::TEMPLATE_ID,
                PurgeRecordingRequest::TEMPLATE_ID,
            ]
        );
    }

    #[test]
    fn covers_every_segment_command() {
        let pub_ = CapturePublication::new();
        let mut proxy = ArchiveProxy::new(&pub_);
        proxy.detach_segments(1, 4096, 1, 1).unwrap();
        proxy.delete_detached_segments(1, 1, 2).unwrap();
        proxy.purge_segments(1, 4096, 1, 3).unwrap();
        proxy.attach_segments(1, 1, 4).unwrap();
        proxy.migrate_segments(1, 2, 1, 5).unwrap();

        let ids: Vec<u16> = pub_.frames().iter().map(|f| template_id(f)).collect();
        assert_eq!(
            ids,
            vec![
                DetachSegmentsRequest::TEMPLATE_ID,
                DeleteDetachedSegmentsRequest::TEMPLATE_ID,
                PurgeSegmentsRequest::TEMPLATE_ID,
                AttachSegmentsRequest::TEMPLATE_ID,
                MigrateSegmentsRequest::TEMPLATE_ID,
            ]
        );
    }

    #[test]
    fn covers_every_query_and_replay() {
        let pub_ = CapturePublication::new();
        let mut proxy = ArchiveProxy::new(&pub_);
        proxy.list_recording(1, 1, 1).unwrap();
        proxy.list_recordings(0, 100, 1, 2).unwrap();
        proxy
            .list_recordings_for_uri(0, 100, "ch", 7, 1, 3)
            .unwrap();
        proxy
            .list_recording_subscriptions(0, 100, "ch", 7, true, 1, 4)
            .unwrap();
        proxy
            .find_last_matching_recording(0, "ch", 7, 0xCAFE, 1, 5)
            .unwrap();
        proxy.recording_position(1, 1, 6).unwrap();
        proxy.start_position(1, 1, 7).unwrap();
        proxy.stop_position(1, 1, 8).unwrap();
        proxy.max_recorded_position(1, 1, 9).unwrap();
        proxy.stop_replay(99, 1, 10).unwrap();
        proxy.stop_all_replays(1, 1, 11).unwrap();
        proxy.replay_token(1, 1, 12).unwrap();
        proxy.stop_replication(1, 1, 13).unwrap();
        proxy.archive_id(1, 14).unwrap();

        // 14 frames written
        assert_eq!(pub_.frame_count(), 14);
    }

    #[test]
    fn auth_and_keepalive() {
        let pub_ = CapturePublication::new();
        let mut proxy = ArchiveProxy::new(&pub_);
        proxy
            .auth_connect("aeron:udp", 1, 99, 0x0d_0000, &[1, 2, 3], "rusteron")
            .unwrap();
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), AuthConnectRequest::TEMPLATE_ID);
        let m = AuthConnectRequest::decode(Slice::new(&frame)).unwrap();
        assert_eq!(m.encoded_credentials, vec![1, 2, 3]);
        assert_eq!(m.client_info, "rusteron");

        proxy.keep_alive(7, 8).unwrap();
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), KeepAliveRequest::TEMPLATE_ID);

        proxy.ping(7).unwrap();
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), Ping::TEMPLATE_ID);

        proxy.close_session(7).unwrap();
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), CloseSessionRequest::TEMPLATE_ID);

        proxy.challenge_response(1, 2, &[9, 9]).unwrap();
        let frame = pub_.last_frame().unwrap();
        assert_eq!(template_id(&frame), ChallengeResponse::TEMPLATE_ID);
    }
}
