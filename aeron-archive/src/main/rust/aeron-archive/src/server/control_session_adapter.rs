//! `ControlSessionAdapter` — port of
//! `io.aeron.archive.ControlSessionAdapter`. Decodes incoming control
//! protocol frames from a `FragmentSource` and dispatches them to the
//! conductor as `ControlRequest` enum values.

use aeron_archive_codecs::buffer::Slice;
use aeron_archive_codecs::header::MessageHeaderDecoder;
use aeron_archive_codecs::messages::{
    ArchiveIdRequest, AttachSegmentsRequest, AuthConnectRequest, BoundedReplayRequest,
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
use aeron_archive_codecs::SCHEMA_ID;

use crate::client::transport::FragmentSource;

/// Every supported incoming request, fully decoded. The variant names mirror
/// the SBE message names so dispatch and code review are mechanical.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlRequest {
    Connect(ConnectRequest),
    AuthConnect(AuthConnectRequest),
    CloseSession(CloseSessionRequest),
    KeepAlive(KeepAliveRequest),
    Ping(Ping),
    ChallengeResponse(ChallengeResponse),
    ArchiveId(ArchiveIdRequest),

    StartRecording(StartRecordingRequest),
    StartRecording2(StartRecordingRequest2),
    StopRecording(StopRecordingRequest),
    StopRecordingSubscription(StopRecordingSubscriptionRequest),
    StopRecordingByIdentity(StopRecordingByIdentityRequest),
    ExtendRecording(ExtendRecordingRequest),
    ExtendRecording2(ExtendRecordingRequest2),
    TruncateRecording(TruncateRecordingRequest),
    UpdateChannel(UpdateChannelRequest),
    PurgeRecording(PurgeRecordingRequest),

    ListRecording(ListRecordingRequest),
    ListRecordings(ListRecordingsRequest),
    ListRecordingsForUri(ListRecordingsForUriRequest),
    ListRecordingSubscriptions(ListRecordingSubscriptionsRequest),
    FindLastMatchingRecording(FindLastMatchingRecordingRequest),
    RecordingPosition(RecordingPositionRequest),
    StartPosition(StartPositionRequest),
    StopPosition(StopPositionRequest),
    MaxRecordedPosition(MaxRecordedPositionRequest),

    Replay(ReplayRequest),
    BoundedReplay(BoundedReplayRequest),
    StopReplay(StopReplayRequest),
    StopAllReplays(StopAllReplaysRequest),
    ReplayToken(ReplayTokenRequest),

    Replicate2(ReplicateRequest2),
    StopReplication(StopReplicationRequest),

    DetachSegments(DetachSegmentsRequest),
    DeleteDetachedSegments(DeleteDetachedSegmentsRequest),
    PurgeSegments(PurgeSegmentsRequest),
    AttachSegments(AttachSegmentsRequest),
    MigrateSegments(MigrateSegmentsRequest),

    /// Recognised schema but unrecognised template id.
    Unknown {
        template_id: u16,
        body: Vec<u8>,
    },
    /// Unrecognised schema id (probably a different protocol on the same
    /// stream).
    OtherSchema {
        schema_id: u16,
    },
}

/// Decode one frame into a `ControlRequest`.
pub fn decode_request(frame: &[u8]) -> ControlRequest {
    let h = MessageHeaderDecoder::wrap(Slice::new(frame), 0);
    if h.schema_id() != SCHEMA_ID {
        return ControlRequest::OtherSchema {
            schema_id: h.schema_id(),
        };
    }
    macro_rules! try_decode {
        ($ty:ty, $variant:ident) => {{
            <$ty>::decode(Slice::new(frame))
                .map(ControlRequest::$variant)
                .unwrap_or(ControlRequest::Unknown {
                    template_id: <$ty>::TEMPLATE_ID,
                    body: frame.to_vec(),
                })
        }};
    }
    match h.template_id() {
        ConnectRequest::TEMPLATE_ID => try_decode!(ConnectRequest, Connect),
        AuthConnectRequest::TEMPLATE_ID => try_decode!(AuthConnectRequest, AuthConnect),
        CloseSessionRequest::TEMPLATE_ID => try_decode!(CloseSessionRequest, CloseSession),
        KeepAliveRequest::TEMPLATE_ID => try_decode!(KeepAliveRequest, KeepAlive),
        Ping::TEMPLATE_ID => try_decode!(Ping, Ping),
        ChallengeResponse::TEMPLATE_ID => try_decode!(ChallengeResponse, ChallengeResponse),
        ArchiveIdRequest::TEMPLATE_ID => try_decode!(ArchiveIdRequest, ArchiveId),
        StartRecordingRequest::TEMPLATE_ID => try_decode!(StartRecordingRequest, StartRecording),
        StartRecordingRequest2::TEMPLATE_ID => {
            try_decode!(StartRecordingRequest2, StartRecording2)
        }
        StopRecordingRequest::TEMPLATE_ID => try_decode!(StopRecordingRequest, StopRecording),
        StopRecordingSubscriptionRequest::TEMPLATE_ID => {
            try_decode!(StopRecordingSubscriptionRequest, StopRecordingSubscription)
        }
        StopRecordingByIdentityRequest::TEMPLATE_ID => {
            try_decode!(StopRecordingByIdentityRequest, StopRecordingByIdentity)
        }
        ExtendRecordingRequest::TEMPLATE_ID => {
            try_decode!(ExtendRecordingRequest, ExtendRecording)
        }
        ExtendRecordingRequest2::TEMPLATE_ID => {
            try_decode!(ExtendRecordingRequest2, ExtendRecording2)
        }
        TruncateRecordingRequest::TEMPLATE_ID => {
            try_decode!(TruncateRecordingRequest, TruncateRecording)
        }
        UpdateChannelRequest::TEMPLATE_ID => try_decode!(UpdateChannelRequest, UpdateChannel),
        PurgeRecordingRequest::TEMPLATE_ID => try_decode!(PurgeRecordingRequest, PurgeRecording),
        ListRecordingRequest::TEMPLATE_ID => try_decode!(ListRecordingRequest, ListRecording),
        ListRecordingsRequest::TEMPLATE_ID => try_decode!(ListRecordingsRequest, ListRecordings),
        ListRecordingsForUriRequest::TEMPLATE_ID => {
            try_decode!(ListRecordingsForUriRequest, ListRecordingsForUri)
        }
        ListRecordingSubscriptionsRequest::TEMPLATE_ID => {
            try_decode!(
                ListRecordingSubscriptionsRequest,
                ListRecordingSubscriptions
            )
        }
        FindLastMatchingRecordingRequest::TEMPLATE_ID => {
            try_decode!(FindLastMatchingRecordingRequest, FindLastMatchingRecording)
        }
        RecordingPositionRequest::TEMPLATE_ID => {
            try_decode!(RecordingPositionRequest, RecordingPosition)
        }
        StartPositionRequest::TEMPLATE_ID => try_decode!(StartPositionRequest, StartPosition),
        StopPositionRequest::TEMPLATE_ID => try_decode!(StopPositionRequest, StopPosition),
        MaxRecordedPositionRequest::TEMPLATE_ID => {
            try_decode!(MaxRecordedPositionRequest, MaxRecordedPosition)
        }
        ReplayRequest::TEMPLATE_ID => try_decode!(ReplayRequest, Replay),
        BoundedReplayRequest::TEMPLATE_ID => try_decode!(BoundedReplayRequest, BoundedReplay),
        StopReplayRequest::TEMPLATE_ID => try_decode!(StopReplayRequest, StopReplay),
        StopAllReplaysRequest::TEMPLATE_ID => try_decode!(StopAllReplaysRequest, StopAllReplays),
        ReplayTokenRequest::TEMPLATE_ID => try_decode!(ReplayTokenRequest, ReplayToken),
        ReplicateRequest2::TEMPLATE_ID => try_decode!(ReplicateRequest2, Replicate2),
        StopReplicationRequest::TEMPLATE_ID => {
            try_decode!(StopReplicationRequest, StopReplication)
        }
        DetachSegmentsRequest::TEMPLATE_ID => try_decode!(DetachSegmentsRequest, DetachSegments),
        DeleteDetachedSegmentsRequest::TEMPLATE_ID => {
            try_decode!(DeleteDetachedSegmentsRequest, DeleteDetachedSegments)
        }
        PurgeSegmentsRequest::TEMPLATE_ID => try_decode!(PurgeSegmentsRequest, PurgeSegments),
        AttachSegmentsRequest::TEMPLATE_ID => try_decode!(AttachSegmentsRequest, AttachSegments),
        MigrateSegmentsRequest::TEMPLATE_ID => {
            try_decode!(MigrateSegmentsRequest, MigrateSegments)
        }
        other => ControlRequest::Unknown {
            template_id: other,
            body: frame.to_vec(),
        },
    }
}

/// Drains incoming requests and forwards them to a handler.
pub struct ControlSessionAdapter;

impl ControlSessionAdapter {
    /// Drain up to `fragment_limit` incoming frames from `source`, calling
    /// `handler(req)` for each decoded request. Returns the number of
    /// frames consumed.
    pub fn poll<S: FragmentSource, H: FnMut(ControlRequest)>(
        source: &S,
        fragment_limit: usize,
        mut handler: H,
    ) -> usize {
        let mut frames = Vec::new();
        let consumed = source.poll(fragment_limit, |frame| frames.push(frame.to_vec()));
        for f in frames {
            handler(decode_request(&f));
        }
        consumed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::archive_proxy::ArchiveProxy;
    use crate::client::transport::{CapturePublication, ReplayFragmentSource};
    use aeron_archive_codecs::messages::types::SourceLocation;

    /// Round-trip every command through the proxy and adapter, asserting we
    /// recover the same logical request.
    #[test]
    fn proxy_to_adapter_roundtrip_for_every_command() {
        let pub_ = CapturePublication::new();
        let mut proxy = ArchiveProxy::new(&pub_);

        // Fire one of each request kind.
        proxy.connect("aeron:udp", 1, 1, 0x0d_0000).unwrap();
        proxy
            .auth_connect("aeron:udp", 1, 2, 0x0d_0000, &[1, 2], "ci")
            .unwrap();
        proxy.close_session(1).unwrap();
        proxy.keep_alive(1, 3).unwrap();
        proxy.ping(1).unwrap();
        proxy.challenge_response(1, 4, &[5]).unwrap();
        proxy.archive_id(1, 5).unwrap();
        proxy
            .start_recording("ch", 7, SourceLocation::Local, 1, 6)
            .unwrap();
        proxy
            .start_recording2("ch", 7, SourceLocation::Remote, true, 1, 7)
            .unwrap();
        proxy.stop_recording("ch", 7, 1, 8).unwrap();
        proxy.stop_recording_subscription(99, 1, 9).unwrap();
        proxy.stop_recording_by_identity(99, 1, 10).unwrap();
        proxy
            .extend_recording("ch", 7, SourceLocation::Local, 99, 1, 11)
            .unwrap();
        proxy
            .extend_recording2("ch", 7, SourceLocation::Local, false, 99, 1, 12)
            .unwrap();
        proxy.truncate_recording(99, 4096, 1, 13).unwrap();
        proxy.update_channel(99, "newch", 1, 14).unwrap();
        proxy.purge_recording(99, 1, 15).unwrap();
        proxy.list_recording(99, 1, 16).unwrap();
        proxy.list_recordings(0, 100, 1, 17).unwrap();
        proxy
            .list_recordings_for_uri(0, 100, "ch", 7, 1, 18)
            .unwrap();
        proxy
            .list_recording_subscriptions(0, 100, "ch", 7, true, 1, 19)
            .unwrap();
        proxy
            .find_last_matching_recording(0, "ch", 7, 0xCAFE, 1, 20)
            .unwrap();
        proxy.recording_position(99, 1, 21).unwrap();
        proxy.start_position(99, 1, 22).unwrap();
        proxy.stop_position(99, 1, 23).unwrap();
        proxy.max_recorded_position(99, 1, 24).unwrap();
        proxy
            .replay(
                99,
                "aeron:ipc",
                7,
                &crate::client::ReplayParams::new(),
                1,
                25,
            )
            .unwrap();
        let mut bounded = crate::client::ReplayParams::new();
        bounded.bounding_limit_counter_id(99);
        proxy.replay(99, "aeron:ipc", 7, &bounded, 1, 26).unwrap();
        proxy.stop_replay(7, 1, 27).unwrap();
        proxy.stop_all_replays(99, 1, 28).unwrap();
        proxy.replay_token(99, 1, 29).unwrap();
        proxy
            .replicate(
                99,
                7,
                "aeron:udp",
                &crate::client::ReplicationParams::new(),
                1,
                30,
            )
            .unwrap();
        proxy.stop_replication(7, 1, 31).unwrap();
        proxy.detach_segments(99, 4096, 1, 32).unwrap();
        proxy.delete_detached_segments(99, 1, 33).unwrap();
        proxy.purge_segments(99, 4096, 1, 34).unwrap();
        proxy.attach_segments(99, 1, 35).unwrap();
        proxy.migrate_segments(1, 2, 1, 36).unwrap();

        // Pump frames into a fragment source and drain via the adapter.
        let src = ReplayFragmentSource::new();
        for f in pub_.frames() {
            src.push(f);
        }
        let mut requests = Vec::new();
        ControlSessionAdapter::poll(&src, 100, |r| requests.push(r));
        assert_eq!(requests.len(), 38);

        // Spot-check a few request kinds round-tripped correctly.
        assert!(matches!(requests[0], ControlRequest::Connect(_)));
        assert!(matches!(requests[1], ControlRequest::AuthConnect(_)));
        // Indices 26 and 27 are the unbounded then bounded replay.
        assert!(matches!(requests[26], ControlRequest::Replay(_)));
        assert!(matches!(requests[27], ControlRequest::BoundedReplay(_)));
        assert!(matches!(
            requests.last().unwrap(),
            ControlRequest::MigrateSegments(_)
        ));

        // Every request decoded — no Unknown / OtherSchema.
        for r in &requests {
            assert!(!matches!(
                r,
                ControlRequest::Unknown { .. } | ControlRequest::OtherSchema { .. }
            ));
        }
    }

    #[test]
    fn unknown_template_passes_through_as_unknown() {
        let mut frame = vec![0u8; 16];
        frame[2..4].copy_from_slice(&9999u16.to_le_bytes());
        frame[4..6].copy_from_slice(&SCHEMA_ID.to_le_bytes());
        match decode_request(&frame) {
            ControlRequest::Unknown { template_id, .. } => assert_eq!(template_id, 9999),
            other => panic!("unexpected: {:?}", other),
        }
    }
}
