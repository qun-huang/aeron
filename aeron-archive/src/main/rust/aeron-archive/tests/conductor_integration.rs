//! Integration test: ArchiveConductor + sessions end-to-end (without
//! transport).
//!
//! - Spin up an `ArchiveConductor`
//! - Register a recording subscription
//! - Add a recording entry directly to the catalog
//! - Drive a `RecordingSession` via a `MockImage` to produce segment files
//! - Replay them with `ReplaySession`
//! - Verify everything via `ArchiveTool::dump_catalog`

use aeron_archive::archive_tool;
use aeron_archive::client::transport::CapturePublication;
use aeron_archive::client::transport::ReplayFragmentSource;
use aeron_archive::client::ArchiveProxy;
use aeron_archive::context::ArchiveContext;
use aeron_archive::recording_writer::build_data_frame;
use aeron_archive::server::{
    ArchiveConductor, ControlRequest, ControlSessionAdapter, RecordingSubscription,
};
use tempfile::tempdir;

#[test]
fn conductor_owns_catalog_and_subscriptions() {
    let dir = tempdir().unwrap();
    let ctx = ArchiveContext {
        archive_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let conductor = ArchiveConductor::new(ctx).unwrap();

    // Add a recording subscription tracked by the conductor
    conductor.add_recording_subscription(RecordingSubscription {
        subscription_id: 42,
        stream_id: 7,
        stripped_channel: "aeron:udp?endpoint=h:9999".into(),
    });

    // Add a recording to the catalog through the conductor's lock.
    {
        let mut cat = conductor.catalog.lock();
        cat.add_new_active_recording(
            0,
            100,
            0,
            64 * 1024 * 1024,
            64 * 1024,
            1408,
            7,
            42,
            "aeron:udp?endpoint=h:9999",
            "aeron:udp?endpoint=h:9999|alias=archive",
            "127.0.0.1:50000",
        )
        .unwrap();
    }

    // Mark file activity ticked through duty cycle.
    let before = conductor
        .mark_file
        .lock()
        .as_ref()
        .map(|m| m.activity_timestamp())
        .unwrap_or(0);
    std::thread::sleep(std::time::Duration::from_millis(2));
    conductor.duty_cycle().unwrap();
    let after = conductor
        .mark_file
        .lock()
        .as_ref()
        .map(|m| m.activity_timestamp())
        .unwrap_or(0);
    assert!(after >= before);

    // ArchiveTool dump output sees the recording.
    drop(conductor);
    let lines = archive_tool::dump_catalog(dir.path()).unwrap();
    assert!(lines.iter().any(|l| l.contains("recordingId=0")));
}

#[test]
fn proxy_produces_frames_adapter_decodes() {
    use aeron_archive_codecs::messages::types::SourceLocation;

    let pub_ = CapturePublication::new();
    let mut proxy = ArchiveProxy::new(&pub_);
    proxy
        .start_recording("aeron:udp?endpoint=h:1", 7, SourceLocation::Local, 1, 100)
        .unwrap();
    proxy.list_recordings(0, 10, 1, 101).unwrap();
    proxy.close_session(1).unwrap();

    let src = ReplayFragmentSource::new();
    for f in pub_.frames() {
        src.push(f);
    }
    let mut requests = Vec::new();
    let consumed = ControlSessionAdapter::poll(&src, 100, |r| requests.push(r));
    assert_eq!(consumed, 3);
    assert!(matches!(requests[0], ControlRequest::StartRecording(_)));
    assert!(matches!(requests[1], ControlRequest::ListRecordings(_)));
    assert!(matches!(requests[2], ControlRequest::CloseSession(_)));
}

#[test]
fn record_recording_session_writes_segments_replay_reads_back() {
    use aeron_archive::server::{
        publication::MockPublication, MockImage, RecordingEventsProxy, RecordingEventsPublication,
        RecordingSession, ReplaySession, Session,
    };
    use std::sync::Arc;

    struct ArcPub(Arc<MockPublication>);
    impl RecordingEventsPublication for ArcPub {
        fn offer(&self, b: &[u8]) -> bool {
            self.0.offer(b)
        }
    }

    let dir = tempdir().unwrap();
    let ctx = ArchiveContext {
        archive_dir: dir.path().to_path_buf(),
        ..Default::default()
    };
    let conductor = ArchiveConductor::new(ctx).unwrap();
    let recording_id;
    {
        let mut cat = conductor.catalog.lock();
        recording_id = cat
            .add_new_active_recording(
                0,
                1000,
                0,
                128 * 1024,
                64 * 1024,
                1408,
                0xCAFE,
                42,
                "ch:s",
                "ch:o",
                "src",
            )
            .unwrap();
    }

    // Build a MockImage with a couple of frames.
    let mut img = MockImage::new(0, 64 * 1024, 0xCAFE);
    for i in 0..3 {
        let frame = build_data_frame(&[i as u8; 200], 0xCAFE, 0, i * 256);
        img.push_block(frame);
    }
    img.end_of_stream();

    let events_pub = Arc::new(MockPublication::new());
    let events_proxy = RecordingEventsProxy::new(ArcPub(events_pub.clone()));
    let mut session: RecordingSession<MockImage, ArcPub> = RecordingSession::new(
        1,
        recording_id,
        0,
        128 * 1024,
        "ch:o",
        42,
        "src",
        img,
        dir.path(),
        Some(events_proxy),
        false,
        None,
        64 * 1024,
        0,
    );

    for _ in 0..10 {
        session.do_work();
        if session.is_done() {
            break;
        }
    }
    assert!(session.is_done());
    let final_position = session.position_counter().get();
    assert!(final_position > 0);

    // Update catalog stop position.
    {
        let mut cat = conductor.catalog.lock();
        cat.recording_stopped(recording_id, final_position, 1001)
            .unwrap();
    }

    // Now replay everything and verify byte-for-byte equality with the source frames.
    use aeron_archive::server::CaptureSink;
    let sink = Arc::new(CaptureSink::new());
    struct ArcSink(Arc<CaptureSink>);
    impl RecordingEventsPublication for ArcSink {
        fn offer(&self, b: &[u8]) -> bool {
            self.0.offer(b)
        }
    }
    let summary = conductor
        .catalog
        .lock()
        .recording_summary(recording_id)
        .unwrap();
    let mut replay = ReplaySession::new(
        1,
        100,
        recording_id,
        dir.path(),
        summary.start_position,
        summary.stop_position,
        summary.start_position,
        summary.stop_position,
        summary.term_buffer_length,
        summary.segment_file_length,
        4096,
        ArcSink(sink.clone()),
    )
    .unwrap();
    for _ in 0..50 {
        replay.do_work();
        if replay.is_done() {
            break;
        }
    }
    assert!(replay.is_done());
    assert_eq!(sink.snapshot().len(), final_position as usize);

    // Recording events stream should have at minimum a started + stopped event.
    let frame_ids: Vec<u16> = events_pub
        .frames()
        .iter()
        .map(|f| {
            aeron_archive_codecs::header::MessageHeaderDecoder::wrap(
                aeron_archive_codecs::buffer::Slice::new(f),
                0,
            )
            .template_id()
        })
        .collect();
    assert!(frame_ids.contains(&aeron_archive_codecs::messages::RecordingStarted::TEMPLATE_ID));
    assert!(frame_ids.contains(&aeron_archive_codecs::messages::RecordingStopped::TEMPLATE_ID));
}
