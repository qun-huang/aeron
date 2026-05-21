//! P9 system test: drives the `AeronArchive` synchronous facade over a real
//! Aeron transport (rusteron-client + embedded media driver) against an
//! in-process "echo archive" that decodes incoming control requests via
//! `ControlSessionAdapter` and responds via `ControlResponseProxy`.
//!
//! Run with:
//! ```text
//!   cargo test --features aeron-archive/rusteron-transport \
//!       --test system_aeron_archive -- --ignored
//! ```
//!
//! Or just run all `--ignored` tests in the rusteron build:
//! ```text
//!   cargo test --features aeron-archive/rusteron-transport -- --ignored
//! ```
//!
//! The test is `#[ignore]`-gated because it requires the embedded driver
//! (which spawns a kernel thread, takes a moment to bring up, and writes to
//! `/dev/shm`).

#![cfg(feature = "rusteron-transport")]

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use aeron_archive::client::transport::ControlPublication;
use aeron_archive::client::{AeronArchive, AeronArchiveContext};
use aeron_archive::server::publication::RecordingEventsPublication;
use aeron_archive::server::{ControlRequest, ControlResponseProxy, ControlSessionAdapter};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::{ControlResponseCode, RecordingDescriptor};
use rusteron_client::{Aeron, AeronContext, AeronPublication, AeronSubscription, IntoCString};
use rusteron_media_driver::{AeronDriver, AeronDriverContext};

/// Adapter so we can use a `RusteronControlPublication` where a
/// `RecordingEventsPublication` (server-side trait) is expected.
struct ServerSidePub(RusteronControlPublication);
impl RecordingEventsPublication for ServerSidePub {
    fn offer(&self, bytes: &[u8]) -> bool {
        matches!(
            self.0.offer(bytes),
            aeron_archive::client::transport::OfferResult::Sent(_)
        )
    }
}

fn create_pub(aeron: &Aeron, channel: &str, stream_id: i32) -> AeronPublication {
    let poller = aeron
        .async_add_publication(&channel.to_string().into_c_string(), stream_id)
        .unwrap();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(p)) = poller.poll() {
            return p;
        }
        thread::sleep(Duration::from_millis(5));
    }
    panic!("publication did not become ready");
}

fn create_sub(aeron: &Aeron, channel: &str, stream_id: i32) -> AeronSubscription {
    let poller = aeron
        .async_add_subscription(
            &channel.to_string().into_c_string(),
            stream_id,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(s)) = poller.poll() {
            return s;
        }
        thread::sleep(Duration::from_millis(5));
    }
    panic!("subscription did not become ready");
}

fn wait_connected(p: &AeronPublication) {
    let start = Instant::now();
    while !p.is_connected() && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(p.is_connected(), "publication never connected");
}

#[test]
#[ignore = "requires aeron media driver"]
fn aeron_archive_facade_over_real_transport() {
    // ---- Embedded media driver ----
    let driver_ctx = AeronDriverContext::new().unwrap();
    driver_ctx.set_dir_delete_on_shutdown(true).unwrap();
    driver_ctx.set_dir_delete_on_start(true).unwrap();
    let dir = format!("/tmp/aeron-archive-rs-system-{}", Aeron::epoch_clock());
    driver_ctx.set_dir(&dir.into_c_string()).unwrap();
    let (stop, driver_handle) = AeronDriver::launch_embedded(driver_ctx.clone(), false);

    // ---- Aeron client ----
    let ctx = AeronContext::new().unwrap();
    ctx.set_dir(&driver_ctx.get_dir().into_c_string()).unwrap();
    let aeron = Aeron::new(&ctx).unwrap();
    aeron.start().unwrap();

    // ---- Channels ----
    // Client → server (control request stream): client publishes, server subscribes.
    let request_channel = "aeron:ipc?term-length=64k";
    let request_stream_id: i32 = 10001;
    // Server → client (control response stream): server publishes, client subscribes.
    let response_channel = "aeron:ipc?term-length=64k";
    let response_stream_id: i32 = 10002;

    let client_request_pub = create_pub(&aeron, request_channel, request_stream_id);
    let server_request_sub = create_sub(&aeron, request_channel, request_stream_id);
    let server_response_pub = create_pub(&aeron, response_channel, response_stream_id);
    let client_response_sub = create_sub(&aeron, response_channel, response_stream_id);

    wait_connected(&client_request_pub);
    wait_connected(&server_response_pub);

    // ---- Wrap with our trait adapters ----
    let client_pub = RusteronControlPublication::new(client_request_pub);
    let client_sub = Arc::new(RusteronFragmentSource::new(client_response_sub));

    // ---- Spin up an in-process "echo archive" thread ----
    let server_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let echo_done = server_done.clone();
    let echo_handle = thread::spawn(move || {
        let server_sub = RusteronFragmentSource::new(server_request_sub);
        let server_pub = RusteronControlPublication::new(server_response_pub);
        let mut response_proxy = ControlResponseProxy::new(ServerSidePub(server_pub));
        // Track responses we've already sent for `list_recordings`.
        while !echo_done.load(Ordering::SeqCst) {
            let mut requests: Vec<ControlRequest> = Vec::new();
            ControlSessionAdapter::poll(&server_sub, 16, |r| requests.push(r));
            for req in requests {
                handle_request(&req, &mut response_proxy);
            }
            thread::sleep(Duration::from_millis(2));
        }
    });

    // ---- Drive the AeronArchive facade ----
    // The facade wants references to publication + subscription; pass them.
    let facade_ctx = AeronArchiveContext::default();
    let mut archive = AeronArchive::new(&client_pub, &*client_sub, facade_ctx);

    // start_recording → expect subscription id (we stub 42).
    let sub_id = archive
        .start_recording(
            "aeron:udp?endpoint=h:9999",
            7,
            aeron_archive_codecs::messages::types::SourceLocation::Local,
        )
        .expect("start_recording failed");
    assert_eq!(sub_id, 42);

    // recording_position(99) → echo archive returns 1024.
    let pos = archive.recording_position(99).expect("recording_position");
    assert_eq!(pos, 1024);

    // list_recordings(0, 3) → echo archive returns 3 descriptors.
    let recordings = archive.list_recordings(0, 3).expect("list_recordings");
    assert_eq!(recordings.len(), 3);
    assert_eq!(recordings[0].recording_id, 0);
    assert_eq!(recordings[2].recording_id, 2);

    // list_recording(99) → echo archive returns RecordingUnknown.
    let none = archive.list_recording(99).expect("list_recording");
    assert!(none.is_none(), "expected RecordingUnknown");

    // Tear down.
    server_done.store(true, Ordering::SeqCst);
    let _ = echo_handle.join();
    drop(archive);
    drop(client_pub);
    drop(client_sub);

    drop(aeron);
    stop.store(true, Ordering::SeqCst);
    let _ = driver_handle.join();
}

/// Echo archive: handle each decoded request and emit the right response so
/// the client's facade sees what it expects.
fn handle_request<P: RecordingEventsPublication>(
    req: &ControlRequest,
    proxy: &mut ControlResponseProxy<P>,
) {
    match req {
        ControlRequest::StartRecording(r) => {
            // Reply OK with relevantId = 42 (subscription id stub).
            let _ = proxy.send_ok(r.control_session_id, r.correlation_id, 42, 0);
        }
        ControlRequest::RecordingPosition(r) => {
            let _ = proxy.send_ok(r.control_session_id, r.correlation_id, 1024, 0);
        }
        ControlRequest::ListRecordings(r) => {
            // Stream 3 descriptors followed by an OK.
            for i in 0..r.record_count.min(3) {
                let d = RecordingDescriptor {
                    control_session_id: r.control_session_id,
                    correlation_id: r.correlation_id,
                    recording_id: i as i64,
                    start_position: 0,
                    stop_position: 1024,
                    initial_term_id: 7,
                    segment_file_length: 64 * 1024 * 1024,
                    term_buffer_length: 64 * 1024,
                    mtu_length: 1408,
                    session_id: 0xCAFE,
                    stream_id: 7,
                    stripped_channel: "ch".into(),
                    original_channel: "orig".into(),
                    source_identity: "src".into(),
                    ..Default::default()
                };
                let _ = proxy.send_descriptor(&d);
            }
        }
        ControlRequest::ListRecording(r) => {
            // Reply RECORDING_UNKNOWN for any id we receive.
            let _ = proxy.send_response(
                r.control_session_id,
                r.correlation_id,
                r.recording_id,
                ControlResponseCode::RecordingUnknown,
                0,
                "echo: unknown",
            );
        }
        ControlRequest::CloseSession(_) => {}
        // For everything else, send a generic OK so the facade's await
        // loop terminates.
        other => {
            let (cs, cor) = correlation_of(other);
            let _ = proxy.send_ok(cs, cor, 0, 0);
        }
    }
}

fn correlation_of(req: &ControlRequest) -> (i64, i64) {
    use ControlRequest::*;
    match req {
        Connect(r) => (0, r.correlation_id),
        AuthConnect(r) => (0, r.correlation_id),
        KeepAlive(r) => (r.control_session_id, r.correlation_id),
        ChallengeResponse(r) => (r.control_session_id, r.correlation_id),
        StopRecording(r) => (r.control_session_id, r.correlation_id),
        StopRecordingSubscription(r) => (r.control_session_id, r.correlation_id),
        StopRecordingByIdentity(r) => (r.control_session_id, r.correlation_id),
        ExtendRecording(r) => (r.control_session_id, r.correlation_id),
        ExtendRecording2(r) => (r.control_session_id, r.correlation_id),
        TruncateRecording(r) => (r.control_session_id, r.correlation_id),
        UpdateChannel(r) => (r.control_session_id, r.correlation_id),
        ListRecordingsForUri(r) => (r.control_session_id, r.correlation_id),
        ListRecordingSubscriptions(r) => (r.control_session_id, r.correlation_id),
        FindLastMatchingRecording(r) => (r.control_session_id, r.correlation_id),
        StopPosition(r) => (r.control_session_id, r.correlation_id),
        StartPosition(r) => (r.control_session_id, r.correlation_id),
        MaxRecordedPosition(r) => (r.control_session_id, r.correlation_id),
        Replay(r) => (r.control_session_id, r.correlation_id),
        BoundedReplay(r) => (r.control_session_id, r.correlation_id),
        StopReplay(r) => (r.control_session_id, r.correlation_id),
        StopAllReplays(r) => (r.control_session_id, r.correlation_id),
        ReplayToken(r) => (r.control_session_id, r.correlation_id),
        Replicate2(r) => (r.control_session_id, r.correlation_id),
        StopReplication(r) => (r.control_session_id, r.correlation_id),
        DetachSegments(r) => (r.control_session_id, r.correlation_id),
        DeleteDetachedSegments(r) => (r.control_session_id, r.correlation_id),
        PurgeSegments(r) => (r.control_session_id, r.correlation_id),
        AttachSegments(r) => (r.control_session_id, r.correlation_id),
        MigrateSegments(r) => (r.control_session_id, r.correlation_id),
        ArchiveId(r) => (r.control_session_id, r.correlation_id),
        PurgeRecording(r) => (r.control_session_id, r.correlation_id),
        StartRecording(r) => (r.control_session_id, r.correlation_id),
        StartRecording2(r) => (r.control_session_id, r.correlation_id),
        RecordingPosition(r) => (r.control_session_id, r.correlation_id),
        ListRecordings(r) => (r.control_session_id, r.correlation_id),
        ListRecording(r) => (r.control_session_id, r.correlation_id),
        Ping(_) => (0, 0),
        CloseSession(_) => (0, 0),
        Unknown { .. } | OtherSchema { .. } => (0, 0),
    }
}
