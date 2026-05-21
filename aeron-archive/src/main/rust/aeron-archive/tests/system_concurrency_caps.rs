//! System test: verify that the archive enforces the same concurrency
//! limits Java's `ArchiveConductor` enforces:
//!
//! - `aeron.archive.max.concurrent.recordings` — the (N+1)th
//!   `StartRecording` returns an `Error` response with
//!   `error_code = MAX_RECORDINGS (8)`.
//! - `aeron.archive.max.concurrent.replays` — the (N+1)th `Replay`
//!   returns `MAX_REPLAYS (7)`.
//! - Duplicate `StartRecording` on the same channel+stream returns
//!   `ACTIVE_RECORDING (2)`.
//!
//! Without these, a misbehaving client can fork unbounded subscriptions
//! / replay sessions on the server, which is the kind of footgun a
//! production deployment cannot tolerate.
//!
//! Run with:
//! ```text
//!   cargo test --features aeron-archive/rusteron-transport \
//!       --test system_concurrency_caps -- --ignored
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, ReplayRequest,
    StartRecordingRequest, StopRecordingSubscriptionRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;

struct Server {
    child: Child,
    aeron_dir: String,
    archive_dir: String,
}

impl Server {
    fn launch(
        aeron_dir: &str,
        archive_dir: &str,
        control: &str,
        max_recordings: i32,
        max_replays: i32,
    ) -> Self {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        let mut cmd = Command::new(bin);
        cmd.arg(format!("-Daeron.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.dir={}", archive_dir))
            .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.control.channel={}", control))
            .arg("-Daeron.archive.control.stream.id=10")
            .arg(format!(
                "-Daeron.archive.max.concurrent.recordings={}",
                max_recordings
            ))
            .arg(format!(
                "-Daeron.archive.max.concurrent.replays={}",
                max_replays
            ))
            .arg("-Daeron.dir.delete.on.start=true")
            .arg("-Daeron.dir.delete.on.shutdown=true")
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .env("RUST_LOG", "info");
        Self {
            child: cmd.spawn().expect("spawn archive-server"),
            aeron_dir: aeron_dir.into(),
            archive_dir: archive_dir.into(),
        }
    }
    fn await_mark(&self) {
        let p = format!("{}/archive-mark.dat", self.aeron_dir);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(15) {
            if let Ok(m) = std::fs::metadata(&p) {
                if m.len() >= MARK_HEADER_LEN {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("mark file");
    }
    fn shutdown(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.archive_dir);
    }
}

fn offer_or_panic<E: Encodable>(cp: &RusteronControlPublication, req: &E, name: &str) {
    let mut buf = vec![0u8; req.encoded_length().max(256)];
    let n = req.encode(&mut buf);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(3) {
        if matches!(cp.offer(&buf[..n]), OfferResult::Sent(_)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("could not send {}", name);
}

trait Encodable {
    fn encoded_length(&self) -> usize;
    fn encode(&self, buf: &mut [u8]) -> usize;
}
impl Encodable for ConnectRequest {
    fn encoded_length(&self) -> usize {
        ConnectRequest::encoded_length(self)
    }
    fn encode(&self, buf: &mut [u8]) -> usize {
        ConnectRequest::encode(self, buf).unwrap()
    }
}
impl Encodable for StartRecordingRequest {
    fn encoded_length(&self) -> usize {
        StartRecordingRequest::encoded_length(self)
    }
    fn encode(&self, buf: &mut [u8]) -> usize {
        StartRecordingRequest::encode(self, buf).unwrap()
    }
}
impl Encodable for ReplayRequest {
    fn encoded_length(&self) -> usize {
        ReplayRequest::encoded_length(self)
    }
    fn encode(&self, buf: &mut [u8]) -> usize {
        ReplayRequest::encode(self, buf).unwrap()
    }
}
impl Encodable for RecordingPositionRequest {
    fn encoded_length(&self) -> usize {
        RecordingPositionRequest::encoded_length(self)
    }
    fn encode(&self, buf: &mut [u8]) -> usize {
        RecordingPositionRequest::encode(self, buf).unwrap()
    }
}
impl Encodable for StopRecordingSubscriptionRequest {
    fn encoded_length(&self) -> usize {
        StopRecordingSubscriptionRequest::encoded_length(self)
    }
    fn encode(&self, buf: &mut [u8]) -> usize {
        StopRecordingSubscriptionRequest::encode(self, buf).unwrap()
    }
}

fn await_response_for(
    poller: &mut ControlResponsePoller,
    fs: &RusteronFragmentSource,
    cor_id: i64,
) -> (ControlResponseCode, i64, String) {
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        poller.poll(fs, 16);
        if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
            if r.correlation_id == cor_id {
                return (r.code, r.relevant_id, r.error_message.clone());
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!(
        "timed out waiting for response to correlation_id={}",
        cor_id
    );
}

#[test]
#[ignore = "spawns archive-server subprocess + media driver"]
fn enforces_max_concurrent_recordings_and_duplicate_detection() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-caps-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-caps-{}-arc", now);
    let control = "aeron:ipc?term-length=64k";

    // max_concurrent_recordings = 2
    let server = Server::launch(&aeron_dir, &archive_dir, control, 2, 4);
    server.await_mark();

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=64k|alias=caps-resp";
    let resp_stream_id = 99;

    let pub_poll = aeron
        .async_add_publication(&control.to_string().into_c_string(), 10)
        .unwrap();
    let sub_poll = aeron
        .async_add_subscription(
            &resp_channel.to_string().into_c_string(),
            resp_stream_id,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();

    let start = Instant::now();
    let (mut publication, mut subscription) = (None, None);
    while start.elapsed() < Duration::from_secs(5) {
        if publication.is_none() {
            if let Ok(Some(p)) = pub_poll.poll() {
                publication = Some(p);
            }
        }
        if subscription.is_none() {
            if let Ok(Some(s)) = sub_poll.poll() {
                subscription = Some(s);
            }
        }
        if publication.is_some() && subscription.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let publication = publication.expect("pub");
    let subscription = subscription.expect("sub");
    let start = Instant::now();
    while !publication.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(publication.is_connected(), "control pub not connected");

    let cp = RusteronControlPublication::new(publication);
    let fs = RusteronFragmentSource::new(subscription);

    // Connect.
    let mut cid: i64 = 1;
    let connect = ConnectRequest {
        correlation_id: cid,
        response_stream_id: resp_stream_id,
        version: aeron_archive_codecs::SCHEMA_VERSION as i32,
        response_channel: resp_channel.to_string(),
    };
    offer_or_panic(&cp, &connect, "connect");
    let mut poller = ControlResponsePoller::new();
    let (code, cs_id, _) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(code, ControlResponseCode::Ok);

    // First StartRecording — should succeed.
    cid += 1;
    let mk_start = |cor: i64, ch: &str| StartRecordingRequest {
        control_session_id: cs_id,
        correlation_id: cor,
        stream_id: 1500,
        source_location: SourceLocation::Local,
        channel: ch.to_string(),
    };
    offer_or_panic(&cp, &mk_start(cid, "aeron:ipc?alias=caps-a"), "start-1");
    let (code, _, _) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(code, ControlResponseCode::Ok, "first StartRecording");

    // Duplicate (same channel+stream) — should be rejected with ACTIVE_RECORDING.
    cid += 1;
    offer_or_panic(&cp, &mk_start(cid, "aeron:ipc?alias=caps-a"), "start-dup");
    let (code, rel, msg) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(
        code,
        ControlResponseCode::Error,
        "duplicate channel rejected"
    );
    assert_eq!(
        rel, 2,
        "duplicate must come back with ErrorCode::ActiveRecording (2), got {} ({})",
        rel, msg
    );

    // Second distinct StartRecording — should succeed (fills the cap of 2).
    cid += 1;
    offer_or_panic(&cp, &mk_start(cid, "aeron:ipc?alias=caps-b"), "start-2");
    let (code, _, _) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(code, ControlResponseCode::Ok, "second StartRecording");

    // Third (cap exceeded) — should be rejected with MAX_RECORDINGS.
    cid += 1;
    offer_or_panic(&cp, &mk_start(cid, "aeron:ipc?alias=caps-c"), "start-3");
    let (code, rel, msg) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(
        code,
        ControlResponseCode::Error,
        "third StartRecording rejected"
    );
    assert_eq!(
        rel, 8,
        "must come back with ErrorCode::MaxRecordings (8), got {} ({})",
        rel, msg
    );

    server.shutdown();
}

#[test]
#[ignore = "spawns archive-server subprocess + media driver"]
fn enforces_max_concurrent_replays() {
    // Run with max_concurrent_replays = 1 so the (1+1)th in-flight replay
    // hits the cap. We need a recording with at least one byte so the
    // replay can actually open; we then leave the first replay's
    // publication unsubscribed (no consumer) so the slot stays "active".
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-replay-cap-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-replay-cap-{}-arc", now);
    let control = "aeron:ipc?term-length=64k";

    let server = Server::launch(&aeron_dir, &archive_dir, control, 4, 1);
    server.await_mark();

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=64k|alias=replay-cap-resp";
    let resp_stream_id = 99;
    let data_channel = "aeron:ipc?term-length=64k|alias=replay-cap-data";
    let data_stream_id = 1600;

    let pub_poll = aeron
        .async_add_publication(&control.to_string().into_c_string(), 10)
        .unwrap();
    let resp_sub_poll = aeron
        .async_add_subscription(
            &resp_channel.to_string().into_c_string(),
            resp_stream_id,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let data_pub_poll = aeron
        .async_add_publication(&data_channel.to_string().into_c_string(), data_stream_id)
        .unwrap();

    let start = Instant::now();
    let (mut control_pub, mut resp_sub, mut data_pub) = (None, None, None);
    while start.elapsed() < Duration::from_secs(5) {
        if control_pub.is_none() {
            if let Ok(Some(p)) = pub_poll.poll() {
                control_pub = Some(p);
            }
        }
        if resp_sub.is_none() {
            if let Ok(Some(s)) = resp_sub_poll.poll() {
                resp_sub = Some(s);
            }
        }
        if data_pub.is_none() {
            if let Ok(Some(p)) = data_pub_poll.poll() {
                data_pub = Some(p);
            }
        }
        if control_pub.is_some() && resp_sub.is_some() && data_pub.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let control_pub = control_pub.expect("control pub");
    let resp_sub = resp_sub.expect("resp sub");
    let data_pub = data_pub.expect("data pub");
    let start = Instant::now();
    while !control_pub.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(control_pub.is_connected());

    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);

    // Connect.
    let mut cid: i64 = 1;
    offer_or_panic(
        &cp,
        &ConnectRequest {
            correlation_id: cid,
            response_stream_id: resp_stream_id,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: resp_channel.to_string(),
        },
        "connect",
    );
    let mut poller = ControlResponsePoller::new();
    let (code, cs_id, _) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(code, ControlResponseCode::Ok);

    // StartRecording.
    cid += 1;
    offer_or_panic(
        &cp,
        &StartRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream_id,
            source_location: SourceLocation::Local,
            channel: data_channel.to_string(),
        },
        "start_recording",
    );
    let (code, sub_id, _) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(code, ControlResponseCode::Ok);

    // Wait for the data publication to connect to the archive subscription.
    let start = Instant::now();
    while !data_pub.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        data_pub.is_connected(),
        "data pub never connected to archive"
    );

    // Publish a couple of payloads so the recording has bytes to replay.
    let payload = vec![0xCDu8; 1024];
    for _ in 0..16 {
        let start = Instant::now();
        loop {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                break;
            }
            if start.elapsed() > Duration::from_secs(2) {
                panic!("data offer timed out");
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    let target_pos = data_pub.position();

    // Wait until the catalog has caught up to target_pos.
    let recording_id = 0i64;
    let catchup = Instant::now();
    let mut current_pos = 0i64;
    while catchup.elapsed() < Duration::from_secs(8) {
        cid += 1;
        offer_or_panic(
            &cp,
            &RecordingPositionRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                recording_id,
            },
            "recording_position",
        );
        let (code, pos, _) = await_response_for(&mut poller, &fs, cid);
        if code == ControlResponseCode::Ok {
            current_pos = pos;
            if current_pos >= target_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        current_pos >= target_pos,
        "recording did not catch up: cur={} target={}",
        current_pos,
        target_pos
    );

    // Stop the recording so the replay can target a finite range without
    // racing the writer.
    cid += 1;
    offer_or_panic(
        &cp,
        &StopRecordingSubscriptionRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            subscription_id: sub_id,
        },
        "stop_recording_subscription",
    );
    let (code, _, _) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(code, ControlResponseCode::Ok);

    // First Replay — succeeds. Note: we deliberately do NOT subscribe to
    // the replay channel, so the replay publication has no consumer and
    // the replay slot stays "active" (bytes_remaining > 0 because no
    // `offer()` ever lands).
    cid += 1;
    offer_or_panic(
        &cp,
        &ReplayRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            recording_id,
            position: 0,
            length: target_pos,
            replay_stream_id: 2002,
            file_io_max_length: 0,
            replay_token: 0,
            replay_channel: "aeron:ipc?term-length=64k|alias=replay-cap-rep".into(),
        },
        "replay-1",
    );
    let (code, _rel, _) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(code, ControlResponseCode::Ok, "first Replay");

    // Second Replay — must hit MAX_REPLAYS.
    cid += 1;
    offer_or_panic(
        &cp,
        &ReplayRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            recording_id,
            position: 0,
            length: target_pos,
            replay_stream_id: 2003,
            file_io_max_length: 0,
            replay_token: 0,
            replay_channel: "aeron:ipc?term-length=64k|alias=replay-cap-rep-2".into(),
        },
        "replay-2",
    );
    let (code, rel, msg) = await_response_for(&mut poller, &fs, cid);
    assert_eq!(code, ControlResponseCode::Error, "second Replay rejected");
    assert_eq!(
        rel, 7,
        "must come back with ErrorCode::MaxReplays (7), got {} ({})",
        rel, msg
    );

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    server.shutdown();
}
