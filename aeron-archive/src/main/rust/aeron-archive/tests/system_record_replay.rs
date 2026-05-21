//! End-to-end data-plane test: record bytes published to a stream, then
//! replay them back and verify content. Spawns `archive-server` as a
//! subprocess, talks to it via the standard SBE control protocol, and
//! drives a real Aeron data publisher → archive recording → archive replay
//! → real Aeron data subscriber loop.

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, ListRecordingsForUriRequest, RecordingPositionRequest,
    ReplayRequest, StartRecordingRequest, StopRecordingSubscriptionRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const ARCHIVE_MARK_FILE_HEADER_LENGTH: u64 = 8 * 1024;

struct ServerProcess {
    child: Child,
    aeron_dir: String,
    archive_dir: String,
}

impl ServerProcess {
    fn launch(aeron_dir: &str, archive_dir: &str, control_channel: &str) -> Self {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        let mut cmd = Command::new(bin);
        cmd.arg(format!("-Daeron.dir={}", aeron_dir));
        cmd.arg(format!("-Daeron.archive.dir={}", archive_dir));
        cmd.arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir));
        cmd.arg(format!(
            "-Daeron.archive.control.channel={}",
            control_channel
        ));
        cmd.arg("-Daeron.archive.control.stream.id=10");
        cmd.arg("-Daeron.dir.delete.on.start=true");
        cmd.arg("-Daeron.dir.delete.on.shutdown=true");
        cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
        cmd.env("RUST_LOG", "info");
        let child = cmd.spawn().expect("failed to spawn archive-server");
        Self {
            child,
            aeron_dir: aeron_dir.to_string(),
            archive_dir: archive_dir.to_string(),
        }
    }

    fn await_mark_file(&self) {
        let mark_file = format!("{}/archive-mark.dat", self.aeron_dir);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(15) {
            if let Ok(meta) = std::fs::metadata(&mark_file) {
                if meta.len() >= ARCHIVE_MARK_FILE_HEADER_LENGTH {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("archive-server did not produce mark file");
    }

    fn shutdown(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.archive_dir);
    }
}

fn send<E: Encodable>(pub_: &RusteronControlPublication, m: &E) {
    let mut buf = vec![0u8; m.encoded_length()];
    let n = m.encode(&mut buf);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(3) {
        if matches!(pub_.offer(&buf[..n]), OfferResult::Sent(_)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("publication offer timed out");
}

trait Encodable {
    fn encoded_length(&self) -> usize;
    fn encode(&self, buf: &mut [u8]) -> usize;
}

macro_rules! impl_encodable {
    ($($t:ty),+) => { $(
        impl Encodable for $t {
            fn encoded_length(&self) -> usize { Self::encoded_length(self) }
            fn encode(&self, buf: &mut [u8]) -> usize { Self::encode(self, buf).unwrap() }
        }
    )+ };
}
impl_encodable!(
    ConnectRequest,
    StartRecordingRequest,
    StopRecordingSubscriptionRequest,
    ReplayRequest,
    RecordingPositionRequest,
    ListRecordingsForUriRequest
);

fn await_response(
    poller: &mut ControlResponsePoller,
    src: &RusteronFragmentSource,
    correlation_id: i64,
    timeout: Duration,
) -> Option<aeron_archive_codecs::messages::ControlResponse> {
    let start = Instant::now();
    while start.elapsed() < timeout {
        poller.poll(src, 16);
        if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
            if r.correlation_id == correlation_id {
                return Some(r.clone());
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    None
}

#[test]
#[ignore = "requires aeron media driver and spawns subprocess"]
fn record_and_replay_data_plane_round_trip() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-rec-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-rec-{}-archive", now);
    let control_channel = "aeron:ipc?term-length=64k";

    let server = ServerProcess::launch(&aeron_dir, &archive_dir, control_channel);
    server.await_mark_file();

    // Connect Rust client.
    let aeron_ctx = AeronContext::new().unwrap();
    aeron_ctx
        .set_dir(&aeron_dir.clone().into_c_string())
        .unwrap();
    let aeron = Aeron::new(&aeron_ctx).unwrap();
    aeron.start().unwrap();

    // Control pub/sub.
    let control_pub = wait_for_pub(&aeron, control_channel, 10);
    let response_channel = "aeron:ipc?term-length=64k|alias=archive-resp";
    let response_stream_id = 99;
    let response_sub = wait_for_sub(&aeron, response_channel, response_stream_id);
    wait_for_connected(&control_pub);
    let control_pub = RusteronControlPublication::new(control_pub);
    let response_src = RusteronFragmentSource::new(response_sub);

    // Connect.
    send(
        &control_pub,
        &ConnectRequest {
            correlation_id: 1,
            response_stream_id,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: response_channel.to_string(),
        },
    );
    let mut poller = ControlResponsePoller::new();
    let resp =
        await_response(&mut poller, &response_src, 1, Duration::from_secs(5)).expect("connect ok");
    assert_eq!(resp.code, ControlResponseCode::Ok);
    let cs_id = resp.relevant_id;

    // Start recording on a data stream.
    let data_channel = "aeron:ipc?term-length=64k|alias=archive-data";
    let data_stream_id: i32 = 1001;
    send(
        &control_pub,
        &StartRecordingRequest {
            control_session_id: cs_id,
            correlation_id: 2,
            stream_id: data_stream_id,
            source_location: SourceLocation::Local,
            channel: data_channel.to_string(),
        },
    );
    let resp = await_response(&mut poller, &response_src, 2, Duration::from_secs(5))
        .expect("start_recording ok");
    assert_eq!(resp.code, ControlResponseCode::Ok);
    let subscription_id = resp.relevant_id;

    // Publish 5 messages on the data stream — server's recording subscription
    // will see them.
    let data_pub = wait_for_pub(&aeron, data_channel, data_stream_id);
    wait_for_connected(&data_pub);
    let payloads = vec![
        b"hello-1".to_vec(),
        b"hello-2".to_vec(),
        b"hello-3".to_vec(),
        b"hello-4".to_vec(),
        b"hello-5".to_vec(),
    ];
    for p in &payloads {
        let start = Instant::now();
        loop {
            let r = data_pub.offer(
                p,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r >= 0 {
                break;
            }
            if start.elapsed() > Duration::from_secs(3) {
                panic!("data offer backpressured");
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    // Wait for recording position to reach the published bytes.
    let target_bytes: i64 = payloads
        .iter()
        .map(|p| (32 + p.len() + 31) & !31)
        .sum::<usize>() as i64;
    // ListRecordingsForUri to get the recording_id.
    let mut recording_id_opt: Option<i64> = None;
    let recording_start = Instant::now();
    while recording_start.elapsed() < Duration::from_secs(10) {
        let cor_id = 3 + recording_start.elapsed().as_millis() as i64 % 1000;
        send(
            &control_pub,
            &ListRecordingsForUriRequest {
                control_session_id: cs_id,
                correlation_id: cor_id,
                from_recording_id: 0,
                record_count: 10,
                stream_id: data_stream_id,
                channel: data_channel.to_string(),
            },
        );
        let mut got_id: Option<i64> = None;
        let inner_start = Instant::now();
        while inner_start.elapsed() < Duration::from_millis(500) && got_id.is_none() {
            // Pull one fragment at a time so descriptor + tally aren't
            // collapsed into a single `last_event`.
            let n = poller.poll(&response_src, 1);
            if n > 0 {
                if let Some(ControlResponseEvent::RecordingDescriptor(d)) = poller.last_event() {
                    if d.correlation_id == cor_id {
                        got_id = Some(d.recording_id);
                    }
                }
            } else {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        if let Some(id) = got_id {
            recording_id_opt = Some(id);
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let recording_id = recording_id_opt.expect("recording descriptor never appeared");

    // Wait for recording_position to catch up.
    let pos_start = Instant::now();
    let mut last_pos = 0i64;
    while pos_start.elapsed() < Duration::from_secs(10) {
        let cor_id = 1000 + pos_start.elapsed().as_millis() as i64 % 1000;
        send(
            &control_pub,
            &RecordingPositionRequest {
                control_session_id: cs_id,
                correlation_id: cor_id,
                recording_id,
            },
        );
        if let Some(r) = await_response(
            &mut poller,
            &response_src,
            cor_id,
            Duration::from_millis(500),
        ) {
            last_pos = r.relevant_id;
            if last_pos >= target_bytes {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        last_pos >= target_bytes,
        "recording position {} did not reach target {}",
        last_pos,
        target_bytes
    );

    // Stop recording.
    send(
        &control_pub,
        &StopRecordingSubscriptionRequest {
            control_session_id: cs_id,
            correlation_id: 5000,
            subscription_id,
        },
    );
    let _ = await_response(&mut poller, &response_src, 5000, Duration::from_secs(5));

    // Start replay onto a new channel.
    let replay_channel = "aeron:ipc?term-length=64k|alias=archive-replay";
    let replay_stream_id: i32 = 2002;
    let replay_sub = wait_for_sub(&aeron, replay_channel, replay_stream_id);

    send(
        &control_pub,
        &ReplayRequest {
            control_session_id: cs_id,
            correlation_id: 6000,
            recording_id,
            position: 0,
            length: i64::MAX,
            replay_stream_id,
            file_io_max_length: 64 * 1024,
            replay_token: 0,
            replay_channel: replay_channel.to_string(),
        },
    );
    let r = await_response(&mut poller, &response_src, 6000, Duration::from_secs(5))
        .expect("replay ok");
    assert_eq!(r.code, ControlResponseCode::Ok);

    // Receive replayed payloads.
    let mut received: Vec<Vec<u8>> = Vec::new();
    let recv_start = Instant::now();
    while received.len() < payloads.len() && recv_start.elapsed() < Duration::from_secs(10) {
        let _ = replay_sub.poll_once(
            |msg, _hdr| {
                received.push(msg.to_vec());
            },
            16,
        );
        std::thread::sleep(Duration::from_millis(5));
    }

    assert_eq!(
        received.len(),
        payloads.len(),
        "replay returned {} payloads, expected {}",
        received.len(),
        payloads.len()
    );
    for (i, p) in payloads.iter().enumerate() {
        assert_eq!(&received[i], p, "payload {} mismatch", i);
    }

    drop(control_pub);
    drop(response_src);
    drop(data_pub);
    drop(replay_sub);
    drop(aeron);
    server.shutdown();
}

fn wait_for_pub(aeron: &Aeron, channel: &str, stream_id: i32) -> rusteron_client::AeronPublication {
    let poller = aeron
        .async_add_publication(&channel.to_string().into_c_string(), stream_id)
        .unwrap();
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(p)) = poller.poll() {
            return p;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("publication did not become ready");
}

fn wait_for_sub(
    aeron: &Aeron,
    channel: &str,
    stream_id: i32,
) -> rusteron_client::AeronSubscription {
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
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("subscription did not become ready");
}

fn wait_for_connected(p: &rusteron_client::AeronPublication) {
    let start = Instant::now();
    while !p.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(p.is_connected());
}
