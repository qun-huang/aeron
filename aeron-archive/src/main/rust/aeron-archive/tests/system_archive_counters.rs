//! P2 #14: archive system-counter parity.
//!
//! The Rust archive publishes its live state into the Aeron CnC
//! counters file using the same type ids + label/key layout as the
//! Java archive, so `aeron-stat` and the Java tooling can read it:
//!
//!   * 100 `RecordingPos`              (per recording — covered elsewhere)
//!   * 101 `Archive Errors`
//!   * 102 `Archive Control Sessions`
//!   * 111 `Archive Recording Sessions`
//!   * 112 `Archive Replay Sessions`
//!
//! This test boots a real archive, drives one control session + one
//! live recording, then reads the counters back through the rusteron
//! counters reader and asserts the type ids, label format, archive-id
//! key, and live values.
//!
//! Run with:
//! ```text
//!   cargo test --features aeron-archive/rusteron-transport \
//!       --test system_archive_counters -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::collections::HashMap;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::status::archive_counters as ac;
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, ReplayRequest,
    StartRecordingRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;

struct Server {
    child: Child,
    aeron_dir: String,
    archive_dir: String,
}
impl Server {
    fn launch(aeron_dir: &str, archive_dir: &str, control: &str) -> Self {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        let mut cmd = Command::new(bin);
        for kv in [
            format!("-Daeron.dir={}", aeron_dir),
            format!("-Daeron.archive.dir={}", archive_dir),
            format!("-Daeron.archive.mark.file.dir={}", aeron_dir),
            format!("-Daeron.archive.control.channel={}", control),
            "-Daeron.archive.control.stream.id=10".into(),
            "-Daeron.archive.id=42".into(),
            "-Daeron.dir.delete.on.start=true".into(),
            "-Daeron.dir.delete.on.shutdown=true".into(),
        ] {
            cmd.arg(kv);
        }
        cmd.stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .env("RUST_LOG", "info");
        Self {
            child: cmd.spawn().expect("spawn"),
            aeron_dir: aeron_dir.into(),
            archive_dir: archive_dir.into(),
        }
    }
    fn await_mark(&self) {
        let p = format!("{}/archive-mark.dat", self.aeron_dir);
        let s = Instant::now();
        while s.elapsed() < Duration::from_secs(15) {
            if let Ok(m) = std::fs::metadata(&p) {
                if m.len() >= MARK_HEADER_LEN {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("mark file never appeared");
    }
    fn shutdown(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.archive_dir);
    }
}

trait Encodable {
    fn encoded_length(&self) -> usize;
    fn encode(&self, buf: &mut [u8]) -> usize;
}
macro_rules! impl_enc {
    ($($t:ty),+) => { $(
        impl Encodable for $t {
            fn encoded_length(&self) -> usize { Self::encoded_length(self) }
            fn encode(&self, buf: &mut [u8]) -> usize { Self::encode(self, buf).unwrap() }
        }
    )+ };
}
impl_enc!(
    ConnectRequest,
    StartRecordingRequest,
    RecordingPositionRequest,
    ReplayRequest
);

fn send<E: Encodable>(p: &RusteronControlPublication, m: &E) {
    let mut buf = vec![0u8; m.encoded_length()];
    let n = m.encode(&mut buf);
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(3) {
        if matches!(p.offer(&buf[..n]), OfferResult::Sent(_)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("offer timeout");
}

fn await_resp(
    p: &mut ControlResponsePoller,
    src: &RusteronFragmentSource,
    cid: i64,
    t: Duration,
) -> Option<aeron_archive_codecs::messages::ControlResponse> {
    let s = Instant::now();
    while s.elapsed() < t {
        p.poll(src, 1);
        while let Some(ev) = p.take_next_event() {
            if let ControlResponseEvent::Response(r) = ev {
                if r.correlation_id == cid {
                    return Some(r);
                }
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    None
}

fn wait_pub(a: &Aeron, ch: &str, sid: i32) -> rusteron_client::AeronPublication {
    let p = a
        .async_add_publication(&ch.to_string().into_c_string(), sid)
        .unwrap();
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(x)) = p.poll() {
            return x;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("pub never resolved");
}
fn wait_sub(a: &Aeron, ch: &str, sid: i32) -> rusteron_client::AeronSubscription {
    let p = a
        .async_add_subscription(
            &ch.to_string().into_c_string(),
            sid,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(x)) = p.poll() {
            return x;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("sub never resolved");
}

/// Snapshot the four archive system counters keyed by type id →
/// (value, label, decoded archive id from key).
fn snapshot_counters(aeron: &Aeron) -> HashMap<i32, (i64, String, Option<i64>)> {
    let reader = aeron.counters_reader();
    let mut out = HashMap::new();
    reader.foreach_counter_once(|value, _id, type_id, key, label| {
        if (101..=112).contains(&type_id) {
            out.insert(type_id, (value, label.to_string(), ac::decode_key(key)));
        }
    });
    out
}

#[test]
#[ignore = "requires aeron media driver"]
fn archive_system_counters_published_and_live() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-counters-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-counters-{}-archive", now);
    let control_channel = "aeron:ipc?term-length=64k";

    let server = Server::launch(&aeron_dir, &archive_dir, control_channel);
    server.await_mark();

    let aeron_ctx = AeronContext::new().unwrap();
    aeron_ctx
        .set_dir(&aeron_dir.clone().into_c_string())
        .unwrap();
    let aeron = Aeron::new(&aeron_ctx).unwrap();
    aeron.start().unwrap();

    // All twelve archive counters (101–112) should exist shortly after
    // startup (allocated in launch). Poll briefly for them to appear.
    let all_ids = [101, 102, 103, 104, 105, 106, 107, 108, 109, 110, 111, 112];
    let s = Instant::now();
    let mut snap = snapshot_counters(&aeron);
    while snap.len() < all_ids.len() && s.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(50));
        snap = snapshot_counters(&aeron);
    }
    for id in all_ids {
        assert!(
            snap.contains_key(&id),
            "missing archive counter type_id={}; present={:?}",
            id,
            snap.keys().collect::<Vec<_>>()
        );
        // archive-id key must decode to 42 on every counter.
        assert_eq!(snap[&id].2, Some(42), "archive-id key for type_id={}", id);
    }

    // Count/identity counters use the `"<name> - archiveId=<id>"` label.
    let expect_label = |type_id: i32, name: &str| {
        let (_, label, _) = snap.get(&type_id).expect("counter present");
        assert_eq!(label, &ac::counter_label(name, 42), "label for {}", type_id);
    };
    expect_label(ac::ARCHIVE_ERROR_COUNT_TYPE_ID, ac::ARCHIVE_ERRORS_NAME);
    expect_label(
        ac::ARCHIVE_CONTROL_SESSIONS_TYPE_ID,
        ac::ARCHIVE_CONTROL_SESSIONS_NAME,
    );
    expect_label(
        ac::ARCHIVE_RECORDING_SESSION_COUNT_TYPE_ID,
        ac::ARCHIVE_RECORDING_SESSIONS_NAME,
    );
    expect_label(
        ac::ARCHIVE_REPLAY_SESSION_COUNT_TYPE_ID,
        ac::ARCHIVE_REPLAY_SESSIONS_NAME,
    );
    // Recorder/replayer timing counters carry Java's exact names.
    expect_label(
        ac::ARCHIVE_RECORDER_MAX_WRITE_TIME_TYPE_ID,
        ac::ARCHIVE_RECORDER_MAX_WRITE_TIME_NAME,
    );
    expect_label(
        ac::ARCHIVE_REPLAYER_TOTAL_READ_BYTES_TYPE_ID,
        ac::ARCHIVE_REPLAYER_TOTAL_READ_BYTES_NAME,
    );
    // Conductor cycle-time labels embed the threading mode.
    assert_eq!(
        snap[&ac::ARCHIVE_MAX_CYCLE_TIME_TYPE_ID].1,
        ac::counter_label(&ac::conductor_max_cycle_time_name("DEDICATED"), 42)
    );
    println!("all 12 archive counters (101-112) present with Java-matching labels/keys");

    // ---- Drive one control session + one live recording ----
    let control_pub_raw = wait_pub(&aeron, control_channel, 10);
    let response_channel = "aeron:ipc?term-length=64k|alias=ctr-resp";
    let response_stream_id = 99;
    let response_sub = wait_sub(&aeron, response_channel, response_stream_id);
    let s = Instant::now();
    while !control_pub_raw.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    let control_pub = RusteronControlPublication::new(control_pub_raw);
    let src = RusteronFragmentSource::new(response_sub);
    let mut poller = ControlResponsePoller::new();

    send(
        &control_pub,
        &ConnectRequest {
            correlation_id: 1,
            response_stream_id,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: response_channel.into(),
        },
    );
    let resp = await_resp(&mut poller, &src, 1, Duration::from_secs(5)).expect("connect");
    assert_eq!(resp.code, ControlResponseCode::Ok);
    let cs = resp.relevant_id;

    let data_channel = "aeron:ipc?term-length=64k|alias=ctr-data";
    let data_stream: i32 = 1800;
    send(
        &control_pub,
        &StartRecordingRequest {
            control_session_id: cs,
            correlation_id: 2,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
    );
    assert_eq!(
        await_resp(&mut poller, &src, 2, Duration::from_secs(5))
            .expect("start_recording")
            .code,
        ControlResponseCode::Ok
    );

    // Publish so the recording image binds and the recording becomes live.
    let data_pub = wait_pub(&aeron, data_channel, data_stream);
    let s = Instant::now();
    while !data_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    for _ in 0..8 {
        let s = Instant::now();
        loop {
            if data_pub.offer(
                &b"y".repeat(512),
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            ) > 0
            {
                break;
            }
            if s.elapsed() > Duration::from_secs(2) {
                panic!("publish stalled");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    // Wait for the recording to be live.
    let mut corr = 100i64;
    let s = Instant::now();
    loop {
        corr += 1;
        send(
            &control_pub,
            &RecordingPositionRequest {
                control_session_id: cs,
                correlation_id: corr,
                recording_id: 0,
            },
        );
        if let Some(rp) = await_resp(&mut poller, &src, corr, Duration::from_secs(2)) {
            if rp.code == ControlResponseCode::Ok && rp.relevant_id > 0 {
                break;
            }
        }
        assert!(
            s.elapsed() < Duration::from_secs(15),
            "recording never went live"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // Now the live counters must reflect: >=1 control session, >=1
    // recording session, and the recorder throughput counters must have
    // advanced (we wrote 8×512 bytes). Poll for the conductor refresh.
    let s = Instant::now();
    loop {
        let snap = snapshot_counters(&aeron);
        let control_sessions = snap[&ac::ARCHIVE_CONTROL_SESSIONS_TYPE_ID].0;
        let recording_sessions = snap[&ac::ARCHIVE_RECORDING_SESSION_COUNT_TYPE_ID].0;
        let rec_bytes = snap[&ac::ARCHIVE_RECORDER_TOTAL_WRITE_BYTES_TYPE_ID].0;
        let rec_time = snap[&ac::ARCHIVE_RECORDER_TOTAL_WRITE_TIME_TYPE_ID].0;
        if control_sessions >= 1 && recording_sessions >= 1 && rec_bytes > 0 && rec_time > 0 {
            println!(
                "live counters: control_sessions={} recording_sessions={} recorder_bytes={} recorder_ns={}",
                control_sessions, recording_sessions, rec_bytes, rec_time
            );
            break;
        }
        assert!(
            s.elapsed() < Duration::from_secs(10),
            "counters never reflected live state (control={}, recording={}, rec_bytes={}, rec_ns={})",
            control_sessions,
            recording_sessions,
            rec_bytes,
            rec_time
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    // ---- Drive a replay so the replayer throughput counters advance ----
    let replay_channel = "aeron:ipc?term-length=64k|alias=ctr-replay";
    let replay_stream: i32 = 2500;
    let replay_sub = wait_sub(&aeron, replay_channel, replay_stream);
    send(
        &control_pub,
        &ReplayRequest {
            control_session_id: cs,
            correlation_id: 200,
            recording_id: 0,
            position: 0,
            length: i64::MAX,
            replay_stream_id: replay_stream,
            file_io_max_length: 0,
            replay_token: 0,
            replay_channel: replay_channel.into(),
        },
    );
    let rr = await_resp(&mut poller, &src, 200, Duration::from_secs(5)).expect("replay resp");
    assert_eq!(
        rr.code,
        ControlResponseCode::Ok,
        "replay should start: {:?}",
        rr.error_message
    );
    // Drain a few replayed fragments so the reader actually runs.
    let replay_src = RusteronFragmentSource::new(replay_sub);
    let s = Instant::now();
    let mut replay_bytes_seen = 0usize;
    while replay_bytes_seen == 0 && s.elapsed() < Duration::from_secs(10) {
        aeron_archive::client::transport::FragmentSource::poll(&replay_src, 16, |b| {
            replay_bytes_seen += b.len();
        });
        if replay_bytes_seen == 0 {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    assert!(replay_bytes_seen > 0, "replay delivered no data");

    // Replayer throughput counters (109/110) must now be non-zero.
    let s = Instant::now();
    loop {
        let snap = snapshot_counters(&aeron);
        let read_bytes = snap[&ac::ARCHIVE_REPLAYER_TOTAL_READ_BYTES_TYPE_ID].0;
        let read_ns = snap[&ac::ARCHIVE_REPLAYER_TOTAL_READ_TIME_TYPE_ID].0;
        if read_bytes > 0 && read_ns > 0 {
            println!(
                "live counters: replayer_bytes={} replayer_ns={}",
                read_bytes, read_ns
            );
            break;
        }
        assert!(
            s.elapsed() < Duration::from_secs(10),
            "replayer counters never advanced (bytes={}, ns={})",
            read_bytes,
            read_ns
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    drop(control_pub);
    drop(src);
    drop(replay_src);
    drop(data_pub);
    drop(aeron);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&aeron_dir);
    println!("archive system counters: published + live values verified");
}
