//! P2 #15: error-code emission parity.
//!
//! The `ErrorCode` enum already matches Java's `ArchiveException`
//! constants (0–16). This test proves the *server* emits the typed
//! codes Java emits in the equivalent situations, so clients that
//! `match` on `relevantId` behave identically against the Rust archive:
//!
//!   * `UNKNOWN_REPLAY` (6)  — stop_replay with an unknown session id.
//!   * `EMPTY_RECORDING` (15) — replay from a position with nothing to
//!     replay (position == stopPosition of a stopped recording).
//!
//! Run with:
//! ```text
//!   cargo test --features aeron-archive/rusteron-transport \
//!       --test system_error_codes -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, ExtendRecordingRequest, RecordingPositionRequest,
    ReplayRequest, StartRecordingRequest, StopPositionRequest, StopRecordingSubscriptionRequest,
    StopReplayRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;
const UNKNOWN_REPLAY: i64 = 6;
const INVALID_EXTENSION: i64 = 9;
const EMPTY_RECORDING: i64 = 15;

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
    StopRecordingSubscriptionRequest,
    StopPositionRequest,
    RecordingPositionRequest,
    ReplayRequest,
    StopReplayRequest,
    ExtendRecordingRequest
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

#[test]
#[ignore = "requires aeron media driver"]
fn server_emits_typed_error_codes() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-errcodes-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-errcodes-{}-archive", now);
    let control_channel = "aeron:ipc?term-length=64k";

    let server = Server::launch(&aeron_dir, &archive_dir, control_channel);
    server.await_mark();

    let aeron_ctx = AeronContext::new().unwrap();
    aeron_ctx
        .set_dir(&aeron_dir.clone().into_c_string())
        .unwrap();
    let aeron = Aeron::new(&aeron_ctx).unwrap();
    aeron.start().unwrap();

    let control_pub_raw = wait_pub(&aeron, control_channel, 10);
    let response_channel = "aeron:ipc?term-length=64k|alias=err-resp";
    let response_stream_id = 99;
    let response_sub = wait_sub(&aeron, response_channel, response_stream_id);
    let s = Instant::now();
    while !control_pub_raw.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    let control_pub = RusteronControlPublication::new(control_pub_raw);
    let src = RusteronFragmentSource::new(response_sub);
    let mut poller = ControlResponsePoller::new();

    // ---- Connect ----
    send(
        &control_pub,
        &ConnectRequest {
            correlation_id: 1,
            response_stream_id,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: response_channel.into(),
        },
    );
    let resp = await_resp(&mut poller, &src, 1, Duration::from_secs(5)).expect("connect resp");
    assert_eq!(resp.code, ControlResponseCode::Ok);
    let cs = resp.relevant_id;

    // ---- UNKNOWN_REPLAY: stop a replay session that doesn't exist ----
    send(
        &control_pub,
        &StopReplayRequest {
            control_session_id: cs,
            correlation_id: 2,
            replay_session_id: 0x7FFF_FFFF_FFFF,
        },
    );
    let r = await_resp(&mut poller, &src, 2, Duration::from_secs(5)).expect("stop_replay resp");
    assert_eq!(
        r.code,
        ControlResponseCode::Error,
        "stop_replay of unknown session must be an Error"
    );
    assert_eq!(
        r.relevant_id, UNKNOWN_REPLAY,
        "expected UNKNOWN_REPLAY(6), got code={} msg={:?}",
        r.relevant_id, r.error_message
    );
    println!(
        "stop_replay(unknown) -> UNKNOWN_REPLAY ({:?})",
        r.error_message
    );

    // ---- Record a little data so we have a stopped, non-empty recording ----
    let data_channel = "aeron:ipc?term-length=64k|alias=err-data";
    let data_stream: i32 = 1700;
    send(
        &control_pub,
        &StartRecordingRequest {
            control_session_id: cs,
            correlation_id: 3,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
    );
    let r = await_resp(&mut poller, &src, 3, Duration::from_secs(5)).expect("start_recording resp");
    assert_eq!(r.code, ControlResponseCode::Ok);
    let subscription_id = r.relevant_id;

    let data_pub = wait_pub(&aeron, data_channel, data_stream);
    let s = Instant::now();
    while !data_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    for _ in 0..16 {
        let s = Instant::now();
        loop {
            if data_pub.offer(
                &b"x".repeat(512),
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
    let pub_pos = data_pub.position();

    // Wait until recording 0 has captured up to pub_pos.
    let mut corr = 10i64;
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
            if rp.code == ControlResponseCode::Ok && rp.relevant_id >= pub_pos {
                break;
            }
        }
        assert!(
            s.elapsed() < Duration::from_secs(15),
            "recording never caught up"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // ---- Stop the recording subscription ----
    send(
        &control_pub,
        &StopRecordingSubscriptionRequest {
            control_session_id: cs,
            correlation_id: 20,
            subscription_id,
        },
    );
    let _ = await_resp(&mut poller, &src, 20, Duration::from_secs(5));

    // ---- Query the finalised stop position ----
    let mut stop_pos = -1i64;
    let s = Instant::now();
    let mut c = 30i64;
    while s.elapsed() < Duration::from_secs(10) {
        c += 1;
        send(
            &control_pub,
            &StopPositionRequest {
                control_session_id: cs,
                correlation_id: c,
                recording_id: 0,
            },
        );
        if let Some(sp) = await_resp(&mut poller, &src, c, Duration::from_secs(2)) {
            if sp.code == ControlResponseCode::Ok && sp.relevant_id > 0 {
                stop_pos = sp.relevant_id;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert!(stop_pos > 0, "could not read a positive stop position");

    // ---- EMPTY_RECORDING: replay starting exactly at the stop position ----
    // Nothing to replay from there → Java emits EMPTY_RECORDING.
    send(
        &control_pub,
        &ReplayRequest {
            control_session_id: cs,
            correlation_id: 40,
            recording_id: 0,
            position: stop_pos,
            length: 1024,
            replay_stream_id: 2002,
            file_io_max_length: 0,
            replay_token: 0,
            replay_channel: "aeron:ipc?term-length=64k|alias=err-replay".into(),
        },
    );
    let r = await_resp(&mut poller, &src, 40, Duration::from_secs(5)).expect("replay resp");
    assert_eq!(
        r.code,
        ControlResponseCode::Error,
        "replay at stop position must be an Error"
    );
    assert_eq!(
        r.relevant_id, EMPTY_RECORDING,
        "expected EMPTY_RECORDING(15), got code={} msg={:?}",
        r.relevant_id, r.error_message
    );
    println!(
        "replay(at stop_pos={}) -> EMPTY_RECORDING ({:?})",
        stop_pos, r.error_message
    );

    // ---- INVALID_EXTENSION: extend the stopped recording 0 (term=64k)
    // with a channel whose term-length is 1m. The same stream id is used
    // (a different stream would be UNKNOWN_RECORDING). The archive starts
    // the extend subscription and replies OK; when the mismatched-term
    // image binds, `bind_image_to_recording` rejects it with
    // INVALID_EXTENSION on the same correlation id (mirrors Java's
    // validateImageForExtendRecording).
    //
    // Drop the original term=64k publisher first — otherwise its still-live
    // IPC image would re-bind to the extend subscription (same stream id)
    // with the matching 64k term and no mismatch would occur.
    drop(data_pub);
    std::thread::sleep(Duration::from_millis(300));
    let ext_channel = "aeron:ipc?term-length=1m|alias=err-data-ext";
    send(
        &control_pub,
        &ExtendRecordingRequest {
            control_session_id: cs,
            correlation_id: 50,
            recording_id: 0,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: ext_channel.into(),
        },
    );
    // Connect a publisher with the mismatched term-length so an image
    // binds and triggers the validation.
    let ext_pub = wait_pub(&aeron, ext_channel, data_stream);
    let s = Instant::now();
    while !ext_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    for _ in 0..4 {
        let s = Instant::now();
        loop {
            if ext_pub.offer(
                &b"z".repeat(256),
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            ) > 0
            {
                break;
            }
            if s.elapsed() > Duration::from_secs(2) {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    // Poll correlation 50 for the INVALID_EXTENSION error. The extend
    // first replies OK (subscription started); we tolerate that and wait
    // for the subsequent Error once the image binds.
    let mut got_invalid = false;
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(15) {
        poller.poll(&src, 1);
        while let Some(ev) = poller.take_next_event() {
            if let ControlResponseEvent::Response(rr) = ev {
                if rr.correlation_id == 50 && rr.code == ControlResponseCode::Error {
                    assert_eq!(
                        rr.relevant_id, INVALID_EXTENSION,
                        "expected INVALID_EXTENSION(9), got code={} msg={:?}",
                        rr.relevant_id, rr.error_message
                    );
                    println!(
                        "extend(term mismatch) -> INVALID_EXTENSION ({:?})",
                        rr.error_message
                    );
                    got_invalid = true;
                }
            }
        }
        if got_invalid {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        got_invalid,
        "extend with mismatched term-length must yield INVALID_EXTENSION"
    );

    drop(ext_pub);
    drop(control_pub);
    drop(src);
    // (data_pub was already dropped before the extend.)
    drop(aeron);
    server.shutdown();
    let _ = std::fs::remove_dir_all(&aeron_dir);
    println!("error-code parity: UNKNOWN_REPLAY + EMPTY_RECORDING + INVALID_EXTENSION verified");
}
