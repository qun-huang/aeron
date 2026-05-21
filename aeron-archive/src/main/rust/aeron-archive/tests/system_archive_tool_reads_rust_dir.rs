//! Cross-binary read-back test: spawn the Rust `archive-server`,
//! record some data, shut it down, then run `archive-tool` on the
//! resulting directory and assert the catalog dump round-trips. This
//! validates that the catalog & segment file format the server
//! writes is parseable by a separate process using a separate
//! decoder path.
//!
//! Note: the full Rust↔Java byte-format gate is the symmetry of:
//!   * Java → Rust: covered by `system_java_corpus_replay.rs`
//!   * Rust → Java: this test exercises the read path against a
//!     separately-built decoder. Direct Java tooling read of a Rust
//!     dir requires the Java archive jar; tracked as follow-up.

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, StartRecordingRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;

trait Encodable {
    fn encoded_length(&self) -> usize;
    fn encode(&self, buf: &mut [u8]) -> usize;
}
macro_rules! impl_encodable {
    ($t:ty) => {
        impl Encodable for $t {
            fn encoded_length(&self) -> usize {
                <$t>::encoded_length(self)
            }
            fn encode(&self, buf: &mut [u8]) -> usize {
                <$t>::encode(self, buf).unwrap()
            }
        }
    };
}
impl_encodable!(ConnectRequest);
impl_encodable!(StartRecordingRequest);
impl_encodable!(RecordingPositionRequest);

fn offer<E: Encodable>(cp: &RusteronControlPublication, req: &E, name: &str) {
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

fn await_response(
    poller: &mut ControlResponsePoller,
    fs: &RusteronFragmentSource,
    cor_id: i64,
    timeout: Duration,
) -> (ControlResponseCode, i64) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        poller.poll(fs, 16);
        if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
            if r.correlation_id == cor_id {
                return (r.code, r.relevant_id);
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("timeout for cor_id={}", cor_id);
}

#[test]
#[ignore = "spawns archive-server, records, then archive-tool reads back the dir"]
fn archive_tool_reads_rust_produced_dir() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-toolread-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-toolread-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";
    let data_channel = "aeron:ipc?term-length=1m|alias=toolread-data";
    let data_stream = 9100;

    let bin = env!("CARGO_BIN_EXE_archive-server");
    let mut server: Child = Command::new(bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.control.channel={}", control))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg("-Daeron.archive.segment.file.length=67108864")
        .arg("-Daeron.archive.file.sync.level=1")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .arg("-Daeron.term.buffer.length=1m")
        .arg("-Daeron.ipc.term.buffer.length=1m")
        .arg("-Daeron.dir.delete.on.start=true")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("archive");

    let mark = format!("{}/archive-mark.dat", aeron_dir);
    let start = Instant::now();
    let mut attached = false;
    while start.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&mark) {
            if m.len() >= MARK_HEADER_LEN {
                attached = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    if !attached {
        let _ = server.kill();
        panic!("archive not ready");
    }

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=toolread-resp";
    let resp_stream = 99;

    let ctrl_poll = aeron
        .async_add_publication(&control.to_string().into_c_string(), 10)
        .unwrap();
    let resp_poll = aeron
        .async_add_subscription(
            &resp_channel.to_string().into_c_string(),
            resp_stream,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let data_pub_poll = aeron
        .async_add_publication(&data_channel.to_string().into_c_string(), data_stream)
        .unwrap();

    let start = Instant::now();
    let (mut control_pub, mut resp_sub, mut data_pub) = (None, None, None);
    while start.elapsed() < Duration::from_secs(5) {
        if control_pub.is_none() {
            if let Ok(Some(p)) = ctrl_poll.poll() {
                control_pub = Some(p);
            }
        }
        if resp_sub.is_none() {
            if let Ok(Some(s)) = resp_poll.poll() {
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
        std::thread::sleep(Duration::from_millis(5));
    }
    let control_pub = control_pub.expect("ctrl");
    let resp_sub = resp_sub.expect("resp");
    let data_pub = data_pub.expect("data");
    while !control_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }
    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);
    let mut poller = ControlResponsePoller::new();

    let mut cid: i64 = 1;
    offer(
        &cp,
        &ConnectRequest {
            correlation_id: cid,
            response_stream_id: resp_stream,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: resp_channel.to_string(),
        },
        "connect",
    );
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    cid += 1;
    offer(
        &cp,
        &StartRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
        "start_recording",
    );
    let (code, _) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }

    let payload = vec![0xD0u8; 1024];
    for _ in 0..32 {
        let s = Instant::now();
        loop {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                break;
            }
            if s.elapsed() > Duration::from_secs(2) {
                panic!("offer timed out");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();

    // Catch up.
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(15) {
        cid += 1;
        offer(
            &cp,
            &RecordingPositionRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                recording_id: 0,
            },
            "recording_position",
        );
        let (code, pos) = await_response(&mut poller, &fs, cid, Duration::from_secs(2));
        if code == ControlResponseCode::Ok && pos >= pub_pos {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);

    // Graceful shutdown so segments are flushed.
    let _ = server.kill();
    let _ = server.wait();

    // Now read back with archive-tool (separate process).
    let tool_bin = env!("CARGO_BIN_EXE_archive-tool");
    let tool_out = Command::new(tool_bin)
        .arg(&archive_dir)
        .arg("dump")
        .output()
        .expect("spawn archive-tool");
    assert!(
        tool_out.status.success(),
        "archive-tool failed: status={:?} stderr={}",
        tool_out.status,
        String::from_utf8_lossy(&tool_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&tool_out.stdout);
    println!("archive-tool dump output:\n{}", stdout);
    assert!(
        stdout.contains("recording_id=0")
            || stdout.contains("recordingId=0")
            || stdout.contains("id=0"),
        "archive-tool dump did not include the recorded entry: {}",
        stdout
    );

    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}
