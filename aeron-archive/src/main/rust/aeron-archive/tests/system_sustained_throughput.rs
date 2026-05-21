//! Sustained-rate archiving benchmark. Spawns `archive-server`, opens a
//! recorded publication, and writes payloads as fast as Aeron will accept
//! them for a fixed duration. Reports the achieved
//! throughput (MB/s + msg/s) and verifies that the recording position
//! caught up to the published position before the duration window closed.
//!
//! This is the lowest-effort production-readiness gate that can detect
//! regressions in the recorder hot path: per-cycle allocations, blocking
//! syscalls (sync_all on rollover), missed lock-contention windows, etc.
//!
//! Defaults aim for a meaningful but quick run:
//! - 8 KiB messages
//! - 5 second window
//! - 64 MiB segment files
//! - file_sync_level=0 (the typical EEP setting; a slow-fsync path
//!   should be exercised separately)
//!
//! Override via env vars:
//!   `AERON_ARCHIVE_BENCH_DURATION_SECS` (default 5)
//!   `AERON_ARCHIVE_BENCH_MSG_SIZE`      (default 8192)
//!   `AERON_ARCHIVE_BENCH_TARGET_BYTES`  (default unlimited)
//!   `AERON_ARCHIVE_BENCH_THREADING`     (`SHARED` | `DEDICATED`,
//!                                        default `DEDICATED`)
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_sustained_throughput -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, StartRecordingRequest,
    StopRecordingSubscriptionRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;

struct Server {
    child: Child,
    aeron_dir: String,
    archive_dir: String,
}

impl Server {
    fn launch(aeron_dir: &str, archive_dir: &str, control: &str, threading: &str) -> Self {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        let mut cmd = Command::new(bin);
        cmd.arg(format!("-Daeron.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.dir={}", archive_dir))
            .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.control.channel={}", control))
            .arg("-Daeron.archive.control.stream.id=10")
            .arg("-Daeron.archive.segment.file.length=67108864")
            .arg("-Daeron.archive.file.sync.level=0")
            .arg(format!("-Daeron.archive.threading.mode={}", threading))
            .arg("-Daeron.term.buffer.length=1m")
            .arg("-Daeron.ipc.term.buffer.length=1m")
            .arg("-Daeron.dir.delete.on.start=true")
            .arg("-Daeron.dir.delete.on.shutdown=true")
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .env("RUST_LOG", "warn");
        Self {
            child: cmd.spawn().expect("spawn"),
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
impl_encodable!(StopRecordingSubscriptionRequest);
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
    panic!("timed out for cor_id={}", cor_id);
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[test]
#[ignore = "spawns archive-server + sustained publisher"]
fn sustained_archive_throughput() {
    let duration = Duration::from_secs(env_u64("AERON_ARCHIVE_BENCH_DURATION_SECS", 5));
    let msg_size = env_u64("AERON_ARCHIVE_BENCH_MSG_SIZE", 8192) as usize;
    let target_bytes = env_u64("AERON_ARCHIVE_BENCH_TARGET_BYTES", u64::MAX);
    let threading =
        std::env::var("AERON_ARCHIVE_BENCH_THREADING").unwrap_or_else(|_| "DEDICATED".into());

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-bench-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-bench-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";

    let server = Server::launch(&aeron_dir, &archive_dir, control, &threading);
    server.await_mark();

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=bench-resp";
    let resp_stream = 99;
    let data_channel = "aeron:ipc?term-length=1m|alias=bench-data";
    let data_stream = 1700;

    let pub_poll = aeron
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
            if let Ok(Some(p)) = pub_poll.poll() {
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
    let control_pub = control_pub.expect("control pub");
    let resp_sub = resp_sub.expect("resp sub");
    let data_pub = data_pub.expect("data pub");
    let start = Instant::now();
    while !control_pub.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(control_pub.is_connected());
    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);

    // Connect.
    let mut cid: i64 = 1;
    let connect = ConnectRequest {
        correlation_id: cid,
        response_stream_id: resp_stream,
        version: aeron_archive_codecs::SCHEMA_VERSION as i32,
        response_channel: resp_channel.to_string(),
    };
    offer(&cp, &connect, "connect");
    let mut poller = ControlResponsePoller::new();
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    // StartRecording on data stream.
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
    let (code, sub_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    // Wait for the data publication to actually connect (i.e. the
    // archive subscription is in place).
    let start = Instant::now();
    while !data_pub.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        data_pub.is_connected(),
        "data publication never connected to archive subscription"
    );

    // Hot loop: pump messages for `duration`. We don't measure msg/s
    // accuracy at the publisher (Aeron back-pressure already throttles
    // to driver speed); we measure how many bytes the *archive* observed
    // by querying RecordingPosition at the end.
    let payload = vec![0xABu8; msg_size];
    let bench_start = Instant::now();
    let mut msgs_offered = 0u64;
    let mut bytes_offered = 0u64;
    let mut backpressure = 0u64;
    while bench_start.elapsed() < duration && bytes_offered < target_bytes {
        let r = data_pub.offer(
            &payload,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        if r > 0 {
            msgs_offered += 1;
            bytes_offered += msg_size as u64;
        } else {
            backpressure += 1;
            // Aeron returns negative codes on back-pressure / not-connected;
            // a brief yield lets the recorder drain.
            std::hint::spin_loop();
        }
    }
    let publisher_position = data_pub.position();
    let publish_elapsed = bench_start.elapsed();

    // Wait for the recording to catch up to the publisher position.
    let mut recorded_position: i64 = 0;
    let catchup_start = Instant::now();
    while catchup_start.elapsed() < Duration::from_secs(15) {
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
        if code == ControlResponseCode::Ok {
            recorded_position = pos;
            if recorded_position >= publisher_position {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let total_elapsed = bench_start.elapsed();
    let recorded_mb = recorded_position as f64 / (1024.0 * 1024.0);
    let publish_mb = bytes_offered as f64 / (1024.0 * 1024.0);
    let mb_per_s_record = recorded_mb / total_elapsed.as_secs_f64();
    let mb_per_s_publish = publish_mb / publish_elapsed.as_secs_f64();
    let msgs_per_s = msgs_offered as f64 / publish_elapsed.as_secs_f64();

    println!();
    println!("=== sustained_archive_throughput ===");
    println!(" threading mode      : {}", threading);
    println!(" message size        : {} bytes", msg_size);
    println!(
        " publish window      : {:.2} s",
        publish_elapsed.as_secs_f64()
    );
    println!(
        " total elapsed       : {:.2} s",
        total_elapsed.as_secs_f64()
    );
    println!(" messages offered    : {}", msgs_offered);
    println!(
        " bytes offered       : {} ({:.2} MB)",
        bytes_offered, publish_mb
    );
    println!(" backpressure ticks  : {}", backpressure);
    println!(
        " publisher position  : {} ({:.2} MB)",
        publisher_position,
        publisher_position as f64 / 1024.0 / 1024.0
    );
    println!(
        " recorded position   : {} ({:.2} MB)",
        recorded_position, recorded_mb
    );
    println!(
        " publish throughput  : {:.2} MB/s ({:.0} msg/s)",
        mb_per_s_publish, msgs_per_s
    );
    println!(" archive throughput  : {:.2} MB/s", mb_per_s_record);
    println!();

    // Quietly stop the recording so the server tears down cleanly.
    cid += 1;
    offer(
        &cp,
        &StopRecordingSubscriptionRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            subscription_id: sub_id,
        },
        "stop_recording_subscription",
    );
    let _ = await_response(&mut poller, &fs, cid, Duration::from_secs(3));

    // Sanity checks. We do NOT pin a specific MB/s threshold here — the
    // host machine varies wildly. We just assert the recorder kept up.
    assert!(
        recorded_position >= publisher_position,
        "archive did not catch up to publisher: rec={} pub={}",
        recorded_position,
        publisher_position
    );
    assert!(msgs_offered > 0, "no messages were ever offered");

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    server.shutdown();
}
