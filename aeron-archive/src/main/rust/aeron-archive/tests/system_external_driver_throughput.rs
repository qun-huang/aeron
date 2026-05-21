//! Sustained-rate archiving benchmark with the archive attached to an
//! **externally-managed** media driver via
//! `aeron.archive.skip.embedded.driver=true`. This is the topology EEP
//! deploys (separate `aeronmd` process + archive process). To avoid
//! interleaving rusteron's in-process driver Drop with libtest's exit
//! sequencing, the driver is run in its own process via the
//! `aeron-md-runner` test helper.
//!
//! What this exercises end-to-end:
//! 1. `aeron-md-runner` is spawned as a subprocess running a
//!    `rusteron-media-driver` (= the C `aeronmd` library wrapped) under
//!    a temporary `aeron.dir`.
//! 2. `archive-server` is spawned as a separate subprocess with
//!    `-Daeron.archive.skip.embedded.driver=true` and `aeron.dir`
//!    pointing at that driver. It attaches; it does NOT launch its own.
//! 3. A client publishes payloads as fast as the driver will accept and
//!    polls `RecordingPosition` until the archive catches up.
//!
//! Tunables (env vars):
//!   `AERON_ARCHIVE_BENCH_DURATION_SECS` (default 5)
//!   `AERON_ARCHIVE_BENCH_MSG_SIZE`      (default 8192)
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_external_driver_throughput -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Command, Stdio};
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
#[ignore = "spawns external media driver + archive-server subprocess"]
fn sustained_throughput_with_external_media_driver() {
    let duration = Duration::from_secs(env_u64("AERON_ARCHIVE_BENCH_DURATION_SECS", 5));
    let msg_size = env_u64("AERON_ARCHIVE_BENCH_MSG_SIZE", 8192) as usize;

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-extbench-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-extbench-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";

    // 1. Launch the media driver in its own process via aeron-md-runner.
    let md_bin = env!("CARGO_BIN_EXE_aeron-md-runner");
    let mut driver_child = Command::new(md_bin)
        .arg(&aeron_dir)
        .arg((1024 * 1024).to_string())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("spawn aeron-md-runner");

    // Wait for CnC.
    let cnc = format!("{}/cnc.dat", aeron_dir);
    let start = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if start.elapsed() > Duration::from_secs(10) {
            let _ = driver_child.kill();
            panic!("media driver CnC not ready");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // 2. Launch archive-server in archive-only mode.
    let archive_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut archive_cmd = Command::new(archive_bin);
    archive_cmd
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.control.channel={}", control))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg("-Daeron.archive.skip.embedded.driver=true")
        .arg("-Daeron.archive.segment.file.length=67108864")
        .arg("-Daeron.archive.file.sync.level=0")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn");
    let mut archive_child = archive_cmd.spawn().expect("spawn archive-server");

    // Wait for archive's mark file (proves it attached to the external driver).
    let mark_path = format!("{}/archive-mark.dat", aeron_dir);
    let start = Instant::now();
    let mut attached = false;
    while start.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&mark_path) {
            if m.len() >= MARK_HEADER_LEN {
                attached = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    if !attached {
        let _ = archive_child.kill();
        let _ = driver_child.kill();
        panic!("archive-server did not attach to external driver");
    }

    // 3. Connect a client to the same driver.
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=extbench-resp";
    let resp_stream = 99;
    let data_channel = "aeron:ipc?term-length=1m|alias=extbench-data";
    let data_stream = 1800;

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
    let mut poller = ControlResponsePoller::new();
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    // StartRecording.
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

    // Wait for the archive subscription to be in place.
    let start = Instant::now();
    while !data_pub.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        data_pub.is_connected(),
        "data pub never connected to archive"
    );

    // Hot loop.
    let payload = vec![0xABu8; msg_size];
    let bench_start = Instant::now();
    let mut msgs_offered = 0u64;
    let mut bytes_offered = 0u64;
    let mut backpressure = 0u64;
    while bench_start.elapsed() < duration {
        let r = data_pub.offer(
            &payload,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        if r > 0 {
            msgs_offered += 1;
            bytes_offered += msg_size as u64;
        } else {
            backpressure += 1;
            std::hint::spin_loop();
        }
    }
    let publisher_position = data_pub.position();
    let publish_elapsed = bench_start.elapsed();

    // Wait for catch-up.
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
    println!("=== sustained_throughput_with_external_media_driver ===");
    println!(" topology            : external driver subprocess + archive-server subprocess");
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

    // Stop recording cleanly so the archive can flush.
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

    assert!(
        recorded_position >= publisher_position,
        "external-driver archive did not catch up: rec={} pub={}",
        recorded_position,
        publisher_position
    );

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);

    // Tear down: archive subprocess first (so its client unwinds before
    // the driver), then the driver.
    let _ = archive_child.kill();
    let _ = archive_child.wait();
    let _ = driver_child.kill();
    let _ = driver_child.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
}
