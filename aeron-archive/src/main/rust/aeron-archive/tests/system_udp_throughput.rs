//! Sustained throughput over a real UDP channel (not IPC). Closes the
//! gap on the previous benchmarks, which all used `aeron:ipc` — IPC
//! has zero packet loss and zero retransmit cost. UDP is what EEP
//! actually deploys. This test sets up:
//!
//! 1. `aeron-md-runner` subprocess (external media driver).
//! 2. `archive-server` subprocess attached via
//!    `aeron.archive.skip.embedded.driver=true`.
//! 3. A client publisher on a UDP unicast channel to localhost.
//! 4. The archive records that UDP stream and we measure throughput +
//!    confirm byte-for-byte catch-up.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_udp_throughput -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Command, Stdio};
use std::sync::atomic::AtomicU16;
use std::sync::atomic::Ordering;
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
// Bind to high ports out of the way of any other dev tooling. Sequenced
// so multiple test runs don't collide.
static NEXT_PORT: AtomicU16 = AtomicU16::new(30100);
fn pick_port() -> u16 {
    NEXT_PORT.fetch_add(2, Ordering::Relaxed)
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
    while start.elapsed() < Duration::from_secs(5) {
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
#[ignore = "spawns external driver + archive-server, uses UDP loopback"]
fn sustained_throughput_over_udp() {
    let duration = Duration::from_secs(env_u64("AERON_ARCHIVE_BENCH_DURATION_SECS", 5));
    let msg_size = env_u64("AERON_ARCHIVE_BENCH_MSG_SIZE", 4096) as usize;
    let control_port = pick_port();
    let data_port = pick_port();
    let resp_port = pick_port();

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-udpbench-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-udpbench-{}-arc", now);
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", control_port);
    let data_channel = format!("aeron:udp?endpoint=localhost:{}|term-length=1m", data_port);
    let resp_channel = format!("aeron:udp?endpoint=localhost:{}", resp_port);

    // 1. Spawn external media driver.
    let md_bin = env!("CARGO_BIN_EXE_aeron-md-runner");
    let mut driver_child = Command::new(md_bin)
        .arg(&aeron_dir)
        .arg((1024 * 1024).to_string())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("spawn driver");

    let cnc = format!("{}/cnc.dat", aeron_dir);
    let start = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if start.elapsed() > Duration::from_secs(10) {
            let _ = driver_child.kill();
            panic!("driver CnC not ready");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // 2. Spawn archive-server attached to that driver.
    let archive_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut archive_child = Command::new(archive_bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!(
            "-Daeron.archive.control.channel={}",
            control_channel
        ))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg("-Daeron.archive.skip.embedded.driver=true")
        .arg("-Daeron.archive.segment.file.length=67108864")
        .arg("-Daeron.archive.file.sync.level=0")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("spawn archive");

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
        panic!("archive did not attach to driver");
    }

    // 3. Client.
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let data_stream = 1801;
    let resp_stream = 99;

    let ctrl_poll = aeron
        .async_add_publication(&control_channel.clone().into_c_string(), 10)
        .unwrap();
    let resp_poll = aeron
        .async_add_subscription(
            &resp_channel.clone().into_c_string(),
            resp_stream,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let data_pub_poll = aeron
        .async_add_publication(&data_channel.clone().into_c_string(), data_stream)
        .unwrap();

    let start = Instant::now();
    let (mut control_pub, mut resp_sub, mut data_pub) = (None, None, None);
    while start.elapsed() < Duration::from_secs(10) {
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
    let control_pub = control_pub.expect("control pub");
    let resp_sub = resp_sub.expect("resp sub");
    let data_pub = data_pub.expect("data pub");
    let start = Instant::now();
    while !control_pub.is_connected() && start.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        control_pub.is_connected(),
        "control pub never connected to archive over UDP"
    );

    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);

    let mut cid: i64 = 1;
    offer(
        &cp,
        &ConnectRequest {
            correlation_id: cid,
            response_stream_id: resp_stream,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: resp_channel.clone(),
        },
        "connect",
    );
    let mut poller = ControlResponsePoller::new();
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    cid += 1;
    // REMOTE: the publication is on this test process; the archive
    // server is a separate process that subscribes via the same
    // external driver. We want the archive to receive frames via the
    // normal subscription path (network/IPC, not a publication-side
    // spy). Use REMOTE — the LOCAL path (spy on publication) is
    // exercised by `local_udp_records_via_spy`.
    offer(
        &cp,
        &StartRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            source_location: SourceLocation::Remote,
            channel: data_channel.clone(),
        },
        "start_recording",
    );
    let (code, sub_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    let start = Instant::now();
    while !data_pub.is_connected() && start.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(data_pub.is_connected(), "data pub never connected over UDP");

    // Hot loop.
    let payload = vec![0xC1u8; msg_size];
    let bench_start = Instant::now();
    let mut msgs = 0u64;
    let mut bytes = 0u64;
    while bench_start.elapsed() < duration {
        let r = data_pub.offer(
            &payload,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        if r > 0 {
            msgs += 1;
            bytes += msg_size as u64;
        } else {
            std::hint::spin_loop();
        }
    }
    let pub_position = data_pub.position();
    let pub_elapsed = bench_start.elapsed();

    // Wait for catch-up.
    let mut recorded_position: i64 = 0;
    let catchup_start = Instant::now();
    while catchup_start.elapsed() < Duration::from_secs(30) {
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
            if recorded_position >= pub_position {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let total_elapsed = bench_start.elapsed();
    let mb_per_s_pub = bytes as f64 / 1024.0 / 1024.0 / pub_elapsed.as_secs_f64();
    let mb_per_s_arc = recorded_position as f64 / 1024.0 / 1024.0 / total_elapsed.as_secs_f64();

    println!();
    println!("=== sustained_throughput_over_udp ===");
    println!(
        " transport           : UDP loopback (aeron:udp?endpoint=localhost:{})",
        data_port
    );
    println!(" msg size            : {} bytes", msg_size);
    println!(" publish elapsed     : {:.2} s", pub_elapsed.as_secs_f64());
    println!(
        " total elapsed       : {:.2} s",
        total_elapsed.as_secs_f64()
    );
    println!(" messages offered    : {}", msgs);
    println!(
        " bytes offered       : {} ({:.2} MB)",
        bytes,
        bytes as f64 / 1024.0 / 1024.0
    );
    println!(
        " publisher position  : {} ({:.2} MB)",
        pub_position,
        pub_position as f64 / 1024.0 / 1024.0
    );
    println!(
        " recorded position   : {} ({:.2} MB)",
        recorded_position,
        recorded_position as f64 / 1024.0 / 1024.0
    );
    println!(" publish throughput  : {:.2} MB/s", mb_per_s_pub);
    println!(" archive throughput  : {:.2} MB/s", mb_per_s_arc);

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
        recorded_position >= pub_position,
        "UDP archive did not catch up: rec={} pub={}",
        recorded_position,
        pub_position
    );

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    let _ = archive_child.kill();
    let _ = archive_child.wait();
    let _ = driver_child.kill();
    let _ = driver_child.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
}
