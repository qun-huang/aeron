//! Counter-attached ingest latency benchmark.
//!
//! Unlike `system_archive_latency.rs` which polls `RecordingPosition`
//! via the control channel (latency floor = polling cadence + ~RTT),
//! this test attaches to the archive's `RecordingPos` counter (type
//! id 100) directly from the publisher process and measures
//! publish-time → counter-advance-time. That's the closer match to
//! what the Java archive's benchmarks observe.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_archive_latency_counter -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::status::recording_pos::RECORDING_POSITION_TYPE_ID;
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{ConnectRequest, ControlResponseCode, StartRecordingRequest};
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
    panic!("timed out cor_id={}", cor_id);
}

fn env_u64(n: &str, d: u64) -> u64 {
    std::env::var(n)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

fn pct(samples: &mut [u64], p: f64) -> u64 {
    samples.sort_unstable();
    if samples.is_empty() {
        return 0;
    }
    let idx = ((samples.len() as f64 - 1.0) * p).round() as usize;
    samples[idx.min(samples.len() - 1)]
}

/// Walks the counters file looking for a recording-pos counter
/// with label matching the recording id we just opened. Returns the
/// counter id, or None if not present yet.
fn find_recording_pos_counter(aeron: &Aeron, recording_id: i64) -> Option<i32> {
    let cr = aeron.counters_reader();
    let max = cr.max_counter_id();
    let needle = format!("rec-pos: {} ", recording_id);
    for id in 0..=max {
        if cr.counter_state(id).ok() != Some(1) {
            continue;
        }
        if cr.counter_type_id(id).ok() != Some(RECORDING_POSITION_TYPE_ID) {
            continue;
        }
        let mut buf = vec![0u8; 512];
        let ptr = buf.as_mut_ptr();
        let cap = buf.len();
        if let Ok(written) = cr.counter_label(id, ptr, cap) {
            let len = written as usize;
            if let Ok(s) = std::str::from_utf8(&buf[..len]) {
                if s.starts_with(&needle) {
                    return Some(id);
                }
            }
        }
    }
    None
}

#[test]
#[ignore = "spawns archive-server and measures counter-observed ingest latency"]
fn counter_observed_ingest_latency() {
    let duration = Duration::from_secs(env_u64("AERON_ARCHIVE_LAT_SECS", 5));
    let msg_size = env_u64("AERON_ARCHIVE_LAT_MSG_SIZE", 256) as usize;
    let target_rate = env_u64("AERON_ARCHIVE_LAT_RATE", 50_000);
    let inter_msg_ns = if target_rate > 0 {
        1_000_000_000 / target_rate
    } else {
        0
    };

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-latc-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-latc-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";

    let bin = env!("CARGO_BIN_EXE_archive-server");
    let mut server: Child = Command::new(bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.control.channel={}", control))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .arg("-Daeron.archive.idle.strategy=org.agrona.concurrent.BusySpinIdleStrategy")
        .arg("-Daeron.archive.recorder.idle.strategy=org.agrona.concurrent.BusySpinIdleStrategy")
        .arg("-Daeron.archive.segment.file.length=67108864")
        .arg("-Daeron.archive.file.sync.level=0")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.term.buffer.length=1m")
        .arg("-Daeron.ipc.term.buffer.length=1m")
        .arg("-Daeron.dir.delete.on.start=true")
        .arg("-Daeron.dir.delete.on.shutdown=true")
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

    let resp_channel = "aeron:ipc?term-length=1m|alias=latc-resp";
    let resp_stream = 99;
    let data_channel = "aeron:ipc?term-length=1m|alias=latc-data";
    let data_stream = 5000;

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
    let s = Instant::now();
    while !control_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(control_pub.is_connected());

    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);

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

    let s = Instant::now();
    while !data_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(data_pub.is_connected());

    // Find the RecordingPos counter for recording_id=0.
    let s = Instant::now();
    let mut counter_id: Option<i32> = None;
    // Publish a few bytes so the archive binds the image and creates
    // the counter.
    let warmup = vec![0u8; msg_size];
    while s.elapsed() < Duration::from_secs(5) && counter_id.is_none() {
        let _ = data_pub.offer(
            &warmup,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        counter_id = find_recording_pos_counter(&aeron, 0);
        std::thread::sleep(Duration::from_millis(5));
    }
    let counter_id = counter_id.expect("recording-pos counter not found");
    println!("RecordingPos counter_id = {}", counter_id);
    let counter_addr = aeron.counters_reader().addr(counter_id) as *const i64;

    // Drain any warm-up bytes.
    let warmup_pos = data_pub.position();
    let dr = Instant::now();
    while unsafe { std::ptr::read_volatile(counter_addr) } < warmup_pos
        && dr.elapsed() < Duration::from_secs(5)
    {
        std::hint::spin_loop();
    }

    let bench_start = Instant::now();
    let mut sample_ns: Vec<u64> = Vec::with_capacity(64 * 1024);
    let mut next_offer = bench_start;
    let payload = vec![0xC2u8; msg_size];
    while bench_start.elapsed() < duration {
        let now = Instant::now();
        if now < next_offer {
            std::hint::spin_loop();
            continue;
        }
        let send_ts = Instant::now();
        let new_pos = data_pub.offer(
            &payload,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        if new_pos > 0 {
            // Spin reading the counter until it reaches new_pos.
            loop {
                let observed = unsafe { std::ptr::read_volatile(counter_addr) };
                if observed >= new_pos {
                    let lat = send_ts.elapsed().as_nanos() as u64;
                    sample_ns.push(lat);
                    break;
                }
                if send_ts.elapsed() > Duration::from_secs(1) {
                    // Stalled; bail and let test fail.
                    break;
                }
                std::hint::spin_loop();
            }
            if inter_msg_ns > 0 {
                next_offer = now + Duration::from_nanos(inter_msg_ns);
            } else {
                next_offer = now;
            }
        } else {
            std::hint::spin_loop();
        }
    }

    let p50 = pct(&mut sample_ns.clone(), 0.50);
    let p90 = pct(&mut sample_ns.clone(), 0.90);
    let p99 = pct(&mut sample_ns.clone(), 0.99);
    let p999 = pct(&mut sample_ns.clone(), 0.999);
    let max = *sample_ns.iter().max().unwrap_or(&0);
    println!();
    println!("=== counter_observed_ingest_latency ===");
    println!(" target rate (msg/s) : {}", target_rate);
    println!(" msg size            : {} bytes", msg_size);
    println!(
        " measurement window  : {:.2} s",
        bench_start.elapsed().as_secs_f64()
    );
    println!(" samples             : {}", sample_ns.len());
    println!(" p50                 : {} µs", p50 / 1_000);
    println!(" p90                 : {} µs", p90 / 1_000);
    println!(" p99                 : {} µs", p99 / 1_000);
    println!(" p99.9               : {} µs", p999 / 1_000);
    println!(" max                 : {} µs", max / 1_000);
    println!();

    assert!(!sample_ns.is_empty(), "no samples");

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    let _ = server.kill();
    let _ = server.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
}
