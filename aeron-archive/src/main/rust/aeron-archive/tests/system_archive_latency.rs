//! End-to-end archive latency benchmark.
//!
//! Measures the time from when the client offers a payload on a
//! recorded publication to when the archive's `RecordingPosition`
//! catches up to that payload's position. This is the "ingest
//! latency" — how long it takes for an offered byte to be persisted
//! and queryable.
//!
//! What this is NOT: round-trip "publish then immediately replay
//! and consume" — that's a different number dominated by the replay
//! publication's setup cost. The number we care about for EEP is
//! "how fast does the archive see my data".
//!
//! Defaults are short so the test is feasible in CI. For a realistic
//! benchmark, override:
//!   `AERON_ARCHIVE_LATENCY_DURATION_SECS` (default 5)
//!   `AERON_ARCHIVE_LATENCY_MSG_SIZE`      (default 256 bytes)
//!   `AERON_ARCHIVE_LATENCY_RATE`          (target msg/s, default 50000)
//!
//! Reports p50 / p90 / p99 / p99.9 latency in microseconds.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_archive_latency -- --ignored --nocapture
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
        cmd.arg(format!("-Daeron.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.dir={}", archive_dir))
            .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.control.channel={}", control))
            .arg("-Daeron.archive.control.stream.id=10")
            .arg("-Daeron.archive.threading.mode=DEDICATED")
            // Aggressive idle to minimise scheduling jitter.
            .arg("-Daeron.archive.idle.strategy=org.agrona.concurrent.BusySpinIdleStrategy")
            .arg(
                "-Daeron.archive.recorder.idle.strategy=org.agrona.concurrent.BusySpinIdleStrategy",
            )
            .arg("-Daeron.archive.segment.file.length=67108864")
            .arg("-Daeron.archive.file.sync.level=0")
            .arg("-Daeron.archive.recording.events.enabled=false")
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
        std::thread::sleep(Duration::from_millis(1));
    }
    panic!("timed out for cor_id={}", cor_id);
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn percentile(samples: &mut [u64], p: f64) -> u64 {
    samples.sort_unstable();
    if samples.is_empty() {
        return 0;
    }
    let idx = ((samples.len() as f64 - 1.0) * p).round() as usize;
    samples[idx.min(samples.len() - 1)]
}

#[test]
#[ignore = "spawns archive-server + measures latency"]
fn archive_ingest_latency_percentiles() {
    let duration = Duration::from_secs(env_u64("AERON_ARCHIVE_LATENCY_DURATION_SECS", 5));
    let msg_size = env_u64("AERON_ARCHIVE_LATENCY_MSG_SIZE", 256) as usize;
    let target_rate = env_u64("AERON_ARCHIVE_LATENCY_RATE", 50_000);
    let inter_msg_ns = if target_rate > 0 {
        1_000_000_000 / target_rate
    } else {
        0
    };

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-lat-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-lat-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";

    let server = Server::launch(&aeron_dir, &archive_dir, control);
    server.await_mark();

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=lat-resp";
    let resp_stream = 99;
    let data_channel = "aeron:ipc?term-length=1m|alias=lat-data";
    let data_stream = 1900;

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
    let (code, _) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    let start = Instant::now();
    while !data_pub.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(data_pub.is_connected());

    // Warm up.
    let payload = vec![0xCDu8; msg_size];
    for _ in 0..1024 {
        let _ = data_pub.offer(
            &payload,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
    }
    // Drain warm-up into the archive.
    let warmup_pos = data_pub.position();
    let start = Instant::now();
    loop {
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
        if code == ControlResponseCode::Ok && pos >= warmup_pos {
            break;
        }
        if start.elapsed() > Duration::from_secs(5) {
            panic!("warmup catchup timeout");
        }
        std::thread::sleep(Duration::from_micros(100));
    }

    // Measurement loop. For each offer, record the send timestamp +
    // target_pos. Periodically poll RecordingPosition; when pos >=
    // target_pos[i], record latency = now - send_ts[i].
    let bench_start = Instant::now();
    let mut sample_ns: Vec<u64> = Vec::with_capacity(64 * 1024);
    let mut pending: Vec<(Instant, i64)> = Vec::with_capacity(1024);
    let mut next_offer = bench_start;
    let mut total_msgs = 0u64;

    while bench_start.elapsed() < duration {
        let now = Instant::now();
        // Offer if rate budget allows.
        if now >= next_offer {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                pending.push((now, r));
                total_msgs += 1;
                if inter_msg_ns > 0 {
                    next_offer = now + Duration::from_nanos(inter_msg_ns);
                } else {
                    next_offer = now;
                }
            }
        }
        // Poll RecordingPosition periodically to learn ingest progress.
        if pending.len() >= 64 || (now >= next_offer && !pending.is_empty()) {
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
            let (code, pos) = await_response(&mut poller, &fs, cid, Duration::from_millis(500));
            if code == ControlResponseCode::Ok {
                let now = Instant::now();
                pending.retain(|(ts, target_pos)| {
                    if pos >= *target_pos {
                        let lat = now.duration_since(*ts).as_nanos() as u64;
                        sample_ns.push(lat);
                        false
                    } else {
                        true
                    }
                });
            }
        }
    }

    // Drain remaining pending entries.
    let drain_start = Instant::now();
    while !pending.is_empty() && drain_start.elapsed() < Duration::from_secs(5) {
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
        let (code, pos) = await_response(&mut poller, &fs, cid, Duration::from_millis(500));
        if code == ControlResponseCode::Ok {
            let now = Instant::now();
            pending.retain(|(ts, target_pos)| {
                if pos >= *target_pos {
                    let lat = now.duration_since(*ts).as_nanos() as u64;
                    sample_ns.push(lat);
                    false
                } else {
                    true
                }
            });
        }
        std::thread::sleep(Duration::from_micros(100));
    }

    let p50 = percentile(&mut sample_ns.clone(), 0.50);
    let p90 = percentile(&mut sample_ns.clone(), 0.90);
    let p99 = percentile(&mut sample_ns.clone(), 0.99);
    let p999 = percentile(&mut sample_ns.clone(), 0.999);
    let max = *sample_ns.iter().max().unwrap_or(&0);

    println!();
    println!("=== archive_ingest_latency_percentiles ===");
    println!(" target rate (msg/s)  : {}", target_rate);
    println!(" msg size             : {} bytes", msg_size);
    println!(
        " measurement window   : {:.2} s",
        bench_start.elapsed().as_secs_f64()
    );
    println!(" messages offered     : {}", total_msgs);
    println!(" latency samples      : {}", sample_ns.len());
    println!(" CAVEAT: end-to-end latency is bounded below by the");
    println!("         RecordingPosition polling interval (we sample");
    println!("         the archive's position via the control channel).");
    println!("         Numbers below are catch-up latency, NOT the");
    println!("         raw publish→persist latency you would get with a");
    println!("         counter-attached observer. Useful as a relative");
    println!("         metric across configs; do NOT compare to Java");
    println!("         Archive in absolute terms without aligning the");
    println!("         observation method.");
    println!(" p50  : {} µs", p50 / 1_000);
    println!(" p90  : {} µs", p90 / 1_000);
    println!(" p99  : {} µs", p99 / 1_000);
    println!(" p99.9: {} µs", p999 / 1_000);
    println!(" max  : {} µs", max / 1_000);
    println!();

    assert!(!sample_ns.is_empty(), "no latency samples collected");

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    server.shutdown();
}
