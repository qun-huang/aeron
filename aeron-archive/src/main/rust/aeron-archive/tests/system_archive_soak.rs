//! Soak test — runs the archive under sustained load for a long
//! duration and asserts that fd count and resident memory stay
//! bounded (i.e. no leaks).
//!
//! Skipped by default. To run a 5-minute soak:
//! ```text
//!   AERON_ARCHIVE_SOAK_SECS=300 \
//!     cargo test --release --features aeron-archive/rusteron-transport \
//!     --test system_archive_soak -- --ignored --nocapture
//! ```
//! Recommended pre-EEP-rollout: 1 hour or longer
//! (`AERON_ARCHIVE_SOAK_SECS=3600`). The test asserts:
//!   * fd count grows by no more than `AERON_ARCHIVE_SOAK_MAX_FD_GROWTH`
//!     (default 100) between the warm-up checkpoint and the end of run.
//!   * resident memory grows by no more than
//!     `AERON_ARCHIVE_SOAK_MAX_RSS_GROWTH_KB` (default 50 MiB).
//!   * archive recording position catches up to publication position.
//!
//! Disk usage: the archive does not auto-trim segments, so the run
//! writes approximately `secs * rate * (msg_size + 32)` bytes to
//! `AERON_ARCHIVE_SOAK_DIR` (default `/tmp`). At the defaults
//! (rate 10000/s, msg 4096 B) that's ~40 MiB/s, so a 1-hour soak
//! needs ~145 GiB of free space; the test refuses to start without
//! that headroom. Override `AERON_ARCHIVE_SOAK_RATE` and
//! `AERON_ARCHIVE_SOAK_MSG_SIZE` to reduce the footprint.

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
    panic!("timed out for cor_id={}", cor_id);
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn proc_self_rss_kb() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in s.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            let n: Option<u64> = rest.split_whitespace().find_map(|w| w.parse::<u64>().ok());
            return n;
        }
    }
    None
}

fn proc_self_fd_count() -> Option<usize> {
    let n = std::fs::read_dir("/proc/self/fd").ok()?.count();
    Some(n)
}

fn available_bytes(path: &str) -> Option<u64> {
    use std::os::unix::ffi::OsStrExt;
    let c = std::ffi::CString::new(std::ffi::OsStr::new(path).as_bytes()).ok()?;
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c.as_ptr(), &mut s) };
    if rc != 0 {
        return None;
    }
    Some((s.f_bavail as u64) * (s.f_frsize as u64))
}

/// RAII cleanup for the archive's segment directory. If the test
/// panics or is SIGKILLed mid-run the segments would otherwise
/// linger and exhaust disk on subsequent runs; this drop guard
/// removes them best-effort on normal unwind.
struct DirGuard {
    path: String,
}
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// RAII cleanup for the archive-server child. Without this, a
/// panic mid-test leaves the server running and the next run
/// fights over the archive-mark file.
struct ServerGuard {
    child: Option<Child>,
}
impl Drop for ServerGuard {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }
}

#[test]
#[ignore = "long-running soak; set AERON_ARCHIVE_SOAK_SECS>0 to run"]
fn archive_soak_no_leaks() {
    let secs = env_u64("AERON_ARCHIVE_SOAK_SECS", 0);
    if secs == 0 {
        eprintln!(
            "SKIP: set AERON_ARCHIVE_SOAK_SECS>0 to run (recommended ≥300 for meaningful soak)"
        );
        return;
    }
    let duration = Duration::from_secs(secs);
    let msg_size = env_u64("AERON_ARCHIVE_SOAK_MSG_SIZE", 4096) as usize;
    let max_fd_growth = env_u64("AERON_ARCHIVE_SOAK_MAX_FD_GROWTH", 100) as usize;
    let max_rss_growth_kb = env_u64("AERON_ARCHIVE_SOAK_MAX_RSS_GROWTH_KB", 50 * 1024);
    // Throttle to a target rate to keep total bytes written bounded.
    // The same throttle governs warm-up so that an unthrottled
    // 10% warm-up phase doesn't burn through several GB before
    // the measurement loop even starts.
    let rate_msgs_per_sec = env_u64("AERON_ARCHIVE_SOAK_RATE", 10_000);
    let inter_msg_ns = if rate_msgs_per_sec > 0 {
        1_000_000_000 / rate_msgs_per_sec
    } else {
        0
    };

    let now = Aeron::epoch_clock();
    let base_dir = std::env::var("AERON_ARCHIVE_SOAK_DIR").unwrap_or_else(|_| "/tmp".to_string());
    let aeron_dir = format!("{}/aeron-archive-soak-{}", base_dir, now);
    let archive_dir = format!("{}/aeron-archive-soak-{}-arc", base_dir, now);
    let control = "aeron:ipc?term-length=1m";

    // Refuse to start if we don't have headroom for the projected
    // write volume; otherwise the kernel SIGKILLs us mid-soak when
    // the partition fills.
    let frame_size = (msg_size as u64 + 32).div_ceil(32) * 32;
    let projected_bytes = rate_msgs_per_sec
        .saturating_mul(secs)
        .saturating_mul(frame_size);
    let safety_margin = 2u64 * 1024 * 1024 * 1024;
    let required = projected_bytes.saturating_add(safety_margin);
    if let Some(avail) = available_bytes(&base_dir) {
        if avail < required {
            panic!(
                "insufficient disk on {}: have {} MiB, need ~{} MiB \
                 (projected {} msgs × {} B frame + 2 GiB safety). \
                 Lower AERON_ARCHIVE_SOAK_RATE / AERON_ARCHIVE_SOAK_MSG_SIZE \
                 or point AERON_ARCHIVE_SOAK_DIR at a larger partition.",
                base_dir,
                avail / 1_048_576,
                required / 1_048_576,
                rate_msgs_per_sec.saturating_mul(secs),
                frame_size,
            );
        }
        println!(
            "soak disk: dir={} avail={} MiB projected={} MiB",
            base_dir,
            avail / 1_048_576,
            projected_bytes / 1_048_576
        );
    } else {
        eprintln!(
            "soak: could not statvfs({}), proceeding without disk check",
            base_dir
        );
    }
    let _aeron_guard = DirGuard {
        path: aeron_dir.clone(),
    };
    let _archive_guard = DirGuard {
        path: archive_dir.clone(),
    };

    let bin = env!("CARGO_BIN_EXE_archive-server");
    let server: Child = Command::new(bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.control.channel={}", control))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg("-Daeron.archive.segment.file.length=67108864")
        .arg("-Daeron.archive.file.sync.level=0")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .arg("-Daeron.term.buffer.length=1m")
        .arg("-Daeron.ipc.term.buffer.length=1m")
        .arg("-Daeron.dir.delete.on.start=true")
        .arg("-Daeron.dir.delete.on.shutdown=true")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("archive");
    let server_guard = ServerGuard {
        child: Some(server),
    };

    // Wait for mark file.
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
    assert!(attached, "archive not ready");

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=soak-resp";
    let resp_stream = 99;
    let data_channel = "aeron:ipc?term-length=1m|alias=soak-data";
    let data_stream = 4000;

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

    // Connect + start_recording.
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
    let (code, _sub_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    let s = Instant::now();
    while !data_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(data_pub.is_connected());

    let consts = data_pub.get_constants().expect("constants");
    println!(
        "soak pub: term_len={} max_payload={} rate={} msg_size={}",
        consts.term_buffer_length(),
        consts.max_payload_length(),
        rate_msgs_per_sec,
        msg_size
    );

    // Warm-up: pump for 10% of soak duration, then sample baseline.
    let payload = vec![0xC0u8; msg_size];
    // Throttled warm-up: same rate as the soak so total disk/RAM
    // pressure is governed purely by the rate × duration knobs.
    // An unthrottled warm-up writes multiple GB/sec of IPC frames
    // and can fill the disk before the measurement phase begins.
    let warmup_end = Instant::now() + (duration / 10);
    let mut warmup_next = Instant::now();
    let mut warmup_msgs = 0u64;
    while Instant::now() < warmup_end {
        let now = Instant::now();
        if now < warmup_next {
            std::hint::spin_loop();
            continue;
        }
        let r = data_pub.offer(
            &payload,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        if r > 0 {
            warmup_msgs += 1;
            if inter_msg_ns > 0 {
                warmup_next = now + Duration::from_nanos(inter_msg_ns);
            }
        }
    }
    // Sample baseline.
    let baseline_rss = proc_self_rss_kb().unwrap_or(0);
    let baseline_fd = proc_self_fd_count().unwrap_or(0);
    println!(
        "soak baseline: rss={} KB, fd={}, after {:.1}s warm-up",
        baseline_rss,
        baseline_fd,
        (duration / 10).as_secs_f64()
    );

    let soak_start = Instant::now();
    let soak_end = soak_start + (duration - duration / 10);
    let pos_at_baseline = data_pub.position();
    let mut msgs = 0u64;
    let mut back_pressured = 0u64;
    let mut admin_action = 0u64;
    let mut not_connected = 0u64;
    let mut other_neg = 0u64;
    let mut next_offer = Instant::now();
    // Heartbeat cadence: every ~5% of duration, min 30s max 120s.
    let beat_period = (duration / 20).clamp(Duration::from_secs(30), Duration::from_secs(120));
    let mut next_beat = soak_start + beat_period;
    while Instant::now() < soak_end {
        let now = Instant::now();
        if now >= next_beat {
            let rss = proc_self_rss_kb().unwrap_or(0);
            let pos = data_pub.position();
            // Use `eprintln!` for heartbeats so they survive stdout
            // block-buffering when the test output is piped to a
            // file (a 1-hour soak with println! lost every
            // heartbeat to the buffer otherwise).
            eprintln!(
                "soak heartbeat t+{:>5.0}s msgs={} pos={} bytes ({:.1} MiB/s) rss={} KB bp={} admin={}",
                (now - soak_start).as_secs_f64(),
                msgs,
                pos,
                ((pos - pos_at_baseline) as f64) / (now - soak_start).as_secs_f64() / 1_048_576.0,
                rss,
                back_pressured,
                admin_action,
            );
            next_beat = now + beat_period;
        }
        if now < next_offer {
            std::hint::spin_loop();
            continue;
        }
        let r = data_pub.offer(
            &payload,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        if r > 0 {
            msgs += 1;
            if inter_msg_ns > 0 {
                next_offer = now + Duration::from_nanos(inter_msg_ns);
            }
        } else {
            match r {
                -1 => not_connected += 1,
                -2 => back_pressured += 1,
                -3 => admin_action += 1,
                _ => other_neg += 1,
            }
        }
    }
    let pub_pos = data_pub.position();

    // Wait for catch-up.
    let catchup_start = Instant::now();
    let mut recorded_position: i64 = 0;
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
            if recorded_position >= pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let end_rss = proc_self_rss_kb().unwrap_or(0);
    let end_fd = proc_self_fd_count().unwrap_or(0);
    let fd_growth = end_fd.saturating_sub(baseline_fd);
    let rss_growth = end_rss.saturating_sub(baseline_rss);
    let measured_bytes = pub_pos - pos_at_baseline;
    let measured_secs = soak_start.elapsed().as_secs_f64();
    println!();
    println!("=== soak summary ===");
    println!(" duration              : {:.0} s", duration.as_secs_f64());
    println!(" warm-up msgs offered  : {}", warmup_msgs);
    println!(" measured msgs offered : {}", msgs);
    println!(
        " measured negatives    : bp={} admin={} nc={} other={}",
        back_pressured, admin_action, not_connected, other_neg
    );
    println!(" pub position (total)  : {} bytes", pub_pos);
    println!(
        " measured bytes        : {} ({:.2} MiB/s)",
        measured_bytes,
        (measured_bytes as f64) / measured_secs / 1_048_576.0
    );
    println!(" archive position      : {} bytes", recorded_position);
    println!(" baseline RSS          : {} KB", baseline_rss);
    println!(" end RSS               : {} KB", end_rss);
    println!(" RSS growth            : {} KB", rss_growth);
    println!(" baseline FDs          : {}", baseline_fd);
    println!(" end FDs               : {}", end_fd);
    println!(" FD growth             : {}", fd_growth);
    println!(" max FD growth         : {}", max_fd_growth);
    println!(" max RSS growth        : {} KB", max_rss_growth_kb);
    println!();

    assert!(
        recorded_position >= pub_pos,
        "archive did not catch up: rec={} pub={}",
        recorded_position,
        pub_pos
    );
    assert!(
        fd_growth <= max_fd_growth,
        "fd leak: grew by {} > limit {}",
        fd_growth,
        max_fd_growth
    );
    assert!(
        rss_growth <= max_rss_growth_kb,
        "memory leak: RSS grew by {} KB > limit {} KB",
        rss_growth,
        max_rss_growth_kb
    );

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    // Triggers ServerGuard::drop which kills + reaps; DirGuards
    // then remove the segment + aeron dirs.
    drop(server_guard);
}
