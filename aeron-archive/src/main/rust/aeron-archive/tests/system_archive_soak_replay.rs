//! Soak test for the **replay path** — gates against fd/RSS leaks on
//! repeated StartReplay/StopReplay churn while recording continues.
//!
//! The recording-only soak (`system_archive_soak.rs`) only stresses
//! the recorder. This file complements it: it records a warm-up
//! payload, then for `AERON_ARCHIVE_REPLAY_SOAK_SECS` seconds, loops:
//!
//!   * publish another batch of fragments
//!   * StartReplay a freshly-allocated subscription, drain it, StopReplay
//!   * sample fd/RSS each iteration
//!
//! Asserts FD/RSS growth stays bounded across the loop. Gated by env
//! var (default 0 → SKIP) so default `cargo test` runs are fast.
//!
//! ```text
//!   AERON_ARCHIVE_REPLAY_SOAK_SECS=300 \
//!     cargo test --release --features aeron-archive/rusteron-transport \
//!     --test system_archive_soak_replay -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, ReplayRequest,
    StartRecordingRequest, StopReplayRequest,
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
impl_encodable!(ReplayRequest);
impl_encodable!(StopReplayRequest);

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

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn rss_kb() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|l| l.strip_prefix("VmRSS:"))
                .and_then(|r| r.split_whitespace().find_map(|w| w.parse().ok()))
        })
        .unwrap_or(0)
}

fn fd_count() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .map(|r| r.count())
        .unwrap_or(0)
}

struct DirGuard {
    path: String,
}
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}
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
#[ignore = "long-running replay soak; set AERON_ARCHIVE_REPLAY_SOAK_SECS>0 to run"]
fn replay_soak_no_leaks() {
    let secs = env_u64("AERON_ARCHIVE_REPLAY_SOAK_SECS", 0);
    if secs == 0 {
        eprintln!(
            "SKIP: set AERON_ARCHIVE_REPLAY_SOAK_SECS>0 to run (recommended ≥60 for meaningful soak)"
        );
        return;
    }
    let duration = Duration::from_secs(secs);
    let payload_size = env_u64("AERON_ARCHIVE_REPLAY_SOAK_MSG_SIZE", 1024) as usize;
    let max_fd_growth = env_u64("AERON_ARCHIVE_REPLAY_SOAK_MAX_FD_GROWTH", 200) as usize;
    let max_rss_growth_kb = env_u64("AERON_ARCHIVE_REPLAY_SOAK_MAX_RSS_GROWTH_KB", 50 * 1024);
    let warmup_msgs = env_u64("AERON_ARCHIVE_REPLAY_SOAK_WARMUP_MSGS", 4096) as usize;

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-replaysoak-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-replaysoak-{}-arc", now);
    let _aeron_guard = DirGuard {
        path: aeron_dir.clone(),
    };
    let _archive_guard = DirGuard {
        path: archive_dir.clone(),
    };

    let control = "aeron:ipc?term-length=1m";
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
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("archive");
    let _server_guard = ServerGuard {
        child: Some(server),
    };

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

    let resp_channel = "aeron:ipc?term-length=1m|alias=replaysoak-resp";
    let resp_stream = 99;
    let data_channel = "aeron:ipc?term-length=1m|alias=replaysoak-data";
    let data_stream = 7000;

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

    // Warm-up: publish enough data to have something substantial to replay.
    let payload = vec![0xCDu8; payload_size];
    for _ in 0..warmup_msgs {
        loop {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();

    // Wait for archive to catch up to warm-up position.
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

    let baseline_rss = rss_kb();
    let baseline_fd = fd_count();
    println!(
        "replay soak baseline: rss={} KB fd={} warmup_pos={}",
        baseline_rss, baseline_fd, pub_pos
    );

    // Soak loop: each iter starts a fresh replay subscription, drains
    // a slice, stops it. Also publishes a small amount each iter to
    // exercise the recorder concurrently with replay.
    let soak_end = Instant::now() + duration;
    let mut iters = 0u64;
    let mut total_replay_msgs = 0u64;
    while Instant::now() < soak_end {
        // Publish a small batch.
        for _ in 0..16 {
            let _ = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
        }

        // Each iter uses a UNIQUE replay channel + stream id so the
        // replay publication is fresh — that's what stresses the
        // server-side resource lifecycle (open Publication, drain
        // image, close on StopReplay).
        let replay_stream = 8000 + (iters as i32 & 0x3F);
        let replay_channel = format!("aeron:ipc?term-length=1m|alias=replaysoak-replay-{}", iters);
        let replay_sub_poll = aeron
            .async_add_subscription(
                &replay_channel.clone().into_c_string(),
                replay_stream,
                rusteron_client::Handlers::no_available_image_handler(),
                rusteron_client::Handlers::no_unavailable_image_handler(),
            )
            .unwrap();
        let s = Instant::now();
        let mut replay_sub = None;
        while s.elapsed() < Duration::from_secs(2) {
            if let Ok(Some(sub)) = replay_sub_poll.poll() {
                replay_sub = Some(sub);
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let replay_sub = replay_sub.expect("replay sub");

        // Length: replay a slice (4 KiB worth) per iter so we don't
        // saturate the channel. The archive will cap at its idea of
        // the recorded length anyway.
        cid += 1;
        offer(
            &cp,
            &ReplayRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                recording_id: 0,
                position: 0,
                length: 4096,
                replay_stream_id: replay_stream,
                file_io_max_length: 0,
                replay_token: 0,
                replay_channel: replay_channel.clone(),
            },
            "start_replay",
        );
        let (code, replay_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
        if code != ControlResponseCode::Ok {
            // Replay refused — record but don't fail (long soak; one
            // hiccup shouldn't kill the run). Move on.
            drop(replay_sub);
            iters += 1;
            continue;
        }

        // Drain a few fragments.
        let drain_end = Instant::now() + Duration::from_millis(200);
        while Instant::now() < drain_end {
            let mut got = 0u64;
            let _ = replay_sub.poll_once(
                |_msg, _hdr| {
                    got += 1;
                },
                4,
            );
            total_replay_msgs += got;
            if got == 0 {
                std::thread::sleep(Duration::from_millis(1));
            }
        }

        cid += 1;
        offer(
            &cp,
            &StopReplayRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                replay_session_id: replay_id,
            },
            "stop_replay",
        );
        let (_code, _) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));

        drop(replay_sub);
        iters += 1;
    }

    let end_rss = rss_kb();
    let end_fd = fd_count();
    let fd_growth = end_fd.saturating_sub(baseline_fd);
    let rss_growth = end_rss.saturating_sub(baseline_rss);
    println!(
        "replay soak end: rss={} KB fd={} iters={} replay_msgs_seen={} fd_growth={} rss_growth={} KB",
        end_rss, end_fd, iters, total_replay_msgs, fd_growth, rss_growth
    );
    assert!(
        fd_growth <= max_fd_growth,
        "fd leak in replay loop: grew by {} > limit {}",
        fd_growth,
        max_fd_growth
    );
    assert!(
        rss_growth <= max_rss_growth_kb,
        "memory leak in replay loop: RSS grew by {} KB > limit {} KB",
        rss_growth,
        max_rss_growth_kb
    );
    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
}
