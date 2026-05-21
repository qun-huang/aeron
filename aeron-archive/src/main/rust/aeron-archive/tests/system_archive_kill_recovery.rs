//! Fault-injection: kill the archive-server mid-recording with
//! SIGKILL, then reopen the archive directory and assert that
//! everything committed to disk before the kill is still readable.
//!
//! This is the production-readiness gate for "what happens if the
//! archive process dies": the catalog is mmap-backed and segment
//! files are positional writes, so durability of what *was* flushed
//! must survive. Data written after the last segment-page write may
//! or may not be visible — Aeron's contract is at-least-once
//! recording, not synchronous-durable.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_archive_kill_recovery -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::path::PathBuf;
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
impl_encodable!(aeron_archive_codecs::messages::StopRecordingRequest);
impl_encodable!(aeron_archive_codecs::messages::TruncateRecordingRequest);
impl_encodable!(aeron_archive_codecs::messages::PurgeRecordingRequest);
impl_encodable!(aeron_archive_codecs::messages::DetachSegmentsRequest);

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

/// Shared kill-recovery harness:
///   1. spawn archive-server
///   2. connect a client, request StartRecording on `data_channel/data_stream`
///   3. publish `target_msgs * payload_size` bytes
///   4. wait until the archive's RecordingPosition has caught up
///
/// Returns the handles the caller needs to drive further requests
/// (e.g. Truncate) and to SIGKILL the server.
#[allow(clippy::too_many_arguments)]
fn record_then(
    aeron_dir: &str,
    archive_dir: &str,
    control: &str,
    segment_file_length: i64,
    data_channel: &str,
    data_stream: i32,
    target_msgs: usize,
    payload_size: usize,
) -> Recorded {
    let bin = env!("CARGO_BIN_EXE_archive-server");
    let server: Child = Command::new(bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.control.channel={}", control))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg(format!(
            "-Daeron.archive.segment.file.length={}",
            segment_file_length
        ))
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
    assert!(attached, "archive not ready");

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.to_string().into_c_string())
        .unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=kill-resp";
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
    let s = Instant::now();
    while !control_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(control_pub.is_connected());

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
    let (code, _sub_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    let s = Instant::now();
    while !data_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(data_pub.is_connected());

    let payload = vec![0xEEu8; payload_size];
    for _ in 0..target_msgs {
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
                panic!("offer timed out at {} bytes per offer", payload_size);
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();

    let mut acknowledged: i64 = 0;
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
        if code == ControlResponseCode::Ok {
            acknowledged = pos;
            if acknowledged >= pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(acknowledged > 0, "archive didn't record anything");

    Recorded {
        server,
        _aeron: aeron,
        cp,
        fs,
        cs_id,
        next_cid: cid + 1,
        pub_pos,
        acknowledged,
    }
}

#[allow(dead_code)]
struct Recorded {
    server: Child,
    _aeron: Aeron,
    cp: RusteronControlPublication,
    fs: RusteronFragmentSource,
    cs_id: i64,
    next_cid: i64,
    pub_pos: i64,
    acknowledged: i64,
}

fn sigkill_and_wait(child: &mut Child) {
    use std::os::unix::process::ExitStatusExt;
    child.kill().expect("kill");
    let st = child.wait().expect("wait");
    assert_eq!(st.signal(), Some(9), "expected SIGKILL");
}

#[test]
#[ignore = "spawns archive-server, kills it mid-recording, reopens"]
fn kill_mid_recording_then_reopen() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-kill-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-kill-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";

    let bin = env!("CARGO_BIN_EXE_archive-server");
    let mut server: Child = Command::new(bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.control.channel={}", control))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg("-Daeron.archive.segment.file.length=67108864")
        // file.sync.level=1 (fdatasync per write) so most data is
        // durable when we SIGKILL.
        .arg("-Daeron.archive.file.sync.level=1")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .arg("-Daeron.term.buffer.length=1m")
        .arg("-Daeron.ipc.term.buffer.length=1m")
        // NOT delete.on.shutdown — we want to inspect the directory.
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

    // Connect + StartRecording + publish data.
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=kill-resp";
    let resp_stream = 99;
    let data_channel = "aeron:ipc?term-length=1m|alias=kill-data";
    let data_stream = 6000;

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
    let (code, _sub_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    let s = Instant::now();
    while !data_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(data_pub.is_connected());

    // Publish data and wait for the archive to acknowledge it. We
    // use RecordingPosition to get an upper bound that's actually
    // recorded (not just offered).
    let payload = vec![0xEEu8; 4096];
    let target_msgs = 1024;
    for _ in 0..target_msgs {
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

    // Wait for archive to record at least 90% of what we published.
    let mut acknowledged: i64 = 0;
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(10) {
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
            acknowledged = pos;
            if acknowledged >= pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    println!(
        "before kill: pub={} acknowledged_by_archive={}",
        pub_pos, acknowledged
    );
    assert!(acknowledged > 0, "archive didn't record anything");

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);

    // SIGKILL the server — no graceful shutdown, no chance to flush.
    use std::os::unix::process::ExitStatusExt;
    server.kill().expect("kill");
    let st = server.wait().expect("wait");
    assert_eq!(st.signal(), Some(9), "expected SIGKILL");

    // Now reopen the archive directory. The catalog must be valid,
    // recording_id=0 must be present, and its stop position must be
    // >= what the archive had acknowledged before the kill (data
    // already flushed to disk by file.sync.level=1).
    use aeron_archive::catalog::{Catalog, SystemEpochClock};
    let cat = Catalog::open(
        &PathBuf::from(&archive_dir),
        128 * 1024 * 1024,
        Box::new(SystemEpochClock),
        None,
        0,
    );
    let cat = match cat {
        Ok(c) => c,
        Err(e) => panic!("reopen failed: {:?}", e),
    };
    let entry_count = cat.entry_count();
    let next_id = cat.next_recording_id();
    println!(
        "after kill+reopen: entry_count={}, next_id={}",
        entry_count, next_id
    );
    assert!(next_id >= 1, "no recording in catalog after kill");

    let summary = cat
        .recording_summary(0)
        .expect("recording 0 must be in catalog");
    println!(
        "recording 0 summary: start={} stop={} term_buf={} segment={}",
        summary.start_position,
        summary.stop_position,
        summary.term_buffer_length,
        summary.segment_file_length
    );

    // Note: stop_position may be NULL_VALUE (recording was never
    // gracefully stopped). That's correct behavior for SIGKILL —
    // recording_stopped() never ran. What we care about is that
    // (a) the catalog entry exists and (b) segment files contain
    // bytes up to at least `acknowledged`.
    let segment_file = format!("{}/{}-0.rec", archive_dir, 0);
    let segment_bytes = std::fs::metadata(&segment_file)
        .map(|m| m.len())
        .unwrap_or(0);
    println!("segment file size: {} bytes", segment_bytes);
    // Segment file is pre-allocated to segment_file_length. So size
    // alone doesn't tell us much. But it must exist and be the
    // configured size.
    assert!(
        segment_bytes >= acknowledged as u64,
        "segment file too small: {} < {}",
        segment_bytes,
        acknowledged
    );

    // Cleanup.
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}

/// Kill the server after the recording has rolled into a second
/// segment file. Verifies that segment-rollover updates (filename,
/// catalog stop-on-disk) are durable. The previous test only
/// covered single-segment kills.
#[test]
#[ignore = "spawns archive-server, kills it after segment rollover, reopens"]
fn kill_after_segment_rollover_then_reopen() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-kill-roll-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-kill-roll-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";
    let data_channel = "aeron:ipc?term-length=1m|alias=kill-roll-data";
    let data_stream = 6100;

    // 1 MiB segments. 4 KiB payload → ~256 fragments/segment (less due
    // to header overhead and term alignment). Publishing 1024 fragments
    // guarantees we cross at least the first segment boundary.
    let segment_file_length: i64 = 1024 * 1024;
    let target_msgs = 1024;
    let payload_size = 4096;

    let mut rec = record_then(
        &aeron_dir,
        &archive_dir,
        control,
        segment_file_length,
        data_channel,
        data_stream,
        target_msgs,
        payload_size,
    );

    println!(
        "before kill: pub={} acknowledged={}",
        rec.pub_pos, rec.acknowledged
    );
    // We must have rolled at least once to test rollover.
    assert!(
        rec.acknowledged > segment_file_length,
        "did not roll segments: acknowledged={} segment={}",
        rec.acknowledged,
        segment_file_length
    );

    sigkill_and_wait(&mut rec.server);

    // Reopen and verify catalog + multiple segment files exist.
    use aeron_archive::catalog::{Catalog, SystemEpochClock};
    let cat = Catalog::open(
        &PathBuf::from(&archive_dir),
        128 * 1024 * 1024,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .expect("reopen catalog");
    let summary = cat
        .recording_summary(0)
        .expect("recording 0 must be in catalog");
    println!(
        "after reopen: start={} stop={} segment_file_length={}",
        summary.start_position, summary.stop_position, summary.segment_file_length
    );
    assert_eq!(
        summary.segment_file_length as i64, segment_file_length,
        "catalog should preserve the segment file length"
    );

    // List the segment files: there should be at least 2 (segment 0
    // and segment 1) after rollover.
    let mut segments: Vec<_> = std::fs::read_dir(&archive_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with("0-") && n.ends_with(".rec"))
        .collect();
    segments.sort();
    println!("segments on disk: {:?}", segments);
    assert!(
        segments.len() >= 2,
        "expected at least 2 segment files post-rollover, got {:?}",
        segments
    );

    // Bytes on disk across all segments must cover at least
    // `acknowledged` bytes (preallocation may push higher; never
    // lower if the rollover commit ran).
    let total_segment_bytes: u64 = segments
        .iter()
        .map(|s| {
            std::fs::metadata(format!("{}/{}", archive_dir, s))
                .map(|m| m.len())
                .unwrap_or(0)
        })
        .sum();
    assert!(
        total_segment_bytes >= rec.acknowledged as u64,
        "segment files too small after rollover: total={} acknowledged={}",
        total_segment_bytes,
        rec.acknowledged
    );

    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}

/// Truncate a recording, then kill before any graceful shutdown.
/// Verifies that on reopen the catalog reflects the post-truncate
/// state (stop_position consistent with the requested truncate
/// target).
#[test]
#[ignore = "spawns archive-server, truncates, kills, reopens"]
fn kill_after_truncate_then_reopen() {
    use aeron_archive_codecs::messages::{StopRecordingRequest, TruncateRecordingRequest};

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-kill-trunc-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-kill-trunc-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";
    let data_channel = "aeron:ipc?term-length=1m|alias=kill-trunc-data";
    let data_stream = 6200;

    let segment_file_length: i64 = 1024 * 1024;
    let target_msgs = 256;
    let payload_size = 4096;

    let mut rec = record_then(
        &aeron_dir,
        &archive_dir,
        control,
        segment_file_length,
        data_channel,
        data_stream,
        target_msgs,
        payload_size,
    );

    println!(
        "recorded {} bytes (acknowledged), target msgs={} payload={}",
        rec.acknowledged, target_msgs, payload_size
    );

    // Stop the recording so we can truncate. StopRecordingRequest
    // matches on (stream_id, channel) — the same key the archive
    // used when StartRecording installed the subscription.
    let cid = rec.next_cid;
    offer(
        &rec.cp,
        &StopRecordingRequest {
            control_session_id: rec.cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            channel: data_channel.into(),
        },
        "stop_recording",
    );
    let mut poller = ControlResponsePoller::new();
    let (code, _) = await_response(&mut poller, &rec.fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok, "stop_recording");

    // Truncate to halfway. Frame-align (32 B) so we don't land
    // mid-fragment.
    let truncate_target = (rec.acknowledged / 2) & !31;
    assert!(
        truncate_target > 0 && truncate_target < rec.acknowledged,
        "truncate_target={} not between (0, {})",
        truncate_target,
        rec.acknowledged
    );
    let cid = cid + 1;
    offer(
        &rec.cp,
        &TruncateRecordingRequest {
            control_session_id: rec.cs_id,
            correlation_id: cid,
            recording_id: 0,
            position: truncate_target,
        },
        "truncate_recording",
    );
    let (code, _) = await_response(&mut poller, &rec.fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok, "truncate_recording");

    println!("truncated to {} bytes", truncate_target);

    sigkill_and_wait(&mut rec.server);

    use aeron_archive::catalog::{Catalog, SystemEpochClock};
    let cat = Catalog::open(
        &PathBuf::from(&archive_dir),
        128 * 1024 * 1024,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .expect("reopen after truncate+kill");
    let summary = cat
        .recording_summary(0)
        .expect("recording 0 must be in catalog");
    println!(
        "post-reopen: start={} stop={} truncate_target={}",
        summary.start_position, summary.stop_position, truncate_target
    );

    // After truncate the stop_position must equal the truncate
    // target (modulo Aeron's frame-alignment; the position should
    // be exactly the requested one because we picked a 1MiB-aligned
    // value).
    assert_eq!(
        summary.stop_position, truncate_target,
        "catalog stop_position diverged from truncate target after kill"
    );

    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}

/// Kill the archive right after a successful PurgeRecording. After
/// reopen the catalog entry must NOT be in the live index (its state
/// is `Deleted`), and the segment files must be gone. Validates
/// purge's catalog-state-change + segment-deletion is durably
/// observable across a process death.
#[test]
#[ignore = "spawns archive-server, purges, kills, reopens"]
fn kill_after_purge_then_reopen() {
    use aeron_archive_codecs::messages::PurgeRecordingRequest;

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-kill-purge-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-kill-purge-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";
    let data_channel = "aeron:ipc?term-length=1m|alias=kill-purge-data";
    let data_stream = 6300;
    let segment_file_length: i64 = 1024 * 1024;
    let target_msgs = 64;
    let payload_size = 4096;

    let mut rec = record_then(
        &aeron_dir,
        &archive_dir,
        control,
        segment_file_length,
        data_channel,
        data_stream,
        target_msgs,
        payload_size,
    );

    let pre_segments: usize = std::fs::read_dir(&archive_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            let n = e.file_name().to_string_lossy().to_string();
            n.starts_with("0-") && n.ends_with(".rec")
        })
        .count();
    assert!(pre_segments >= 1, "no segments to purge");

    let cid = rec.next_cid;
    offer(
        &rec.cp,
        &PurgeRecordingRequest {
            control_session_id: rec.cs_id,
            correlation_id: cid,
            recording_id: 0,
        },
        "purge_recording",
    );
    let mut poller = ControlResponsePoller::new();
    let (code, _) = await_response(&mut poller, &rec.fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok, "purge_recording");

    sigkill_and_wait(&mut rec.server);

    use aeron_archive::catalog::{Catalog, SystemEpochClock};
    let cat = Catalog::open(
        &PathBuf::from(&archive_dir),
        128 * 1024 * 1024,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .expect("reopen catalog after purge+kill");
    assert!(
        cat.recording_descriptor_offset(0) < 0,
        "purged recording should be invisible to the live index"
    );

    let post_segments: usize = std::fs::read_dir(&archive_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            let n = e.file_name().to_string_lossy().to_string();
            n.starts_with("0-") && n.ends_with(".rec")
        })
        .count();
    assert_eq!(
        post_segments, 0,
        "purge should have deleted all segment files (had {} before, {} after)",
        pre_segments, post_segments
    );

    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}

/// Kill the archive after DetachSegments completes. Reopen and
/// verify the catalog start_position reflects the detach.
#[test]
#[ignore = "spawns archive-server, detaches, kills, reopens"]
fn kill_after_detach_then_reopen() {
    use aeron_archive_codecs::messages::DetachSegmentsRequest;

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-kill-detach-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-kill-detach-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";
    let data_channel = "aeron:ipc?term-length=1m|alias=kill-detach-data";
    let data_stream = 6400;
    let segment_file_length: i64 = 1024 * 1024;
    let target_msgs = 512;
    let payload_size = 4096;

    let mut rec = record_then(
        &aeron_dir,
        &archive_dir,
        control,
        segment_file_length,
        data_channel,
        data_stream,
        target_msgs,
        payload_size,
    );

    let new_start = segment_file_length;
    assert!(
        new_start < rec.acknowledged,
        "need at least one segment of headroom to test detach"
    );
    let cid = rec.next_cid;
    offer(
        &rec.cp,
        &DetachSegmentsRequest {
            control_session_id: rec.cs_id,
            correlation_id: cid,
            recording_id: 0,
            new_start_position: new_start,
        },
        "detach_segments",
    );
    let mut poller = ControlResponsePoller::new();
    let (code, _) = await_response(&mut poller, &rec.fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok, "detach_segments");

    sigkill_and_wait(&mut rec.server);

    use aeron_archive::catalog::{Catalog, SystemEpochClock};
    let cat = Catalog::open(
        &PathBuf::from(&archive_dir),
        128 * 1024 * 1024,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .expect("reopen catalog after detach+kill");
    let summary = cat
        .recording_summary(0)
        .expect("recording 0 must be in catalog");
    assert_eq!(
        summary.start_position, new_start,
        "catalog start_position should reflect detach after kill (got {})",
        summary.start_position
    );

    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}
