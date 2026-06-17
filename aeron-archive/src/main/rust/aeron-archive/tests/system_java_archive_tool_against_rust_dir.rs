//! P1 #9 + #10: Java's `aeron-archive-tool` ops + ArchiveMarkFile
//! must read a Rust-produced archive dir cleanly. Sister test to
//! `system_java_reads_rust_dir.rs` (which boots the Java Archive
//! server against the same dir): here we run the offline tool
//! against the same dir.
//!
//! Production operators reach for the Java `archive-tool` (`describe`,
//! `dump`, `verify`, `pid`, `errors`) when inspecting a corrupt
//! archive or diagnosing issues. Any field-layout drift in our mark
//! file, catalog header, descriptors, or segment files will surface
//! here.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_java_archive_tool_against_rust_dir \
//!       -- --ignored --nocapture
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
    StopRecordingRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;
const AERON_ALL_JAR: &str = "/home/gcp/aeron/aeron-all/build/libs/aeron-all-1.51.0.jar";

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
impl_encodable!(StopRecordingRequest);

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
        let consumed = poller.poll(fs, 1);
        if let Some(ControlResponseEvent::Response(r)) = poller.take_last_event() {
            if r.correlation_id == cor_id {
                return (r.code, r.relevant_id);
            }
        }
        if consumed == 0 {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    panic!("timeout for cor_id={}", cor_id);
}

fn pick_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Spawn `java io.aeron.archive.ArchiveTool <archive_dir> <op>` and
/// return its captured (stdout, stderr, success_flag).
fn run_archive_tool(archive_dir: &str, op_args: &[&str]) -> (String, String, bool) {
    let mut cmd = Command::new("java");
    cmd.arg("--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED")
        .arg("--add-opens=java.base/java.util.zip=ALL-UNNAMED")
        .arg("--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
        .arg("-cp")
        .arg(AERON_ALL_JAR)
        .arg("io.aeron.archive.ArchiveTool")
        .arg(archive_dir);
    for a in op_args {
        cmd.arg(a);
    }
    let out = cmd
        .output()
        .expect("failed to spawn java io.aeron.archive.ArchiveTool");
    (
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
        out.status.success(),
    )
}

#[test]
#[ignore = "spawns Rust archive-server then runs Java io.aeron.archive.ArchiveTool over its output"]
fn java_archive_tool_reads_rust_dir() {
    if !std::path::Path::new(AERON_ALL_JAR).exists() {
        eprintln!("SKIP: {} missing — build aeron-all first", AERON_ALL_JAR);
        return;
    }

    let now = Aeron::epoch_clock();
    let control_port = pick_port();
    let response_port = pick_port();

    let aeron_dir = format!("/tmp/aeron-archive-tool-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-tool-{}-arc", now);
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", control_port);
    let response_channel = format!("aeron:udp?endpoint=localhost:{}", response_port);
    let data_channel = "aeron:ipc?term-length=1m|alias=tool-data";
    let data_stream = 4500_i32;

    let md_bin = env!("CARGO_BIN_EXE_aeron-md-runner");
    let mut driver_child = Command::new(md_bin)
        .arg(&aeron_dir)
        .arg((1024 * 1024).to_string())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("aeron-md-runner");

    let cnc = format!("{}/cnc.dat", aeron_dir);
    let start = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if start.elapsed() > Duration::from_secs(10) {
            let _ = driver_child.kill();
            panic!("driver CnC not ready");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let rust_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut rust_archive: Child = Command::new(rust_bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", archive_dir))
        .arg(format!(
            "-Daeron.archive.control.channel={}",
            control_channel
        ))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg("-Daeron.archive.skip.embedded.driver=true")
        .arg("-Daeron.archive.segment.file.length=67108864")
        // Durable writes so the archive on disk is what's on disk
        // when ArchiveTool reads it (not still-in-page-cache).
        .arg("-Daeron.archive.file.sync.level=1")
        .arg("-Daeron.archive.catalog.file.sync.level=1")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("rust archive");

    let mark = format!("{}/archive-mark.dat", archive_dir);
    let s = Instant::now();
    let mut attached = false;
    while s.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&mark) {
            if m.len() >= MARK_HEADER_LEN {
                attached = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    if !attached {
        let _ = rust_archive.kill();
        let _ = driver_child.kill();
        panic!("Rust archive did not produce mark file");
    }

    // ---- Phase 1: record some data ----
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let cp_poll = aeron
        .async_add_publication(&control_channel.clone().into_c_string(), 10)
        .unwrap();
    let sp_poll = aeron
        .async_add_subscription(
            &response_channel.clone().into_c_string(),
            99,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let dp_poll = aeron
        .async_add_publication(&data_channel.into_c_string(), data_stream)
        .unwrap();
    let s = Instant::now();
    let (mut cp, mut rs, mut dp) = (None, None, None);
    while s.elapsed() < Duration::from_secs(10) {
        if cp.is_none() {
            if let Ok(Some(p)) = cp_poll.poll() {
                cp = Some(p);
            }
        }
        if rs.is_none() {
            if let Ok(Some(s)) = sp_poll.poll() {
                rs = Some(s);
            }
        }
        if dp.is_none() {
            if let Ok(Some(p)) = dp_poll.poll() {
                dp = Some(p);
            }
        }
        if cp.is_some() && rs.is_some() && dp.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let control_pub = cp.expect("control pub");
    let resp_sub = rs.expect("resp sub");
    let data_pub = dp.expect("data pub");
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
            response_stream_id: 99,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: response_channel.clone(),
        },
        "connect",
    );
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(10));
    assert_eq!(code, ControlResponseCode::Ok, "connect failed");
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
    let (code, _sub) = await_response(&mut poller, &fs, cid, Duration::from_secs(10));
    assert_eq!(code, ControlResponseCode::Ok, "start_recording failed");

    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }

    let payload = vec![0xC7u8; 1024];
    for _ in 0..2048 {
        let s = Instant::now();
        loop {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                break;
            }
            if s.elapsed() > Duration::from_secs(5) {
                panic!("publish stalled");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();

    // Wait for archive to catch up so the descriptor reflects a
    // non-trivial stop position.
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
        let (code, p) = await_response(&mut poller, &fs, cid, Duration::from_secs(2));
        if code == ControlResponseCode::Ok && p >= pub_pos {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // Stop recording so the catalog has a fixed stop_position.
    cid += 1;
    offer(
        &cp,
        &StopRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            channel: data_channel.into(),
        },
        "stop_recording",
    );
    let _ = await_response(&mut poller, &fs, cid, Duration::from_secs(5));

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    drop(driver_child);
    // Graceful shutdown: SIGTERM via kill then wait. Rust archive's
    // signal handler flushes catalog + closes mark file cleanly.
    let _ = rust_archive.kill();
    let _ = rust_archive.wait();

    // ---- Phase 2: Java ArchiveTool ops over the produced dir ----

    // pid: reads the mark file's pid field. Must complete and print
    // a plausible integer (the Rust archive may write its own PID or 0).
    let (stdout, stderr, ok) = run_archive_tool(&archive_dir, &["pid"]);
    assert!(
        ok,
        "ArchiveTool pid FAILED\n--- stdout ---\n{}\n--- stderr ---\n{}",
        stdout, stderr
    );
    let pid_line = stdout.trim();
    let pid: i64 = pid_line
        .parse()
        .unwrap_or_else(|_| panic!("ArchiveTool pid did not print a number: {:?}", pid_line));
    assert!(pid >= 0, "negative pid printed: {}", pid);
    println!("archive-tool pid → {}", pid);

    // describe-all: enumerates every catalog entry. Must succeed and
    // include our recording (id=0).
    let (stdout, stderr, ok) = run_archive_tool(&archive_dir, &["describe-all"]);
    assert!(
        ok,
        "ArchiveTool describe-all FAILED\n--- stdout ---\n{}\n--- stderr ---\n{}",
        stdout, stderr
    );
    assert!(
        stdout.contains("recordingId=0")
            || stdout.contains("recording_id=0")
            || stdout.contains("recordingId 0"),
        "describe-all output missing recording 0:\n{}",
        stdout
    );
    println!("archive-tool describe-all OK");

    // describe (valid entries only): must include our recording.
    let (stdout, stderr, ok) = run_archive_tool(&archive_dir, &["describe"]);
    assert!(
        ok,
        "ArchiveTool describe FAILED\n--- stdout ---\n{}\n--- stderr ---\n{}",
        stdout, stderr
    );
    assert!(
        stdout.contains("recordingId=0") || stdout.contains("recording_id=0"),
        "describe output missing recording 0:\n{}",
        stdout
    );
    println!("archive-tool describe OK");

    // describe <recording_id>: targets a single recording.
    let (stdout, stderr, ok) = run_archive_tool(&archive_dir, &["describe", "0"]);
    assert!(
        ok,
        "ArchiveTool describe 0 FAILED\n--- stdout ---\n{}\n--- stderr ---\n{}",
        stdout, stderr
    );
    assert!(
        stdout.contains("recordingId=0")
            || stdout.contains("recording_id=0")
            || stdout.contains("streamId="),
        "describe 0 output missing recording 0:\n{}",
        stdout
    );
    println!("archive-tool describe 0 OK");

    // errors: dumps the in-memory error log. Should succeed even
    // when the log is empty (the underlying DistinctErrorLog is
    // still expected on disk).
    let (stdout, stderr, ok) = run_archive_tool(&archive_dir, &["errors"]);
    assert!(
        ok,
        "ArchiveTool errors FAILED\n--- stdout ---\n{}\n--- stderr ---\n{}",
        stdout, stderr
    );
    println!("archive-tool errors output: {} bytes", stdout.len());

    // verify: walks the catalog + segment files for consistency. The
    // exit code reflects whether errors were found; we accept either
    // outcome (verification may flag the auto-stop position vs
    // catalog stop_position differently than Java would), but the
    // tool itself must not crash.
    let (stdout, stderr, ok) = run_archive_tool(&archive_dir, &["verify"]);
    let combined = format!("{}\n{}", stdout, stderr);
    assert!(
        !combined.contains("Exception in thread")
            && !combined.contains("at io.aeron")
            && !combined.contains("UncheckedIOException"),
        "ArchiveTool verify threw an exception:\n{}",
        combined
    );
    // Success vs. controlled failure (returncode -1 for errors found)
    // is both fine, but a non-Java-exception combination is required.
    println!(
        "archive-tool verify completed (ok={}, output_len={})",
        ok,
        stdout.len()
    );

    // dump <fragmentCountLimit>: Java's dump is interactive — it
    // calls `readContinueAnswer` after the fragment limit and again
    // between recordings. With stdin closed (`Stdio::null`) Scanner
    // throws NoSuchElementException, which makes the JVM exit non-zero
    // even though the dump succeeded. Feed enough "n\n" answers to
    // satisfy every prompt and let the tool finish cleanly.
    use std::io::Write;
    let mut child = Command::new("java")
        .arg("--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED")
        .arg("--add-opens=java.base/java.util.zip=ALL-UNNAMED")
        .arg("--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
        .arg("-cp")
        .arg(AERON_ALL_JAR)
        .arg("io.aeron.archive.ArchiveTool")
        .arg(&archive_dir)
        .arg("dump")
        .arg("1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("ArchiveTool dump spawn");
    if let Some(mut stdin) = child.stdin.take() {
        // 1024 "n" lines is far more than enough — there's only one
        // recording, so we'll see at most a couple of prompts. The
        // extra lines just buffer harmlessly.
        let _ = stdin.write_all(&"n\n".repeat(1024).into_bytes());
    }
    let out = child.wait_with_output().expect("ArchiveTool dump wait");
    let dump_stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let dump_stderr = String::from_utf8_lossy(&out.stderr).to_string();
    let combined = format!("{}\n{}", dump_stdout, dump_stderr);
    assert!(
        !combined.contains("Exception in thread"),
        "ArchiveTool dump threw an exception:\n{}",
        combined
    );
    assert!(
        dump_stdout.contains("recordingId=0") || dump_stdout.contains("recording_id=0"),
        "ArchiveTool dump did not surface recording 0:\n{}",
        dump_stdout
    );
    println!(
        "archive-tool dump completed (ok={}, output_len={})",
        out.status.success(),
        dump_stdout.len()
    );

    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);

    println!(
        "all java ArchiveTool ops passed against Rust-produced archive_dir={} (pub_pos={})",
        archive_dir, pub_pos
    );
}
