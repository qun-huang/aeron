//! Disk-error injection mid-write. The existing `system_low_storage`
//! test verifies the pre-recording disk-space gate (StartRecording
//! is rejected when `low.storage.space.threshold > avail`). This
//! test covers the harder case: the recording is already running
//! and the filesystem starts returning `ENOSPC` partway through.
//!
//! The archive-server must:
//!   1. NOT panic on the write failure.
//!   2. Surface the error (log, error counter incremented).
//!   3. Leave the catalog in a state that reopens cleanly — the
//!      recording's `recording_id` is still present, descriptor is
//!      readable, and on reopen we don't see corruption.
//!
//! We simulate disk-full by mounting a small (16 MiB) tmpfs as the
//! archive directory and recording more data than it can hold.
//! `ENOSPC` reaches the recording-writer's `write_at` syscall and
//! the recorder's error path should handle it.
//!
//! Requirements (test SKIPs if not met):
//!   * Linux only
//!   * Passwordless `sudo` (mount/unmount tmpfs)
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_disk_error_midwrite -- --ignored --test-threads=1 --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]
#![cfg(target_os = "linux")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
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
    panic!("timeout for cor_id={}", cor_id);
}

fn sudo_ok() -> bool {
    Command::new("sudo")
        .arg("-n")
        .arg("true")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

/// RAII: ensures the test's tmpfs mount is torn down on panic.
struct TmpfsMount {
    path: String,
}
impl Drop for TmpfsMount {
    fn drop(&mut self) {
        // Best-effort: unmount and remove dir.
        let _ = Command::new("sudo")
            .args(["umount", &self.path])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn mount_tmpfs(path: &str, size_mib: u32) -> Option<TmpfsMount> {
    std::fs::create_dir_all(path).ok()?;
    let out = Command::new("sudo")
        .args([
            "mount",
            "-t",
            "tmpfs",
            "-o",
            &format!("size={}M", size_mib),
            "tmpfs",
            path,
        ])
        .output()
        .ok()?;
    if !out.status.success() {
        eprintln!(
            "tmpfs mount failed: stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        return None;
    }
    // Make it writable by the unprivileged test user — the mount
    // command above creates the mount with root-owned root.
    let _ = Command::new("sudo").args(["chmod", "777", path]).status();
    Some(TmpfsMount {
        path: path.to_string(),
    })
}

#[test]
#[ignore = "needs sudo + tmpfs; archive_dir runs out of space mid-recording"]
fn archive_handles_disk_full_mid_recording() {
    if !sudo_ok() {
        eprintln!("SKIP: passwordless sudo not available");
        return;
    }

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-diskfull-{}", now);
    let archive_root = format!("/tmp/aeron-archive-diskfull-{}-mnt", now);
    let archive_dir = format!("{}/arc", archive_root);

    // 16 MiB tmpfs. A 1 MiB segment file × ~16 segments leaves a
    // little room for the catalog + mark file. Recording rate is
    // ~5 MiB so we fill in under 4 s.
    let _mount = match mount_tmpfs(&archive_root, 16) {
        Some(m) => m,
        None => {
            eprintln!("SKIP: could not mount tmpfs");
            return;
        }
    };
    std::fs::create_dir_all(&archive_dir).expect("mkdir archive_dir");

    let control = "aeron:ipc?term-length=1m";
    let data_channel = "aeron:ipc?term-length=1m|alias=diskfull-data";
    let data_stream = 9800;

    let bin = env!("CARGO_BIN_EXE_archive-server");
    let mut server: Child = Command::new(bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.control.channel={}", control))
        .arg("-Daeron.archive.control.stream.id=10")
        // 1 MiB segments — small enough that the 16 MiB tmpfs fills
        // quickly. Many segment rollovers will exercise the disk-
        // error path during file creation as well as during write.
        .arg("-Daeron.archive.segment.file.length=1048576")
        // Force fsync per write so ENOSPC reaches the archive
        // immediately rather than buffering in the page cache.
        .arg("-Daeron.archive.file.sync.level=1")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .arg("-Daeron.term.buffer.length=1m")
        .arg("-Daeron.ipc.term.buffer.length=1m")
        // We DO NOT set dir.delete.on.* — preserve the tmpfs contents
        // so the post-failure reopen below can inspect them.
        // Likewise we disable the pre-recording low-storage check
        // by clamping the threshold (default is 128 MiB which would
        // reject our 16 MiB tmpfs outright). 1 MiB is below 16 MiB
        // so StartRecording is allowed.
        .arg("-Daeron.archive.low.storage.space.threshold=1048576")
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

    let resp_channel = "aeron:ipc?term-length=1m|alias=diskfull-resp";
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

    let s = Instant::now();
    let (mut control_pub, mut resp_sub, mut data_pub) = (None, None, None);
    while s.elapsed() < Duration::from_secs(5) {
        if control_pub.is_none() {
            if let Ok(Some(p)) = ctrl_poll.poll() {
                control_pub = Some(p);
            }
        }
        if resp_sub.is_none() {
            if let Ok(Some(sub)) = resp_poll.poll() {
                resp_sub = Some(sub);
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

    // Publish enough to comfortably exceed the 16 MiB tmpfs (50 MiB
    // worth). Most of this should fail to land on disk; we don't
    // care how much makes it, only that the archive doesn't crash.
    let payload = vec![0xDDu8; 4096];
    let mut offered = 0u64;
    let mut accepted = 0u64;
    let publish_start = Instant::now();
    let target_bytes: u64 = 50 * 1024 * 1024;
    while accepted * (payload.len() as u64) < target_bytes
        && publish_start.elapsed() < Duration::from_secs(30)
    {
        let r = data_pub.offer(
            &payload,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        offered += 1;
        if r > 0 {
            accepted += 1;
        } else {
            // Eventually the publication will back-pressure
            // because the archive's recorder is stuck on ENOSPC and
            // can't drain. That's fine — wait briefly and continue.
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    println!(
        "diskfull: offered={} accepted={} (target ~{} MiB)",
        offered,
        accepted,
        target_bytes / 1_048_576
    );

    // Pause so any in-flight writes that were going to fail with
    // ENOSPC have time to do so and the archive can log the error.
    std::thread::sleep(Duration::from_secs(1));

    // Critical assertion #1: the archive-server process is still
    // alive. A panic on ENOSPC would have killed it.
    match server.try_wait().expect("try_wait") {
        Some(status) => panic!("archive-server died under ENOSPC: status={:?}", status),
        None => println!("diskfull: archive-server still alive"),
    }

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    let _ = server.kill();
    let _ = server.wait();

    // Critical assertion #2: the catalog is still readable after
    // the server exited. Reopen via the catalog library directly
    // and confirm recording 0 exists.
    use aeron_archive::catalog::{Catalog, SystemEpochClock};
    let cat = Catalog::open(
        std::path::Path::new(&archive_dir),
        128 * 1024 * 1024,
        Box::new(SystemEpochClock),
        None,
        0,
    );
    match cat {
        Ok(c) => {
            let summary = c
                .recording_summary(0)
                .expect("recording 0 must be in catalog");
            println!(
                "diskfull: reopen OK rec=0 start={} stop={} stream={}",
                summary.start_position, summary.stop_position, summary.stream_id
            );
            assert_eq!(summary.stream_id, data_stream);
        }
        Err(e) => panic!("catalog reopen failed after ENOSPC: {}", e),
    }
    // _mount drops here → tmpfs unmounted, archive_dir removed.
}
