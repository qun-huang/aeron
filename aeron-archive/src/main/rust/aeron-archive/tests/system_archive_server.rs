//! P9 system test: spawn `archive-server` as a subprocess (mimicking what
//! `aeron-archive/src/test/c/TestArchive.h` does for the Java implementation),
//! connect to it from a Rust `AeronArchive` client over a real Aeron media
//! driver, and verify the wire conversation works end-to-end.
//!
//! This is the architectural piece that lets the existing C/Java test rigs
//! point at the Rust archive: TestArchive.h spawns `java ... ArchivingMediaDriver`
//! today; swapping it to spawn `target/release/archive-server` with the same
//! `-D` system properties is a one-line change once this test demonstrates the
//! binary handles the same wire protocol.
//!
//! Run with:
//! ```text
//!   cargo test --features aeron-archive/rusteron-transport \
//!       --test system_archive_server -- --ignored
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::{AeronArchive, AeronArchiveContext};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const ARCHIVE_MARK_FILE_HEADER_LENGTH: u64 = 8 * 1024;

struct ServerProcess {
    child: Child,
    aeron_dir: String,
    archive_dir: String,
}

impl ServerProcess {
    fn launch(aeron_dir: &str, archive_dir: &str, control_channel: &str) -> Self {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        // Mirror the Java ArchivingMediaDriver flag style.
        let mut cmd = Command::new(bin);
        cmd.arg(format!("-Daeron.dir={}", aeron_dir));
        cmd.arg(format!("-Daeron.archive.dir={}", archive_dir));
        cmd.arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir));
        cmd.arg(format!(
            "-Daeron.archive.control.channel={}",
            control_channel
        ));
        cmd.arg("-Daeron.archive.control.stream.id=10");
        cmd.arg("-Daeron.dir.delete.on.start=true");
        cmd.arg("-Daeron.dir.delete.on.shutdown=true");
        cmd.stdout(Stdio::inherit()).stderr(Stdio::inherit());
        cmd.env("RUST_LOG", "info");
        let child = cmd.spawn().expect("failed to spawn archive-server");
        Self {
            child,
            aeron_dir: aeron_dir.to_string(),
            archive_dir: archive_dir.to_string(),
        }
    }

    fn await_mark_file(&self) {
        let mark_file = format!("{}/archive-mark.dat", self.aeron_dir);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(15) {
            if let Ok(meta) = std::fs::metadata(&mark_file) {
                if meta.len() >= ARCHIVE_MARK_FILE_HEADER_LENGTH {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("archive-server did not produce mark file at {}", mark_file);
    }

    fn shutdown(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        // Best-effort cleanup. Aeron driver normally removes its dir.
        let _ = std::fs::remove_dir_all(&self.archive_dir);
    }
}

#[test]
#[ignore = "requires aeron media driver and spawns a subprocess"]
fn rust_client_drives_rust_archive_server_subprocess() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-server-test-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-server-test-{}-archive", now);
    let control_channel = "aeron:ipc?term-length=64k";

    // 1. Launch the archive-server subprocess.
    let server = ServerProcess::launch(&aeron_dir, &archive_dir, control_channel);

    // 2. Wait for its mark file (matches what TestArchive.h does in C).
    server.await_mark_file();

    // 3. Connect a Rust client to the same media driver.
    let aeron_ctx = AeronContext::new().unwrap();
    aeron_ctx
        .set_dir(&aeron_dir.clone().into_c_string())
        .unwrap();
    let aeron = Aeron::new(&aeron_ctx).unwrap();
    aeron.start().unwrap();

    // 4. Open a Publication on the control channel + a Subscription on a
    // client-chosen response channel.
    let pub_poller = aeron
        .async_add_publication(&control_channel.to_string().into_c_string(), 10)
        .unwrap();
    let response_channel = "aeron:ipc?term-length=64k|alias=archive-resp";
    let response_stream_id = 99;
    let sub_poller = aeron
        .async_add_subscription(
            &response_channel.to_string().into_c_string(),
            response_stream_id,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();

    let start = Instant::now();
    let mut publication = None;
    let mut subscription = None;
    while start.elapsed() < Duration::from_secs(5) {
        if publication.is_none() {
            if let Ok(Some(p)) = pub_poller.poll() {
                publication = Some(p);
            }
        }
        if subscription.is_none() {
            if let Ok(Some(s)) = sub_poller.poll() {
                subscription = Some(s);
            }
        }
        if publication.is_some() && subscription.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let publication = publication.expect("publication");
    let subscription = subscription.expect("subscription");

    // Wait for connection.
    let start = Instant::now();
    while !publication.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        publication.is_connected(),
        "control publication did not connect to server"
    );

    // 5. Drive the AeronArchive facade: send a Connect, then list_recordings.
    let cp = RusteronControlPublication::new(publication);
    let fs = RusteronFragmentSource::new(subscription);

    // Send a Connect ourselves first because AeronArchive doesn't yet do the
    // connect handshake in this minimal port; the server's connect handler
    // sends us our control_session_id.
    let mut buf = vec![0u8; 256];
    use aeron_archive_codecs::messages::ConnectRequest;
    let req = ConnectRequest {
        correlation_id: 1,
        response_stream_id,
        version: aeron_archive_codecs::SCHEMA_VERSION as i32,
        response_channel: response_channel.to_string(),
    };
    if buf.len() < req.encoded_length() {
        buf.resize(req.encoded_length(), 0);
    }
    let n = req.encode(&mut buf).unwrap();
    use aeron_archive::client::transport::ControlPublication;
    let mut sent = false;
    let send_start = Instant::now();
    while send_start.elapsed() < Duration::from_secs(3) {
        if matches!(
            cp.offer(&buf[..n]),
            aeron_archive::client::transport::OfferResult::Sent(_)
        ) {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(sent, "could not send connect request");

    // Wait for the OK response, extract control_session_id.
    use aeron_archive::client::ControlResponseEvent;
    use aeron_archive::client::ControlResponsePoller;
    let mut poller = ControlResponsePoller::new();
    let mut control_session_id: Option<i64> = None;
    let recv_start = Instant::now();
    while recv_start.elapsed() < Duration::from_secs(5) {
        poller.poll(&fs, 16);
        if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
            if r.correlation_id == 1
                && r.code == aeron_archive_codecs::messages::ControlResponseCode::Ok
            {
                control_session_id = Some(r.relevant_id);
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let control_session_id = control_session_id.expect("server did not send Ok for ConnectRequest");
    assert!(control_session_id > 0);

    // 6. Now use the AeronArchive facade on a session that already has its id.
    let ctx = AeronArchiveContext {
        control_session_id,
        ..AeronArchiveContext::default()
    };
    let mut archive = AeronArchive::new(&cp, &fs, ctx);
    let recordings = archive.list_recordings(0, 10).unwrap();
    // Empty archive — server has no recordings yet.
    assert!(recordings.is_empty(), "expected empty recording list");

    // 7. Tear down.
    drop(archive);
    drop(cp);
    drop(fs);
    drop(aeron);
    server.shutdown();
}
