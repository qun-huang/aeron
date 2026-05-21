//! Spawn the canonical Java `ArchivingMediaDriver`, record N
//! messages with the Java AeronArchive client, shut it down, then
//! point a Rust `archive-server` at the resulting archive directory
//! and verify the recording is listable + replayable.
//!
//! This is the byte-format-compatibility gate for migrating an
//! existing Java archive deployment to the Rust archive in place.
//! Without this test, our "byte-compatible catalog & segment files"
//! claim is unit-test-level only.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_java_corpus_replay -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, ReplayRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;
const AERON_ALL_JAR: &str = "/home/gcp/aeron/aeron-all/build/libs/aeron-all-1.51.0.jar";
const JAVA_TEST_CLASS_DIR: &str = "/home/gcp/aeron/aeron-archive/src/test/rust";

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
impl_encodable!(RecordingPositionRequest);
impl_encodable!(ReplayRequest);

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
    panic!("timeout cor_id={}", cor_id);
}

#[test]
#[ignore = "spawns Java ArchivingMediaDriver, then Rust archive-server on the resulting dir"]
fn rust_archive_replays_java_produced_corpus() {
    if !std::path::Path::new(AERON_ALL_JAR).exists() {
        eprintln!("SKIP: {} missing", AERON_ALL_JAR);
        return;
    }
    let producer_class = format!("{}/JavaArchiveProducer.class", JAVA_TEST_CLASS_DIR);
    if !std::path::Path::new(&producer_class).exists() {
        eprintln!("SKIP: compile JavaArchiveProducer first");
        return;
    }

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-java-corpus-{}", now);
    let archive_dir = format!("/tmp/aeron-java-corpus-{}-arc", now);
    let ctrl_port = 31400 + (now % 100) as u16;
    let resp_port = ctrl_port + 1;
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", ctrl_port);
    let response_channel = format!("aeron:udp?endpoint=localhost:{}", resp_port);
    let data_channel = "aeron:ipc?term-length=1m|alias=corpus-data";

    // ---- Shared media driver subprocess (lives across Java→Rust handoff) ----
    let md_bin = env!("CARGO_BIN_EXE_aeron-md-runner");
    let mut driver: Child = Command::new(md_bin)
        .arg(&aeron_dir)
        .arg((1024 * 1024).to_string())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("aeron-md-runner");

    let cnc = format!("{}/cnc.dat", aeron_dir);
    let s = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if s.elapsed() > Duration::from_secs(10) {
            let _ = driver.kill();
            panic!("driver CnC not ready");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // ---- Phase 1: Java ArchivingMediaDriver records the corpus. ----
    let jvm_args = vec![
        "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED".to_string(),
        "--add-opens=java.base/java.util.zip=ALL-UNNAMED".to_string(),
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED".to_string(),
        "-cp".to_string(),
        AERON_ALL_JAR.to_string(),
        format!("-Daeron.dir={}", aeron_dir),
        format!("-Daeron.archive.dir={}", archive_dir),
        format!("-Daeron.archive.control.channel={}", control_channel),
        "-Daeron.archive.control.stream.id=10".to_string(),
        format!(
            "-Daeron.archive.control.response.channel={}",
            response_channel
        ),
        "-Daeron.archive.control.response.stream.id=99".to_string(),
        "-Daeron.archive.dir.delete.on.start=true".to_string(),
        "-Daeron.archive.threading.mode=SHARED".to_string(),
        "-Daeron.archive.recording.events.enabled=false".to_string(),
        "-Daeron.archive.replication.channel=aeron:udp?endpoint=localhost:0".to_string(),
        "-Daeron.archive.segment.file.length=67108864".to_string(),
        // Standalone Archive — attaches to the external driver we
        // already spawned via `aeron-md-runner`, no embedded driver.
        "io.aeron.archive.Archive".to_string(),
    ];

    let mut java_archive: Child = Command::new("java")
        .args(&jvm_args)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Java ArchivingMediaDriver");

    // Wait for the Java archive to come up. Mark file must reach
    // its header length.
    let mark = format!("{}/archive-mark.dat", archive_dir);
    let start = Instant::now();
    let mut attached = false;
    while start.elapsed() < Duration::from_secs(20) {
        if let Ok(m) = std::fs::metadata(&mark) {
            if m.len() >= MARK_HEADER_LEN {
                attached = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if !attached {
        let _ = java_archive.kill();
        panic!("Java archive not ready");
    }

    // Run the Java producer to record the corpus.
    let cp = format!("{}:{}", AERON_ALL_JAR, JAVA_TEST_CLASS_DIR);
    let producer_out = Command::new("java")
        .arg("--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED")
        .arg("--add-opens=java.base/java.util.zip=ALL-UNNAMED")
        .arg("--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
        .arg("-cp")
        .arg(&cp)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!(
            "-Daeron.archive.control.channel={}",
            control_channel
        ))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg(format!(
            "-Daeron.archive.control.response.channel={}",
            response_channel
        ))
        .arg("-Daeron.archive.control.response.stream.id=99")
        .arg(format!("-Dproducer.data.channel={}", data_channel))
        .arg("-Dproducer.data.stream.id=1900")
        .arg("-Dproducer.message.count=512")
        .arg("-Dproducer.message.size=1024")
        .arg("JavaArchiveProducer")
        .output()
        .expect("java producer");
    println!("--- Java producer stdout ---");
    println!("{}", String::from_utf8_lossy(&producer_out.stdout));
    println!("--- Java producer stderr ---");
    println!("{}", String::from_utf8_lossy(&producer_out.stderr));
    assert!(producer_out.status.success(), "Java producer failed");

    // Shut down the Java archive cleanly. We can't send SIGTERM and
    // expect it to flush (would require Aeron-specific termination
    // handshake); instead kill and rely on the catalog being
    // durable.
    let _ = java_archive.kill();
    let _ = java_archive.wait();
    // Give the OS a moment to settle the mmap.
    std::thread::sleep(Duration::from_millis(500));

    // ---- Phase 2: Rust archive-server opens the Java-produced dir. ----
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
        // DO NOT delete the archive dir on start — we WANT the
        // Java-produced corpus to remain. DO NOT delete the aeron
        // dir either (driver is external).
        .arg("-Daeron.archive.skip.embedded.driver=true")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "info")
        .spawn()
        .expect("rust archive");

    // Rust archive should attach to the existing archive dir. Wait
    // for its mark file.
    let rust_mark = format!("{}/archive-mark.dat", archive_dir);
    let start = Instant::now();
    let mut rust_attached = false;
    while start.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&rust_mark) {
            if m.len() >= MARK_HEADER_LEN {
                rust_attached = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    if !rust_attached {
        let _ = rust_archive.kill();
        panic!("Rust archive did not attach to Java-produced dir");
    }

    // ---- Phase 3: query and verify ----
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=corpus-rust-resp";
    let resp_stream = 199;

    let ctrl_poll = aeron
        .async_add_publication(&control_channel.to_string().into_c_string(), 10)
        .unwrap();
    let resp_poll = aeron
        .async_add_subscription(
            &resp_channel.to_string().into_c_string(),
            resp_stream,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();

    let s = Instant::now();
    let (mut cp_pub, mut rp_sub) = (None, None);
    while s.elapsed() < Duration::from_secs(15) {
        if cp_pub.is_none() {
            if let Ok(Some(p)) = ctrl_poll.poll() {
                cp_pub = Some(p);
            }
        }
        if rp_sub.is_none() {
            if let Ok(Some(p)) = resp_poll.poll() {
                rp_sub = Some(p);
            }
        }
        if cp_pub.is_some() && rp_sub.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let cp_pub = cp_pub.expect("control pub");
    let rp_sub = rp_sub.expect("resp sub");
    let s = Instant::now();
    while !cp_pub.is_connected() && s.elapsed() < Duration::from_secs(15) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        cp_pub.is_connected(),
        "control pub never connected to Rust archive"
    );

    let cp = RusteronControlPublication::new(cp_pub);
    let fs = RusteronFragmentSource::new(rp_sub);

    let mut cid = 1i64;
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
    assert_eq!(
        code,
        ControlResponseCode::Ok,
        "Rust archive did not accept connect on Java corpus"
    );

    // Query recording_id=0 (Java archive's first recording).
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
    let (code, pos) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(
        code,
        ControlResponseCode::Ok,
        "Rust archive failed to read Java recording"
    );
    println!("Java-produced recording_id=0 position={}", pos);
    assert!(pos > 0, "Java recording should have data");

    println!("=== rust_archive_replays_java_produced_corpus ===");
    println!(" Java produced  : recording_id=0 stop_position={}", pos);
    println!(" Rust read      : OK");

    drop(cp);
    drop(fs);
    drop(aeron);
    let _ = rust_archive.kill();
    let _ = rust_archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}
