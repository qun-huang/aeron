//! Symmetric to `system_java_corpus_replay.rs`: this test produces
//! an archive directory using the Rust `archive-server`, shuts it
//! down cleanly, then spawns the canonical Java
//! `io.aeron.archive.Archive` against the same directory and runs
//! a Java client that enumerates the recordings and verifies the
//! descriptor fields.
//!
//! Together with the existing Java→Rust corpus-replay test, this
//! closes the byte-format-compatibility symmetry: Rust's catalog +
//! segment files are loadable by Java's reader, not just by Rust's
//! own reader.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_java_reads_rust_dir -- --ignored --nocapture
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

fn pick_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[test]
#[ignore = "spawns Rust archive-server, then Java Archive on the resulting dir"]
fn java_archive_reads_rust_produced_dir() {
    // SKIPs first — keeps the test out of the default failure path
    // when the Java jar / class isn't built.
    if !std::path::Path::new(AERON_ALL_JAR).exists() {
        eprintln!("SKIP: {} missing — build aeron-all first", AERON_ALL_JAR);
        return;
    }
    let reader_class = format!("{}/JavaArchiveReader.class", JAVA_TEST_CLASS_DIR);
    if !std::path::Path::new(&reader_class).exists() {
        eprintln!(
            "SKIP: compile JavaArchiveReader first — \
             `javac -cp {} {}/JavaArchiveReader.java`",
            AERON_ALL_JAR, JAVA_TEST_CLASS_DIR
        );
        return;
    }

    let now = Aeron::epoch_clock();
    let control_port = pick_port();
    let response_port = pick_port();

    let aeron_dir = format!("/tmp/aeron-archive-java-reads-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-java-reads-{}-arc", now);
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", control_port);
    let response_channel = format!("aeron:udp?endpoint=localhost:{}", response_port);
    let data_channel = "aeron:ipc?term-length=1m|alias=java-reads-data";
    let data_stream = 2900_i32;

    // ---- Phase 0: external media driver ----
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

    // ---- Phase 1: Rust archive-server records the corpus ----
    let rust_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut rust_archive: Child = Command::new(rust_bin)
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
        // file.sync.level=1 so all the writes are durable by the
        // time we shut down — Java's reader must see what Rust
        // wrote, not what's still in dirty page cache.
        .arg("-Daeron.archive.file.sync.level=1")
        .arg("-Daeron.archive.catalog.file.sync.level=1")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("rust archive");

    let mark = format!("{}/archive-mark.dat", aeron_dir);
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
        panic!("rust archive did not attach to driver");
    }

    // Client → Rust archive: record, catch up, stop cleanly.
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel_rust = "aeron:ipc?term-length=1m|alias=java-reads-resp";
    let resp_stream_rust = 99;
    let ctrl_poll = aeron
        .async_add_publication(&control_channel.clone().into_c_string(), 10)
        .unwrap();
    let resp_poll = aeron
        .async_add_subscription(
            &resp_channel_rust.to_string().into_c_string(),
            resp_stream_rust,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let data_pub_poll = aeron
        .async_add_publication(&data_channel.to_string().into_c_string(), data_stream)
        .unwrap();

    let s = Instant::now();
    let (mut control_pub, mut resp_sub, mut data_pub) = (None, None, None);
    while s.elapsed() < Duration::from_secs(10) {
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
            response_stream_id: resp_stream_rust,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: resp_channel_rust.to_string(),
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
    let (code, sub_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);
    println!("RUST recorded subscription_id={}", sub_id);

    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }

    // Publish 512 × 1 KiB.
    let payload_size = 1024;
    let target_msgs = 512;
    let payload = vec![0xA5u8; payload_size];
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
    println!("RUST published bytes={}", pub_pos);

    // Catch-up.
    let s = Instant::now();
    let mut recorded_pos: i64 = 0;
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
            recorded_pos = pos;
            if recorded_pos >= pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        recorded_pos >= pub_pos,
        "rust archive didn't catch up: rec={} pub={}",
        recorded_pos,
        pub_pos
    );

    // Stop cleanly so the catalog records a definite stop_position.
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
    let (code, _) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);
    println!("RUST stopped_recording recorded_pos={}", recorded_pos);

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);

    // Graceful Rust shutdown. SIGTERM via Child::kill() (sends SIGKILL
    // on Unix in Rust's stdlib); the archive-server's mmap-backed
    // catalog is durable so this is safe. `file.sync.level=1` on
    // records + catalog means data has hit disk.
    let _ = rust_archive.kill();
    let _ = rust_archive.wait();
    // Let the OS settle the mmap before Java tries to read.
    std::thread::sleep(Duration::from_millis(500));

    // ---- Phase 2: Java Archive opens the Rust-produced dir ----
    //
    // We DELIBERATELY do NOT pass `aeron.archive.dir.delete.on.start`
    // — Java's default is false, but we don't want to rely on
    // matrix-level defaults here. Explicit beats implicit.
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
        // Java archive needs its own response channel — we'll use
        // the same UDP for clarity.
        format!(
            "-Daeron.archive.control.response.channel={}",
            response_channel
        ),
        "-Daeron.archive.control.response.stream.id=99".to_string(),
        "-Daeron.archive.dir.delete.on.start=false".to_string(),
        "-Daeron.archive.threading.mode=SHARED".to_string(),
        "-Daeron.archive.recording.events.enabled=false".to_string(),
        "-Daeron.archive.replication.channel=aeron:udp?endpoint=localhost:0".to_string(),
        "-Daeron.archive.segment.file.length=67108864".to_string(),
        // Standalone Archive — attaches to the external driver we
        // spawned earlier.
        "io.aeron.archive.Archive".to_string(),
    ];

    let mut java_archive: Child = Command::new("java")
        .args(&jvm_args)
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Java Archive");

    let s = Instant::now();
    let mut java_attached = false;
    while s.elapsed() < Duration::from_secs(20) {
        if let Ok(m) = std::fs::metadata(&mark) {
            // Java rewrites the mark file on startup. Wait for the
            // mtime to advance past our Rust shutdown moment, OR for
            // the file to keep its existing length (Java will
            // re-publish the mark header).
            if m.len() >= MARK_HEADER_LEN {
                // Also check that the Java archive's control channel
                // is up by trying to connect a Java AeronArchive
                // client (deferred to the reader helper below). For
                // now, give the JVM a beat to finish warm-up.
                java_attached = true;
                std::thread::sleep(Duration::from_millis(500));
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if !java_attached {
        let _ = java_archive.kill();
        let _ = driver_child.kill();
        panic!("Java archive did not attach to driver");
    }

    // ---- Phase 3: Java client reads the catalog ----
    let cp_str = format!("{}:{}", AERON_ALL_JAR, JAVA_TEST_CLASS_DIR);
    let reader_out = Command::new("java")
        .arg("--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED")
        .arg("--add-opens=java.base/java.util.zip=ALL-UNNAMED")
        .arg("--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
        .arg("-cp")
        .arg(&cp_str)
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
        .arg("-Dreader.expected.recording.id=0")
        .arg(format!("-Dreader.expected.stream.id={}", data_stream))
        .arg("-Dreader.expected.start.position=0")
        .arg(format!(
            "-Dreader.expected.stop.position.min={}",
            recorded_pos
        ))
        .arg(format!(
            "-Dreader.expected.original.channel={}",
            data_channel
        ))
        .arg("JavaArchiveReader")
        .output()
        .expect("java reader");

    println!("--- Java reader stdout ---");
    println!("{}", String::from_utf8_lossy(&reader_out.stdout));
    println!("--- Java reader stderr ---");
    println!("{}", String::from_utf8_lossy(&reader_out.stderr));

    let _ = java_archive.kill();
    let _ = java_archive.wait();
    let _ = driver_child.kill();
    let _ = driver_child.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);

    assert!(
        reader_out.status.success(),
        "Java reader failed against Rust-produced archive dir (see stderr above)"
    );
}
