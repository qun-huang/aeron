//! Java `AeronArchive` ↔ Rust `archive-server` interop test.
//!
//! Spawns:
//! 1. `aeron-md-runner` (driver in own process),
//! 2. `archive-server` attached to that driver,
//! 3. `java -cp aeron-all.jar JavaClientInterop ...` — the canonical
//!    upstream Java AeronArchive client driving a full record + replay
//!    round-trip against our Rust archive.
//!
//! The Java test program is at
//! `aeron-archive/src/test/rust/JavaClientInterop.java` and must be
//! pre-compiled with:
//! ```text
//!   javac -cp /home/gcp/aeron/aeron-all/build/libs/aeron-all-1.51.0.jar \
//!         aeron-archive/src/test/rust/JavaClientInterop.java
//! ```
//! It exits with code 0 on success and prints `STATUS OK` on the last
//! line; the Rust harness asserts both.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_java_client_interop -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use rusteron_client::Aeron;

const MARK_HEADER_LEN: u64 = 8 * 1024;
const AERON_ALL_JAR: &str = "/home/gcp/aeron/aeron-all/build/libs/aeron-all-1.51.0.jar";
const INTEROP_CLASS_DIR: &str = "/home/gcp/aeron/aeron-archive/src/test/rust";

fn jar_exists() -> bool {
    std::path::Path::new(AERON_ALL_JAR).exists()
}

fn class_exists() -> bool {
    std::path::Path::new(&format!("{}/JavaClientInterop.class", INTEROP_CLASS_DIR)).exists()
}

#[test]
#[ignore = "spawns external driver + archive-server + Java AeronArchive client"]
fn java_client_records_and_replays_against_rust_archive() {
    if !jar_exists() {
        eprintln!(
            "SKIP: {} missing — build with `./gradlew :aeron-all:jar` first",
            AERON_ALL_JAR
        );
        return;
    }
    if !class_exists() {
        eprintln!(
            "SKIP: JavaClientInterop.class missing — compile with: \
             javac -cp {} {}/JavaClientInterop.java",
            AERON_ALL_JAR, INTEROP_CLASS_DIR
        );
        return;
    }

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-java-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-java-{}-arc", now);
    let control_channel = "aeron:ipc?term-length=1m|alias=java-control";
    let control_response_channel = "aeron:ipc?term-length=1m|alias=java-resp";
    let data_channel = "aeron:ipc?term-length=1m|alias=java-data";

    // 1. Driver.
    let md_bin = env!("CARGO_BIN_EXE_aeron-md-runner");
    let mut driver = Command::new(md_bin)
        .arg(&aeron_dir)
        .arg((1024 * 1024).to_string())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("driver");

    let cnc = format!("{}/cnc.dat", aeron_dir);
    let start = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if start.elapsed() > Duration::from_secs(10) {
            let _ = driver.kill();
            panic!("driver CnC");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // 2. Archive.
    let archive_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut archive = Command::new(archive_bin)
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
        .arg("-Daeron.archive.file.sync.level=0")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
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
        let _ = archive.kill();
        let _ = driver.kill();
        panic!("archive did not attach");
    }

    // 3. Java client. Agrona uses jdk.internal.misc.Unsafe internally
    // which is not exported by default on JDK 17+; --add-opens fixes
    // the IllegalAccessError. Java's own scripts pass the same flag.
    let cp = format!("{}:{}", AERON_ALL_JAR, INTEROP_CLASS_DIR);
    let java_out = Command::new("java")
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
            control_response_channel
        ))
        .arg("-Daeron.archive.control.response.stream.id=99")
        .arg(format!("-Dinterop.data.channel={}", data_channel))
        .arg("-Dinterop.data.stream.id=1900")
        .arg("-Dinterop.message.count=256")
        .arg("-Dinterop.message.size=1024")
        .arg("JavaClientInterop")
        .output()
        .expect("run java");

    let stdout = String::from_utf8_lossy(&java_out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&java_out.stderr).to_string();
    println!("--- Java stdout ---\n{}", stdout);
    println!("--- Java stderr ---\n{}", stderr);

    let _ = archive.kill();
    let _ = archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);

    assert!(
        java_out.status.success(),
        "Java client did not exit cleanly: {:?}\n--- stdout ---\n{}\n--- stderr ---\n{}",
        java_out.status,
        stdout,
        stderr
    );
    assert!(
        stdout.lines().any(|l| l.trim() == "STATUS OK"),
        "Java client did not print STATUS OK"
    );

    // Bonus: assert specific protocol markers came back from the
    // Rust archive — connect succeeded, recording was found in the
    // catalog, archive caught up, replay drained.
    for needle in &[
        "STATUS connected",
        "STATUS start_recording",
        "STATUS recording_id",
        "STATUS caught_up",
        "STATUS stopped_recording",
        "STATUS start_replay",
        "STATUS replay_drained",
    ] {
        assert!(
            stdout.contains(needle),
            "Java client did not reach phase `{}`",
            needle
        );
    }
}
