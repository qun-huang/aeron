//! P1 #13: aeron-cluster (Java ConsensusModule + ClusteredServiceContainer)
//! against an EXTERNAL Rust archive.
//!
//! Production cluster deployments use the archive heavily — every
//! cluster log entry is recorded, snapshots are replayed from
//! recordings, and consensus state hinges on the archive's
//! durability + replay correctness. Until this test landed, the
//! Rust archive had never been driven by a real ConsensusModule.
//!
//! What this test verifies:
//!   1. ConsensusModule connects to the Rust archive (IPC control
//!      channel — the only mode `ConsensusModule.Context.conclude()`
//!      accepts).
//!   2. Cluster records its log into a Rust-managed recording.
//!   3. A Java cluster client sends N messages; the echo service
//!      bounces them back; client receives all N.
//!   4. Snapshot toggle on the ClusterControl counter completes —
//!      the cluster takes a snapshot recording into our archive
//!      without errors.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_cluster_with_rust_archive -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const MARK_HEADER_LEN: u64 = 8 * 1024;
const AERON_ALL_JAR: &str = "/home/gcp/aeron/aeron-all/build/libs/aeron-all-1.51.0.jar";
const JAVA_TEST_CLASS_DIR: &str = "/home/gcp/aeron/aeron-archive/src/test/rust";

fn pick_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[test]
#[ignore = "spawns 1 driver + 1 Rust archive + 1 Java ConsensusModule/Service + 1 Java cluster client"]
fn java_cluster_uses_rust_archive_end_to_end() {
    if !std::path::Path::new(AERON_ALL_JAR).exists() {
        eprintln!("SKIP: {} missing — build aeron-all first", AERON_ALL_JAR);
        return;
    }
    let cluster_class = format!("{}/JavaClusterWithRustArchive.class", JAVA_TEST_CLASS_DIR);
    if !std::path::Path::new(&cluster_class).exists() {
        eprintln!(
            "SKIP: compile JavaClusterWithRustArchive first — \
             `javac -cp {} -d {} {}/JavaClusterWithRustArchive.java`",
            AERON_ALL_JAR, JAVA_TEST_CLASS_DIR, JAVA_TEST_CLASS_DIR
        );
        return;
    }

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    let aeron_dir = format!("/tmp/aeron-cluster-test-{}", now);
    let archive_dir = format!("/tmp/aeron-cluster-test-{}-arc", now);
    let cluster_dir = format!("/tmp/aeron-cluster-test-{}-cluster", now);

    // IPC channels for the archive ↔ ConsensusModule path.
    let archive_control = "aeron:ipc?term-length=64k|alias=cluster-archive-ctrl";
    let archive_response = "aeron:ipc?term-length=64k|alias=cluster-archive-resp";
    let archive_control_stream_id: i32 = 10;
    let archive_response_stream_id: i32 = 19999;

    // UDP channels for the cluster log + ingress + replication.
    let ingress_port = pick_port();
    let log_port = pick_port();
    let consensus_port = pick_port();
    let consensus_control_port = pick_port();
    let archive_repl_port = pick_port();

    let ingress_endpoint = format!("localhost:{}", ingress_port);
    let log_channel = format!("aeron:udp?endpoint=localhost:{}", log_port);
    let replication_channel = format!("aeron:udp?endpoint=localhost:{}", archive_repl_port);
    // ConsensusModule clusterMembers format:
    // memberId,ingressEndpoint,consensusEndpoint,logEndpoint,catchupEndpoint,archiveControlEndpoint
    let member_endpoints = format!(
        "0,{},localhost:{},localhost:{},localhost:{},localhost:0",
        ingress_endpoint, consensus_port, log_port, consensus_control_port,
    );

    // ---- Driver ----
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
    let s = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if s.elapsed() > Duration::from_secs(10) {
            let _ = driver.kill();
            panic!("driver CnC not ready");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // ---- Rust archive ----
    let archive_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut archive: Child = Command::new(archive_bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", archive_dir))
        .arg(format!(
            "-Daeron.archive.control.channel={}",
            archive_control
        ))
        .arg(format!(
            "-Daeron.archive.control.stream.id={}",
            archive_control_stream_id
        ))
        .arg("-Daeron.archive.skip.embedded.driver=true")
        .arg("-Daeron.archive.segment.file.length=67108864")
        .arg("-Daeron.archive.file.sync.level=0")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "info")
        .spawn()
        .expect("rust archive");

    let mark = format!("{}/archive-mark.dat", archive_dir);
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&mark) {
            if m.len() >= MARK_HEADER_LEN {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        std::fs::metadata(&mark)
            .map(|m| m.len() >= MARK_HEADER_LEN)
            .unwrap_or(false),
        "Rust archive mark file never appeared"
    );

    // ---- Java cluster ----
    let cp = format!("{}:{}", AERON_ALL_JAR, JAVA_TEST_CLASS_DIR);
    let mut java = Command::new("java")
        .arg("--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED")
        .arg("--add-opens=java.base/java.util.zip=ALL-UNNAMED")
        .arg("--add-opens=java.base/sun.nio.ch=ALL-UNNAMED")
        .arg("-cp")
        .arg(&cp)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Dcluster.dir={}", cluster_dir))
        .arg(format!("-Dcluster.archive.dir={}", archive_dir))
        .arg(format!(
            "-Daeron.archive.control.channel={}",
            archive_control
        ))
        .arg(format!(
            "-Daeron.archive.control.stream.id={}",
            archive_control_stream_id
        ))
        .arg(format!(
            "-Daeron.archive.control.response.channel={}",
            archive_response
        ))
        .arg(format!(
            "-Daeron.archive.control.response.stream.id={}",
            archive_response_stream_id
        ))
        .arg(format!(
            "-Dcluster.replication.channel={}",
            replication_channel
        ))
        .arg(format!("-Dcluster.ingress.endpoint={}", ingress_endpoint))
        .arg(format!("-Dcluster.log.channel={}", log_channel))
        .arg(format!("-Dcluster.member.endpoints={}", member_endpoints))
        .arg("-Dcluster.message.count=5")
        .arg("JavaClusterWithRustArchive")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("java cluster");

    // ---- Drain Java stdout for the success markers ----
    let stdout = java.stdout.take().unwrap();
    let stderr = java.stderr.take().unwrap();
    let reader = BufReader::new(stdout);
    let stderr_reader = BufReader::new(stderr);

    // Tee stderr to test stderr in a background thread.
    let _stderr_thread = std::thread::spawn(move || {
        for line in stderr_reader.lines().map_while(Result::ok) {
            eprintln!("[java stderr] {}", line);
        }
    });

    let mut ready_seen = 0;
    let mut messages_echoed = 0;
    let mut snapshot_completed = false;
    let mut first_phase_done = false;
    let mut snapshot_recovered = false;
    let mut post_recovery_echoes = 0;
    let mut seen_ok = false;
    for line in reader.lines().map_while(Result::ok) {
        println!("[java stdout] {}", line);
        if line.contains("CLUSTER ready") {
            ready_seen += 1;
        } else if line.contains("CLUSTER message echoed id=") {
            messages_echoed += 1;
        } else if line.contains("CLUSTER snapshot completed") {
            snapshot_completed = true;
        } else if line.contains("CLUSTER first phase done") {
            first_phase_done = true;
        } else if line.contains("CLUSTER recovered service messageCount=") {
            snapshot_recovered = true;
        } else if line.contains("CLUSTER post-recovery echo received id=") {
            post_recovery_echoes += 1;
        } else if line.contains("CLUSTER ok") {
            seen_ok = true;
            break;
        }
    }

    let status = java.wait().expect("wait java");
    let _ = archive.kill();
    let _ = archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&cluster_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);

    assert!(
        status.success(),
        "Java cluster exited non-zero: {:?}",
        status
    );
    assert!(
        ready_seen >= 2,
        "expected `CLUSTER ready` twice (phase-1 + phase-2); got {}",
        ready_seen
    );
    assert!(
        messages_echoed >= 5,
        "expected ≥5 echoed messages in phase-1, got {}",
        messages_echoed
    );
    assert!(snapshot_completed, "snapshot toggle never completed");
    assert!(first_phase_done, "phase-1 didn't print `first phase done`");
    assert!(
        snapshot_recovered,
        "phase-2 service onStart never received a snapshot image (recovery did not happen)"
    );
    assert!(
        post_recovery_echoes >= 3,
        "expected ≥3 post-recovery echoes (proves the cluster is live again and the snapshot \
         restored state correctly), got {}",
        post_recovery_echoes
    );
    assert!(seen_ok, "Java cluster did not print final `CLUSTER ok`");
    println!(
        "cluster-with-rust-archive: phases={} echoed={} snapshot={} recovered={} post={} ok={}",
        ready_seen,
        messages_echoed,
        snapshot_completed,
        snapshot_recovered,
        post_recovery_echoes,
        seen_ok
    );
}
