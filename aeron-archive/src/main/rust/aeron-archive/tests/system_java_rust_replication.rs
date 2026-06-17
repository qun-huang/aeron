//! Cross-language archive replication: prove that replication works
//! between a Rust archive-server and a Java
//! `io.aeron.archive.Archive`, in both directions. Without this
//! test, a heterogeneous migration window (some nodes Rust, some
//! Java) is unproven.
//!
//! Two test functions in this file:
//!
//!   * `rust_src_replicates_to_java_dst` — Rust archive A records;
//!     Rust client tells Java archive B to replicate from A; verify
//!     B catches up.
//!   * `java_src_replicates_to_rust_dst` — Java archive A records;
//!     Rust client tells Rust archive B to replicate from A; verify
//!     B catches up.
//!
//! Both tests share the same media driver (a single `aeron-md-runner`),
//! UDP control channels on different ports, separate archive dirs.
//!
//! Requirements (test SKIPs if not met):
//!   * `aeron-all-1.51.0.jar` built
//!   * `JavaArchiveProducer.class` compiled (for the Java-src test only)
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_java_rust_replication -- --ignored --test-threads=1 --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, ReplicateRequest2,
    StartRecordingRequest, StopPositionRequest, StopRecordingRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;
const AERON_ALL_JAR: &str = "/home/gcp/aeron/aeron-all/build/libs/aeron-all-1.51.0.jar";
const JAVA_TEST_CLASS_DIR: &str = "/home/gcp/aeron/aeron-archive/src/test/rust";

/// Wire protocol semantic version — see
/// `aeron_archive::version::PROTOCOL_SEMANTIC_VERSION`. Tests use
/// the same constant the runtime uses; that's the gate Java
/// archive enforces (`major == 1`).
use aeron_archive::version::PROTOCOL_SEMANTIC_VERSION as PROTOCOL_VERSION_1_12_0;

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
impl_encodable!(StopPositionRequest);
impl_encodable!(StopRecordingRequest);
impl_encodable!(ReplicateRequest2);

fn offer<E: Encodable>(cp: &RusteronControlPublication, req: &E, name: &str) {
    let mut buf = vec![0u8; req.encoded_length().max(256)];
    let n = req.encode(&mut buf);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(10) {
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
    // Poll one fragment at a time: `ControlResponsePoller::last_event`
    // only stores the most recent event, so a higher-limit poll under
    // bursty traffic (START/STOP/REPLICATE signals + OK responses
    // interleaved) would drop our match.
    let start = Instant::now();
    while start.elapsed() < timeout {
        let consumed = poller.poll(fs, 1);
        if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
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

/// Non-panicking variant: returns `None` on timeout. Used by polling
/// loops that expect transient timeouts (e.g. recording doesn't
/// exist yet during replication FSM startup).
fn await_response_opt(
    poller: &mut ControlResponsePoller,
    fs: &RusteronFragmentSource,
    cor_id: i64,
    timeout: Duration,
) -> Option<(ControlResponseCode, i64)> {
    let start = Instant::now();
    while start.elapsed() < timeout {
        let consumed = poller.poll(fs, 1);
        if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
            if r.correlation_id == cor_id {
                return Some((r.code, r.relevant_id));
            }
        }
        if consumed == 0 {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    None
}

fn pick_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Spawn the canonical Java `io.aeron.archive.Archive` attached to
/// the external driver at `aeron_dir`. Returns the Child handle.
fn spawn_java_archive(
    aeron_dir: &str,
    archive_dir: &str,
    control_channel: &str,
    response_channel: &str,
    delete_on_start: bool,
) -> Child {
    spawn_java_archive_with_replication(
        aeron_dir,
        archive_dir,
        control_channel,
        response_channel,
        delete_on_start,
        "aeron:udp?endpoint=localhost:0",
    )
}

fn spawn_java_archive_with_replication(
    aeron_dir: &str,
    archive_dir: &str,
    control_channel: &str,
    response_channel: &str,
    delete_on_start: bool,
    replication_channel: &str,
) -> Child {
    // Tee Java's stdout/stderr to a file in /tmp via the shell so
    // we can inspect Java-side errors after the test (Aeron archive
    // writes operational errors to System.err but they get
    // interleaved with our own logs when both inherit; a separate
    // file makes failures debuggable).
    let log_path = format!("{}/java-archive.log", aeron_dir);
    std::fs::create_dir_all(aeron_dir).ok();
    eprintln!("Java archive log → {}", log_path);
    let log_file = std::fs::File::create(&log_path).unwrap();
    let log_file_err = log_file.try_clone().unwrap();
    // Optional: prepend a shadow classpath dir (e.g. /tmp/java-shadow
    // with a patched io/aeron/archive/ReplicationSession.class that
    // logs state transitions to stderr) for R2J replication
    // debugging. Set AERON_ARCHIVE_JAVA_SHADOW=/path/to/dir to
    // enable.
    let shadow_cp = std::env::var("AERON_ARCHIVE_JAVA_SHADOW").ok();
    let classpath = match &shadow_cp {
        Some(d) => format!("{}:{}", d, AERON_ALL_JAR),
        None => AERON_ALL_JAR.to_string(),
    };
    let jvm_args = vec![
        "--add-opens=java.base/jdk.internal.misc=ALL-UNNAMED".to_string(),
        "--add-opens=java.base/java.util.zip=ALL-UNNAMED".to_string(),
        "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED".to_string(),
        "-cp".to_string(),
        classpath,
        format!("-Daeron.dir={}", aeron_dir),
        format!("-Daeron.archive.dir={}", archive_dir),
        format!("-Daeron.archive.control.channel={}", control_channel),
        "-Daeron.archive.control.stream.id=10".to_string(),
        format!(
            "-Daeron.archive.control.response.channel={}",
            response_channel
        ),
        "-Daeron.archive.control.response.stream.id=99".to_string(),
        format!("-Daeron.archive.dir.delete.on.start={}", delete_on_start),
        "-Daeron.archive.threading.mode=SHARED".to_string(),
        "-Daeron.archive.recording.events.enabled=false".to_string(),
        format!(
            "-Daeron.archive.replication.channel={}",
            replication_channel
        ),
        "-Daeron.archive.segment.file.length=67108864".to_string(),
        "io.aeron.archive.Archive".to_string(),
    ];
    Command::new("java")
        .args(&jvm_args)
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(log_file_err))
        .spawn()
        .expect("Java Archive")
}

/// Dump the Java archive's log file. Called from the test on
/// failure so the operator can see Aeron-internal stack traces /
/// validation errors that would otherwise be swallowed.
#[allow(dead_code)]
fn dump_java_log(aeron_dir: &str) {
    let path = format!("{}/java-archive.log", aeron_dir);
    eprintln!("\n--- Java archive log ({}) ---", path);
    match std::fs::read_to_string(&path) {
        Ok(s) => eprintln!("{}", s),
        Err(e) => eprintln!("(could not read: {})", e),
    }
}

fn wait_for_mark(aeron_dir: &str, label: &str, timeout: Duration) -> bool {
    let mark = format!("{}/archive-mark.dat", aeron_dir);
    let start = Instant::now();
    while start.elapsed() < timeout {
        if let Ok(m) = std::fs::metadata(&mark) {
            if m.len() >= MARK_HEADER_LEN {
                println!("{}: mark file ready", label);
                return true;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    false
}

/// Helper: Rust client connected to an archive. Encapsulates the
/// connect dance + correlation-id bookkeeping.
struct ArchiveClient {
    aeron: Aeron,
    cp: RusteronControlPublication,
    fs: RusteronFragmentSource,
    poller: ControlResponsePoller,
    cs_id: i64,
    next_cid: i64,
    #[allow(dead_code)]
    resp_stream_id: i32,
    #[allow(dead_code)]
    resp_channel: String,
}

impl ArchiveClient {
    fn connect(aeron_dir: &str, control_channel: &str, resp_channel: &str) -> Self {
        let actx = AeronContext::new().unwrap();
        actx.set_dir(&aeron_dir.to_string().into_c_string())
            .unwrap();
        let aeron = Aeron::new(&actx).unwrap();
        aeron.start().unwrap();
        let resp_stream_id = 99;
        let ctrl_poll = aeron
            .async_add_publication(&control_channel.to_string().into_c_string(), 10)
            .unwrap();
        let resp_poll = aeron
            .async_add_subscription(
                &resp_channel.to_string().into_c_string(),
                resp_stream_id,
                rusteron_client::Handlers::no_available_image_handler(),
                rusteron_client::Handlers::no_unavailable_image_handler(),
            )
            .unwrap();
        let s = Instant::now();
        let (mut control_pub, mut resp_sub) = (None, None);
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
            if control_pub.is_some() && resp_sub.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let control_pub = control_pub.expect("ctrl pub");
        let resp_sub = resp_sub.expect("resp sub");
        while !control_pub.is_connected() {
            std::thread::sleep(Duration::from_millis(5));
        }
        let cp = RusteronControlPublication::new(control_pub);
        let fs = RusteronFragmentSource::new(resp_sub);
        let mut poller = ControlResponsePoller::new();
        let cid = 1_i64;
        offer(
            &cp,
            &ConnectRequest {
                correlation_id: cid,
                response_stream_id: resp_stream_id,
                // Wire protocol semantic version, NOT the SBE schema
                // version. Java's archive enforces major==1.
                version: PROTOCOL_VERSION_1_12_0,
                response_channel: resp_channel.to_string(),
            },
            "connect",
        );
        let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(10));
        assert_eq!(code, ControlResponseCode::Ok, "connect rejected");
        ArchiveClient {
            aeron,
            cp,
            fs,
            poller,
            cs_id,
            next_cid: cid + 1,
            resp_stream_id,
            resp_channel: resp_channel.to_string(),
        }
    }

    fn next_cid(&mut self) -> i64 {
        let c = self.next_cid;
        self.next_cid += 1;
        c
    }
}

fn record_and_stop_via_rust(
    client: &mut ArchiveClient,
    aeron: &Aeron,
    data_channel: &str,
    data_stream: i32,
    target_msgs: usize,
) -> i64 {
    let cid = client.next_cid();
    offer(
        &client.cp,
        &StartRecordingRequest {
            control_session_id: client.cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
        "start_recording",
    );
    let (code, _) = await_response(&mut client.poller, &client.fs, cid, Duration::from_secs(10));
    assert_eq!(code, ControlResponseCode::Ok);

    let data_pub_poll = aeron
        .async_add_publication(&data_channel.to_string().into_c_string(), data_stream)
        .unwrap();
    let s = Instant::now();
    let mut data_pub = None;
    while s.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(p)) = data_pub_poll.poll() {
            data_pub = Some(p);
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let data_pub = data_pub.expect("data pub");
    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }

    let payload = vec![0xAAu8; 1024];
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

    // Wait for catch-up.
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(15) {
        let cid = client.next_cid();
        offer(
            &client.cp,
            &RecordingPositionRequest {
                control_session_id: client.cs_id,
                correlation_id: cid,
                recording_id: 0,
            },
            "recording_position",
        );
        let (code, pos) =
            await_response(&mut client.poller, &client.fs, cid, Duration::from_secs(2));
        if code == ControlResponseCode::Ok && pos >= pub_pos {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    let cid = client.next_cid();
    offer(
        &client.cp,
        &StopRecordingRequest {
            control_session_id: client.cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            channel: data_channel.into(),
        },
        "stop_recording",
    );
    let (code, _) = await_response(&mut client.poller, &client.fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    drop(data_pub);
    drop(data_pub_poll);
    pub_pos
}

fn run_java_producer(
    aeron_dir: &str,
    control_channel: &str,
    response_channel: &str,
    data_channel: &str,
    data_stream: i32,
    msg_count: usize,
) {
    let cp = format!("{}:{}", AERON_ALL_JAR, JAVA_TEST_CLASS_DIR);
    let out = Command::new("java")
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
        .arg(format!("-Dproducer.data.stream.id={}", data_stream))
        .arg(format!("-Dproducer.message.count={}", msg_count))
        .arg("-Dproducer.message.size=1024")
        .arg("JavaArchiveProducer")
        .output()
        .expect("java producer");
    println!("--- Java producer stdout ---");
    println!("{}", String::from_utf8_lossy(&out.stdout));
    println!("--- Java producer stderr ---");
    println!("{}", String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success(), "Java producer failed");
}

fn skips() -> bool {
    if !std::path::Path::new(AERON_ALL_JAR).exists() {
        eprintln!("SKIP: {} missing — build aeron-all first", AERON_ALL_JAR);
        return true;
    }
    false
}

/// Returns `(pub_pos, dst_stop_pos)` after a Rust src → Java dst
/// replication. `bound` controls the `stop_position` in the
/// `Replicate2` request: `None` = NULL_VALUE (replicate everything
/// the source currently has); `Some(N)` = stop at byte N.
fn run_r2j(target_msgs: usize, bound: Option<i64>) -> (i64, i64) {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-replr2j-{}", now);

    // Driver.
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

    // Rust src archive — uses its own mark file dir to avoid the
    // mark-file clash since both archives share the same aeron_dir.
    let src_archive_dir = format!("/tmp/aeron-archive-replr2j-{}-rust-arc", now);
    let src_control_port = pick_port();
    let src_control_channel = format!("aeron:udp?endpoint=localhost:{}", src_control_port);
    let src_replication_channel = format!("aeron:udp?endpoint=localhost:{}", pick_port());
    let src_mark_dir = format!("/tmp/aeron-archive-replr2j-{}-rust-mark", now);
    std::fs::create_dir_all(&src_mark_dir).unwrap();
    let mut src_archive = {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        Command::new(bin)
            .arg(format!("-Daeron.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.dir={}", src_archive_dir))
            .arg(format!("-Daeron.archive.mark.file.dir={}", src_mark_dir))
            .arg(format!(
                "-Daeron.archive.control.channel={}",
                src_control_channel
            ))
            .arg("-Daeron.archive.control.stream.id=10")
            .arg("-Daeron.archive.skip.embedded.driver=true")
            .arg("-Daeron.archive.segment.file.length=67108864")
            .arg("-Daeron.archive.recording.events.enabled=false")
            .arg("-Daeron.archive.threading.mode=DEDICATED")
            .arg(format!(
                "-Daeron.archive.replication.channel={}",
                src_replication_channel
            ))
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .env("RUST_LOG", "warn")
            .spawn()
            .expect("rust archive")
    };
    if !wait_for_mark(&src_mark_dir, "src(Rust)", Duration::from_secs(15)) {
        let _ = src_archive.kill();
        let _ = driver.kill();
        panic!("Rust src archive not ready");
    }

    // Java dst archive.
    let dst_archive_dir = format!("/tmp/aeron-archive-replr2j-{}-java-arc", now);
    let dst_control_port = pick_port();
    let dst_control_channel = format!("aeron:udp?endpoint=localhost:{}", dst_control_port);
    let dst_response_channel = format!("aeron:udp?endpoint=localhost:{}", pick_port());
    // Replication channel — DST opens a Subscription on this URI to
    // receive replicated data; SRC will replay TO this URI.
    // Using a real port (not :0 "auto") so the channel resolves to
    // a deterministic localhost:NNN at both ends — Aeron drivers
    // have stricter accounting for port-0 cross-process resolves.
    let dst_replication_port = pick_port();
    let dst_replication_channel = format!("aeron:udp?endpoint=localhost:{}", dst_replication_port);
    // Java archive doesn't expose mark.file.dir as a separate
    // setting; it uses archive_dir/archive-mark.dat. That's fine
    // because we use a different archive_dir.
    let mut dst_archive = spawn_java_archive_with_replication(
        &aeron_dir,
        &dst_archive_dir,
        &dst_control_channel,
        &dst_response_channel,
        true,
        &dst_replication_channel,
    );
    let dst_mark = format!("{}/archive-mark.dat", dst_archive_dir);
    let s = Instant::now();
    let mut dst_ready = false;
    while s.elapsed() < Duration::from_secs(25) {
        if let Ok(m) = std::fs::metadata(&dst_mark) {
            if m.len() >= MARK_HEADER_LEN {
                dst_ready = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if !dst_ready {
        let _ = dst_archive.kill();
        let _ = src_archive.kill();
        let _ = driver.kill();
        panic!("Java dst archive not ready");
    }
    println!("repl r2j: both archives ready");

    // ---- Record in src via a Rust client. ----
    let resp_a = "aeron:ipc?term-length=1m|alias=repl-resp-a";
    let mut client_src = ArchiveClient::connect(&aeron_dir, &src_control_channel, resp_a);
    let data_channel = "aeron:ipc?term-length=1m|alias=repl-r2j-data";
    let data_stream = 4400_i32;
    // Borrow `aeron` first (read-only field), then pass `client_src`
    // mutably — separate scopes keep the borrow checker happy.
    let src_aeron_clone = client_src.aeron.clone();
    let pub_pos = record_and_stop_via_rust(
        &mut client_src,
        &src_aeron_clone,
        data_channel,
        data_stream,
        target_msgs,
    );
    println!(
        "repl r2j: src recorded {} bytes (bound={:?})",
        pub_pos, bound
    );

    let catchup_target = bound.unwrap_or(pub_pos);

    // ---- Send Replicate2 to Java dst, pointing at Rust src. ----
    let resp_b = format!("aeron:udp?endpoint=localhost:{}", pick_port());
    let mut client_dst = ArchiveClient::connect(&aeron_dir, &dst_control_channel, &resp_b);
    let cor = client_dst.next_cid();
    offer(
        &client_dst.cp,
        &ReplicateRequest2 {
            control_session_id: client_dst.cs_id,
            correlation_id: cor,
            src_recording_id: 0,
            dst_recording_id: aeron_archive::error::NULL_VALUE,
            stop_position: bound.unwrap_or(aeron_archive::error::NULL_VALUE),
            channel_tag_id: aeron_archive::error::NULL_VALUE,
            subscription_tag_id: aeron_archive::error::NULL_VALUE,
            src_control_stream_id: 10,
            file_io_max_length: aeron_archive::error::NULL_VALUE as i32,
            replication_session_id: 0,
            src_control_channel: src_control_channel.clone(),
            live_destination: String::new(),
            replication_channel: String::new(),
            encoded_credentials: Vec::new(),
            src_response_channel: String::new(),
        },
        "Replicate2 to Java dst",
    );
    let (code, replication_id) = await_response(
        &mut client_dst.poller,
        &client_dst.fs,
        cor,
        Duration::from_secs(15),
    );
    assert_eq!(
        code,
        ControlResponseCode::Ok,
        "Java dst rejected Replicate2 from Rust src"
    );
    println!(
        "repl r2j: Java dst accepted replication_id={}",
        replication_id
    );

    // ---- Wait for Java dst to catch up. Java assigns its own
    //      recording_id 0 (this is the first recording in the
    //      dst's catalog). ----
    // The dst recording stops once Java's ReplicationSession finishes; at
    // that point RecordingPosition returns NULL_POSITION (-1) because the
    // recording session is gone, so we fall back to StopPosition (which
    // reads the catalog).
    let mut dst_pos: i64 = 0;
    let catchup = Instant::now();
    let null_position: i64 = -1;
    while catchup.elapsed() < Duration::from_secs(60) {
        let cid = client_dst.next_cid();
        offer(
            &client_dst.cp,
            &RecordingPositionRequest {
                control_session_id: client_dst.cs_id,
                correlation_id: cid,
                recording_id: 0,
            },
            "dst recording_position",
        );
        let (code, p) = match await_response_opt(
            &mut client_dst.poller,
            &client_dst.fs,
            cid,
            Duration::from_secs(5),
        ) {
            Some(r) => r,
            None => {
                std::thread::sleep(Duration::from_millis(500));
                continue;
            }
        };
        if code == ControlResponseCode::Ok {
            if p == null_position {
                let cid2 = client_dst.next_cid();
                offer(
                    &client_dst.cp,
                    &StopPositionRequest {
                        control_session_id: client_dst.cs_id,
                        correlation_id: cid2,
                        recording_id: 0,
                    },
                    "dst stop_position",
                );
                if let Some((code2, sp)) = await_response_opt(
                    &mut client_dst.poller,
                    &client_dst.fs,
                    cid2,
                    Duration::from_secs(5),
                ) {
                    if code2 == ControlResponseCode::Ok && sp != null_position {
                        dst_pos = sp;
                        if dst_pos >= catchup_target {
                            break;
                        }
                    }
                }
            } else {
                dst_pos = p;
                if dst_pos >= catchup_target {
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    println!(
        "repl r2j: catchup result pub={} dst={} target={}",
        pub_pos, dst_pos, catchup_target
    );
    if dst_pos < catchup_target {
        dump_java_log(&aeron_dir);
        panic!(
            "Java dst failed to catch up replicating from Rust src: dst={} target={}",
            dst_pos, catchup_target
        );
    }

    drop(client_src);
    drop(client_dst);
    let _ = dst_archive.kill();
    let _ = dst_archive.wait();
    let _ = src_archive.kill();
    let _ = src_archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&src_archive_dir);
    let _ = std::fs::remove_dir_all(&dst_archive_dir);
    let _ = std::fs::remove_dir_all(&src_mark_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
    (pub_pos, dst_pos)
}

#[test]
#[ignore = "spawns Java dst archive + Rust src archive; replicates Rust → Java"]
fn rust_src_replicates_to_java_dst() {
    if skips() {
        return;
    }
    let (pub_pos, dst_stop_pos) = run_r2j(512, None);
    assert!(
        dst_stop_pos >= pub_pos,
        "R2J unbounded: dst_stop_pos={} pub_pos={}",
        dst_stop_pos,
        pub_pos
    );
}

/// Rust src → Java dst with a bounded `stop_position`. Verifies
/// Java DST's `ReplicationSession.replicate()` honours the
/// `dstStopPosition` branch when driven against a Rust source's
/// replay publication: i.e. Java DST stops the replay + recording
/// at the requested byte rather than running to source end.
#[test]
#[ignore = "spawns Java dst archive + Rust src archive; bounded replication"]
fn rust_src_replicates_to_java_dst_bounded() {
    if skips() {
        return;
    }
    // Publish ~10 MiB; bound to ~4 MiB. The 1 MiB term length used by
    // record_and_stop_via_rust means the bound aligns on a term
    // boundary, giving Java's recording session a clean stop.
    let bound: i64 = 4 * 1024 * 1024;
    let target_msgs = 10 * 1024; // 10 MiB of 1 KiB messages
    let (pub_pos, dst_stop_pos) = run_r2j(target_msgs, Some(bound));
    assert!(
        dst_stop_pos >= bound,
        "R2J bounded: dst_stop_pos={} bound={} pub_pos={}",
        dst_stop_pos,
        bound,
        pub_pos
    );
    let one_term: i64 = 1024 * 1024;
    assert!(
        dst_stop_pos - bound < one_term,
        "R2J bounded overran: dst_stop_pos={} bound={} overran by {}",
        dst_stop_pos,
        bound,
        dst_stop_pos - bound
    );
    assert!(
        pub_pos >= bound,
        "R2J bounded sanity: published less than the bound (pub_pos={} bound={})",
        pub_pos,
        bound
    );
}

/// Returns `(producer_bytes_estimate, rust_dst_stop_pos)` after a
/// Java src → Rust dst replication. `bound` selects the
/// `stop_position` in `Replicate2`. `producer_msg_count` is the
/// 1 KiB-message count for `JavaArchiveProducer`.
fn run_j2r(producer_msg_count: usize, bound: Option<i64>) -> (i64, i64) {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-replj2r-{}", now);

    // Driver.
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

    // Java src archive.
    let src_archive_dir = format!("/tmp/aeron-archive-replj2r-{}-java-arc", now);
    let src_control_port = pick_port();
    let src_control_channel = format!("aeron:udp?endpoint=localhost:{}", src_control_port);
    let src_response_channel = format!("aeron:udp?endpoint=localhost:{}", pick_port());
    let mut src_archive = spawn_java_archive(
        &aeron_dir,
        &src_archive_dir,
        &src_control_channel,
        &src_response_channel,
        true,
    );
    let src_mark = format!("{}/archive-mark.dat", src_archive_dir);
    let s = Instant::now();
    let mut src_ready = false;
    while s.elapsed() < Duration::from_secs(25) {
        if let Ok(m) = std::fs::metadata(&src_mark) {
            if m.len() >= MARK_HEADER_LEN {
                src_ready = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if !src_ready {
        let _ = src_archive.kill();
        let _ = driver.kill();
        panic!("Java src archive not ready");
    }

    // Rust dst archive.
    let dst_archive_dir = format!("/tmp/aeron-archive-replj2r-{}-rust-arc", now);
    let dst_control_port = pick_port();
    let dst_control_channel = format!("aeron:udp?endpoint=localhost:{}", dst_control_port);
    let dst_replication_channel = format!("aeron:udp?endpoint=localhost:{}", pick_port());
    let dst_mark_dir = format!("/tmp/aeron-archive-replj2r-{}-rust-mark", now);
    std::fs::create_dir_all(&dst_mark_dir).unwrap();
    let mut dst_archive = {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        Command::new(bin)
            .arg(format!("-Daeron.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.dir={}", dst_archive_dir))
            .arg(format!("-Daeron.archive.mark.file.dir={}", dst_mark_dir))
            .arg(format!(
                "-Daeron.archive.control.channel={}",
                dst_control_channel
            ))
            .arg("-Daeron.archive.control.stream.id=10")
            .arg("-Daeron.archive.skip.embedded.driver=true")
            .arg("-Daeron.archive.segment.file.length=67108864")
            .arg("-Daeron.archive.recording.events.enabled=false")
            .arg("-Daeron.archive.threading.mode=DEDICATED")
            .arg(format!(
                "-Daeron.archive.replication.channel={}",
                dst_replication_channel
            ))
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .env("RUST_LOG", "warn")
            .spawn()
            .expect("rust archive")
    };
    if !wait_for_mark(&dst_mark_dir, "dst(Rust)", Duration::from_secs(15)) {
        let _ = dst_archive.kill();
        let _ = src_archive.kill();
        let _ = driver.kill();
        panic!("Rust dst archive not ready");
    }
    println!("repl j2r: both archives ready");

    // ---- Record into Java src via Java producer (uses Java client). ----
    // IPC channel — sidesteps the LOCAL+UDP spy complexity (Java's
    // archive subscribes via aeron-spy: on UDP and the publisher
    // needs ssc=true to count the spy as connected). IPC subs work
    // directly.
    let data_channel = "aeron:ipc?term-length=1m|alias=repl-j2r-data".to_string();
    let data_stream = 4500_i32;
    run_java_producer(
        &aeron_dir,
        &src_control_channel,
        &src_response_channel,
        &data_channel,
        data_stream,
        producer_msg_count,
    );

    // ---- Tell Rust dst to replicate from Java src. ----
    let resp_b = format!("aeron:udp?endpoint=localhost:{}", pick_port());
    let mut client_dst = ArchiveClient::connect(&aeron_dir, &dst_control_channel, &resp_b);
    let cor = client_dst.next_cid();
    offer(
        &client_dst.cp,
        &ReplicateRequest2 {
            control_session_id: client_dst.cs_id,
            correlation_id: cor,
            src_recording_id: 0,
            dst_recording_id: aeron_archive::error::NULL_VALUE,
            stop_position: bound.unwrap_or(aeron_archive::error::NULL_VALUE),
            channel_tag_id: aeron_archive::error::NULL_VALUE,
            subscription_tag_id: aeron_archive::error::NULL_VALUE,
            src_control_stream_id: 10,
            file_io_max_length: aeron_archive::error::NULL_VALUE as i32,
            replication_session_id: 0,
            src_control_channel: src_control_channel.clone(),
            live_destination: String::new(),
            replication_channel: String::new(),
            encoded_credentials: Vec::new(),
            src_response_channel: String::new(),
        },
        "Replicate2 to Rust dst",
    );
    let (code, replication_id) = await_response(
        &mut client_dst.poller,
        &client_dst.fs,
        cor,
        Duration::from_secs(15),
    );
    assert_eq!(
        code,
        ControlResponseCode::Ok,
        "Rust dst rejected Replicate2 from Java src"
    );
    println!(
        "repl j2r: Rust dst accepted replication_id={}",
        replication_id
    );

    // Each 1 KiB message becomes a frame with header overhead, so the
    // recorded position exceeds payload bytes. The unbounded target is
    // (msg_count × 1024) + slack; the bounded target is the user
    // bound. We also fall back to the catalog's StopPosition once
    // RecordingPosition returns -1 (recording session closed after
    // a bounded replication finishes).
    let null_position: i64 = -1;
    let catchup_target: i64 = bound.unwrap_or((producer_msg_count as i64) * 1024);
    let mut dst_pos: i64 = 0;
    let catchup = Instant::now();
    while catchup.elapsed() < Duration::from_secs(60) {
        let cid = client_dst.next_cid();
        offer(
            &client_dst.cp,
            &RecordingPositionRequest {
                control_session_id: client_dst.cs_id,
                correlation_id: cid,
                recording_id: 0,
            },
            "dst recording_position",
        );
        let (code, p) = match await_response_opt(
            &mut client_dst.poller,
            &client_dst.fs,
            cid,
            Duration::from_secs(5),
        ) {
            Some(r) => r,
            None => {
                std::thread::sleep(Duration::from_millis(500));
                continue;
            }
        };
        if code == ControlResponseCode::Ok {
            if p == null_position {
                // Bounded replication ended; consult catalog.
                let cid2 = client_dst.next_cid();
                offer(
                    &client_dst.cp,
                    &StopPositionRequest {
                        control_session_id: client_dst.cs_id,
                        correlation_id: cid2,
                        recording_id: 0,
                    },
                    "dst stop_position",
                );
                if let Some((code2, sp)) = await_response_opt(
                    &mut client_dst.poller,
                    &client_dst.fs,
                    cid2,
                    Duration::from_secs(5),
                ) {
                    if code2 == ControlResponseCode::Ok && sp != null_position {
                        dst_pos = sp;
                        if dst_pos >= catchup_target {
                            break;
                        }
                    }
                }
            } else {
                dst_pos = p;
                if dst_pos >= catchup_target {
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    println!(
        "repl j2r: catchup result dst_pos={} target={} bound={:?}",
        dst_pos, catchup_target, bound
    );

    drop(client_dst);
    let _ = dst_archive.kill();
    let _ = dst_archive.wait();
    let _ = src_archive.kill();
    let _ = src_archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&dst_archive_dir);
    let _ = std::fs::remove_dir_all(&src_archive_dir);
    let _ = std::fs::remove_dir_all(&dst_mark_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
    (catchup_target, dst_pos)
}

#[test]
#[ignore = "spawns Java src archive + Rust dst archive; replicates Java → Rust"]
fn java_src_replicates_to_rust_dst() {
    if skips() {
        return;
    }
    let producer_class = format!("{}/JavaArchiveProducer.class", JAVA_TEST_CLASS_DIR);
    if !std::path::Path::new(&producer_class).exists() {
        eprintln!(
            "SKIP: JavaArchiveProducer.class missing — compile first \
             (`javac -cp {} {}/JavaArchiveProducer.java`)",
            AERON_ALL_JAR, JAVA_TEST_CLASS_DIR
        );
        return;
    }
    let (target, dst_pos) = run_j2r(512, None);
    assert!(
        dst_pos >= target,
        "J2R unbounded: dst_pos={} target={}",
        dst_pos,
        target
    );
}

/// Java src → Rust dst with a bounded `stop_position`. Exercises
/// Rust DST's bounded-replay-length code: Rust DST must send a
/// `ReplayRequest` to Java SRC asking for `length = stop_position`
/// rather than `i64::MAX`, otherwise Java SRC replays past the
/// bound and the Rust recording subscription overshoots.
#[test]
#[ignore = "spawns Java src archive + Rust dst archive; bounded replication"]
fn java_src_replicates_to_rust_dst_bounded() {
    if skips() {
        return;
    }
    let producer_class = format!("{}/JavaArchiveProducer.class", JAVA_TEST_CLASS_DIR);
    if !std::path::Path::new(&producer_class).exists() {
        eprintln!(
            "SKIP: JavaArchiveProducer.class missing — compile first \
             (`javac -cp {} {}/JavaArchiveProducer.java`)",
            AERON_ALL_JAR, JAVA_TEST_CLASS_DIR
        );
        return;
    }
    // Publish ~10 MiB through Java producer; bound replication at
    // ~4 MiB. The 1 MiB term length keeps frame alignment clean.
    let bound: i64 = 4 * 1024 * 1024;
    let producer_msgs = 10 * 1024; // 10 MiB
    let (_target, dst_pos) = run_j2r(producer_msgs, Some(bound));
    assert!(
        dst_pos >= bound,
        "J2R bounded: dst_pos={} bound={}",
        dst_pos,
        bound
    );
    let one_term: i64 = 1024 * 1024;
    assert!(
        dst_pos - bound < one_term,
        "J2R bounded overran: dst_pos={} bound={} overran by {}",
        dst_pos,
        bound,
        dst_pos - bound
    );
}
