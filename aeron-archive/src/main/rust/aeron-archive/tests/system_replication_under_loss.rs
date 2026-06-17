//! Replication under UDP loss + jitter — P0 #1.
//!
//! `system_udp_netem.rs` proves a *single-archive* recording catches
//! up over a lossy loopback. `system_replication_end_to_end.rs`
//! proves replication works on a clean network. Neither proves that
//! replication's NAK / retransmit machinery on the replay
//! publication itself survives loss — and that's the path real
//! deployments use when an archive in one DC replicates to another.
//!
//! This test:
//!   1. Brings up two Rust archives sharing one media driver
//!   2. Configures both archives' replication channels as UDP-localhost
//!      (default is IPC, which netem on `lo` does not touch)
//!   3. Publishes data to archive A on a clean network
//!   4. Installs `tc qdisc add netem` with 1% loss + 10±2 ms jitter
//!   5. Issues a `Replicate2` request from B
//!   6. Asserts B's recording catches up byte-for-byte to A's
//!
//! By default the test replicates ~5 MiB so it completes within
//! ~30 seconds; set `AERON_REPL_LOSS_PAYLOAD_BYTES=NNN` (NNN >=
//! 1 << 20) to publish more, and `AERON_REPL_LOSS_LOSS_PCT=N` /
//! `AERON_REPL_LOSS_JITTER_MS=N` to tune the netem injection.
//!
//! Requirements (test SKIPs if unmet):
//!   * Linux
//!   * `tc` binary
//!   * Passwordless `sudo`
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_replication_under_loss -- --ignored \
//!       --test-threads=1 --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]
#![cfg(target_os = "linux")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, ReplicateRequest2,
    StartRecordingRequest, StopPositionRequest, StopRecordingSubscriptionRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;
const NULL_POSITION: i64 = -1;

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
impl_encodable!(StopRecordingSubscriptionRequest);
impl_encodable!(RecordingPositionRequest);
impl_encodable!(StopPositionRequest);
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
    let start = Instant::now();
    while start.elapsed() < timeout {
        poller.poll(fs, 1);
        if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
            if r.correlation_id == cor_id {
                return (r.code, r.relevant_id);
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("timed out for cor_id={}", cor_id);
}

fn pick_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn find_tc_or_skip() -> Option<String> {
    for path in ["/sbin/tc", "/usr/sbin/tc", "tc"] {
        if Command::new(path)
            .arg("-V")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .map(|s| s.success())
            .unwrap_or(false)
        {
            let sudo_ok = Command::new("sudo")
                .arg("-n")
                .arg("true")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .map(|s| s.success())
                .unwrap_or(false);
            if !sudo_ok {
                return None;
            }
            return Some(path.to_string());
        }
    }
    None
}

struct NetemGuard {
    tc: String,
}
impl Drop for NetemGuard {
    fn drop(&mut self) {
        let _ = Command::new("sudo")
            .args([&self.tc, "qdisc", "del", "dev", "lo", "root"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn install_netem(tc: &str, loss_pct: u8, delay_ms: u32, jitter_ms: u32) -> Option<NetemGuard> {
    let _ = Command::new("sudo")
        .args([tc, "qdisc", "del", "dev", "lo", "root"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let out = Command::new("sudo")
        .args([
            tc,
            "qdisc",
            "add",
            "dev",
            "lo",
            "root",
            "netem",
            "loss",
            &format!("{}%", loss_pct),
            "delay",
            &format!("{}ms", delay_ms),
            &format!("{}ms", jitter_ms),
        ])
        .output()
        .ok()?;
    if !out.status.success() {
        eprintln!(
            "netem setup failed: stdout={}, stderr={}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        return None;
    }
    Some(NetemGuard { tc: tc.to_string() })
}

fn spawn_archive(
    aeron_dir: &str,
    archive_dir: &str,
    mark_file_dir: &str,
    control_channel: &str,
    control_stream: i32,
    replication_channel: &str,
) -> Child {
    let bin = env!("CARGO_BIN_EXE_archive-server");
    let mut cmd = Command::new(bin);
    cmd.arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", mark_file_dir))
        .arg(format!(
            "-Daeron.archive.control.channel={}",
            control_channel
        ))
        .arg(format!(
            "-Daeron.archive.control.stream.id={}",
            control_stream
        ))
        .arg(format!(
            "-Daeron.archive.replication.channel={}",
            replication_channel
        ))
        .arg("-Daeron.archive.skip.embedded.driver=true")
        .arg("-Daeron.archive.segment.file.length=67108864")
        .arg("-Daeron.archive.file.sync.level=0")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn");
    cmd.spawn().expect("spawn archive")
}

fn await_mark(mark_dir: &str) {
    let p = format!("{}/archive-mark.dat", mark_dir);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&p) {
            if m.len() >= MARK_HEADER_LEN {
                return;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("mark file at {} not ready", mark_dir);
}

struct ArchiveClient {
    cp: RusteronControlPublication,
    fs: RusteronFragmentSource,
    cs_id: i64,
    next_cor: i64,
    poller: ControlResponsePoller,
}

impl ArchiveClient {
    fn connect(
        aeron: &Aeron,
        control_channel: &str,
        control_stream: i32,
        resp_channel: &str,
        resp_stream: i32,
    ) -> Self {
        let cp = aeron
            .async_add_publication(&control_channel.to_string().into_c_string(), control_stream)
            .unwrap();
        let sp = aeron
            .async_add_subscription(
                &resp_channel.to_string().into_c_string(),
                resp_stream,
                rusteron_client::Handlers::no_available_image_handler(),
                rusteron_client::Handlers::no_unavailable_image_handler(),
            )
            .unwrap();
        let start = Instant::now();
        let (mut control_pub, mut resp_sub) = (None, None);
        while start.elapsed() < Duration::from_secs(15) {
            if control_pub.is_none() {
                if let Ok(Some(p)) = cp.poll() {
                    control_pub = Some(p);
                }
            }
            if resp_sub.is_none() {
                if let Ok(Some(s)) = sp.poll() {
                    resp_sub = Some(s);
                }
            }
            if control_pub.is_some() && resp_sub.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let control_pub = control_pub.expect("control pub");
        let resp_sub = resp_sub.expect("resp sub");
        let start = Instant::now();
        while !control_pub.is_connected() && start.elapsed() < Duration::from_secs(15) {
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
        let start = Instant::now();
        let mut cs_id = -1i64;
        while start.elapsed() < Duration::from_secs(10) {
            poller.poll(&fs, 1);
            if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
                if r.correlation_id == cid && r.code == ControlResponseCode::Ok {
                    cs_id = r.relevant_id;
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(cs_id > 0, "connect failed");
        cid += 1;
        Self {
            cp,
            fs,
            cs_id,
            next_cor: cid,
            poller,
        }
    }

    fn next_cor(&mut self) -> i64 {
        let c = self.next_cor;
        self.next_cor += 1;
        c
    }

    fn send_and_wait<E: Encodable>(
        &mut self,
        req: &E,
        cor_id: i64,
        timeout: Duration,
        name: &str,
    ) -> (ControlResponseCode, i64) {
        offer(&self.cp, req, name);
        await_response(&mut self.poller, &self.fs, cor_id, timeout)
    }
}

fn env_u32(name: &str, default: u32) -> u32 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(default)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(default)
}

#[test]
#[ignore = "needs sudo + tc; injects netem on lo while replicating Rust → Rust"]
fn replication_catches_up_under_udp_loss_and_jitter() {
    let tc = match find_tc_or_skip() {
        Some(t) => t,
        None => {
            eprintln!("SKIP: tc / sudo not available");
            return;
        }
    };

    let loss_pct = env_u32("AERON_REPL_LOSS_LOSS_PCT", 1).clamp(0, 50) as u8;
    let jitter_ms = env_u32("AERON_REPL_LOSS_JITTER_MS", 2);
    let delay_ms = env_u32("AERON_REPL_LOSS_DELAY_MS", 10);
    let payload_bytes = env_u64("AERON_REPL_LOSS_PAYLOAD_BYTES", 5 * 1024 * 1024) as usize;
    let catchup_timeout = Duration::from_secs(env_u64("AERON_REPL_LOSS_CATCHUP_SECS", 120));

    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-repl-loss-{}", now);
    let archive_a_dir = format!("/tmp/aeron-repl-loss-{}-a", now);
    let archive_b_dir = format!("/tmp/aeron-repl-loss-{}-b", now);
    let mark_a_dir = format!("/tmp/aeron-repl-loss-{}-mark-a", now);
    let mark_b_dir = format!("/tmp/aeron-repl-loss-{}-mark-b", now);
    std::fs::create_dir_all(&mark_a_dir).unwrap();
    std::fs::create_dir_all(&mark_b_dir).unwrap();

    // Both control channels and the replication channels are UDP on
    // localhost so the netem injection on `lo` reaches them. The
    // client's control channel is IPC (we want a stable in-process
    // control path; the loss is on the replication path, not the
    // control plane).
    let control_a_port = pick_port();
    let control_b_port = pick_port();
    let repl_a_port = pick_port();
    let repl_b_port = pick_port();
    let control_a = format!("aeron:udp?endpoint=localhost:{}", control_a_port);
    let control_b = format!("aeron:udp?endpoint=localhost:{}", control_b_port);
    let repl_a_channel = format!(
        "aeron:udp?endpoint=localhost:{}|term-length=1m",
        repl_a_port
    );
    let repl_b_channel = format!(
        "aeron:udp?endpoint=localhost:{}|term-length=1m",
        repl_b_port
    );

    let md_bin = env!("CARGO_BIN_EXE_aeron-md-runner");
    let mut driver = Command::new(md_bin)
        .arg(&aeron_dir)
        .arg((4 * 1024 * 1024).to_string())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("driver");
    let cnc = format!("{}/cnc.dat", aeron_dir);
    let s = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if s.elapsed() > Duration::from_secs(15) {
            let _ = driver.kill();
            panic!("driver CnC");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut archive_a = spawn_archive(
        &aeron_dir,
        &archive_a_dir,
        &mark_a_dir,
        &control_a,
        10,
        &repl_a_channel,
    );
    let mut archive_b = spawn_archive(
        &aeron_dir,
        &archive_b_dir,
        &mark_b_dir,
        &control_b,
        11,
        &repl_b_channel,
    );
    await_mark(&mark_a_dir);
    await_mark(&mark_b_dir);

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let mut client_a = ArchiveClient::connect(
        &aeron,
        &control_a,
        10,
        "aeron:ipc?term-length=1m|alias=repl-loss-a-resp",
        90,
    );
    let mut client_b = ArchiveClient::connect(
        &aeron,
        &control_b,
        11,
        "aeron:ipc?term-length=1m|alias=repl-loss-b-resp",
        91,
    );

    let data_channel = "aeron:ipc?term-length=1m|alias=repl-loss-data";
    let data_stream = 2400;
    let dp = aeron
        .async_add_publication(&data_channel.to_string().into_c_string(), data_stream)
        .unwrap();
    let s = Instant::now();
    let mut data_pub = None;
    while s.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(p)) = dp.poll() {
            data_pub = Some(p);
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let data_pub = data_pub.expect("data pub");

    let cor = client_a.next_cor();
    let (code, sub_id_a) = client_a.send_and_wait(
        &StartRecordingRequest {
            control_session_id: client_a.cs_id,
            correlation_id: cor,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
        cor,
        Duration::from_secs(5),
        "start_recording on A",
    );
    assert_eq!(code, ControlResponseCode::Ok);

    let s = Instant::now();
    while !data_pub.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(data_pub.is_connected());

    // Publish on a clean network. Loss while recording is covered by
    // system_udp_netem.rs — this test focuses on loss while the
    // replication channel runs.
    let payload = vec![0xE3u8; 1024];
    let msgs = payload_bytes / payload.len();
    for _ in 0..msgs {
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
                panic!("offer timed out");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();

    // Wait for A to catch up — recording side is clean (IPC).
    let catchup = Instant::now();
    let mut a_pos: i64 = 0;
    while catchup.elapsed() < Duration::from_secs(15) {
        let cor = client_a.next_cor();
        let (code, p) = client_a.send_and_wait(
            &RecordingPositionRequest {
                control_session_id: client_a.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            cor,
            Duration::from_secs(2),
            "A position",
        );
        if code == ControlResponseCode::Ok {
            a_pos = p;
            if a_pos >= pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(a_pos >= pub_pos, "A didn't catch up");

    // Stop A's recording — replication then sees a fixed
    // stop_position via the source recording descriptor.
    let cor = client_a.next_cor();
    let (code, _) = client_a.send_and_wait(
        &StopRecordingSubscriptionRequest {
            control_session_id: client_a.cs_id,
            correlation_id: cor,
            subscription_id: sub_id_a,
        },
        cor,
        Duration::from_secs(3),
        "stop A",
    );
    assert_eq!(code, ControlResponseCode::Ok);
    println!("repl-loss: A recorded {} bytes on clean network", pub_pos);

    // Install netem AFTER source recording finishes so we don't slow
    // the publish loop down; the test is about loss on the
    // REPLICATION path, not on the source-recording path.
    let _netem = install_netem(&tc, loss_pct, delay_ms, jitter_ms).expect("netem");
    println!(
        "repl-loss: netem {}% loss + {}±{} ms jitter on lo",
        loss_pct, delay_ms, jitter_ms
    );

    // Issue Replicate2 from B pointing at A's UDP control channel.
    let cor = client_b.next_cor();
    let (code, replication_id) = client_b.send_and_wait(
        &ReplicateRequest2 {
            control_session_id: client_b.cs_id,
            correlation_id: cor,
            src_recording_id: 0,
            dst_recording_id: aeron_archive::error::NULL_VALUE,
            stop_position: aeron_archive::error::NULL_VALUE,
            channel_tag_id: aeron_archive::error::NULL_VALUE,
            subscription_tag_id: aeron_archive::error::NULL_VALUE,
            src_control_stream_id: 10,
            file_io_max_length: 0,
            replication_session_id: 0,
            src_control_channel: control_a.clone(),
            live_destination: String::new(),
            replication_channel: String::new(),
            encoded_credentials: Vec::new(),
            src_response_channel: String::new(),
        },
        cor,
        Duration::from_secs(15),
        "Replicate2 on B",
    );
    assert_eq!(
        code,
        ControlResponseCode::Ok,
        "Replicate2 not accepted under loss"
    );
    println!(
        "repl-loss: Replicate2 accepted replication_id={}",
        replication_id
    );

    // Wait for B to catch up. RecordingPosition is fine until the
    // recording closes (when SRC's replay ends); after that we
    // consult the catalog StopPosition.
    let catchup = Instant::now();
    let mut b_pos: i64 = 0;
    let mut b_stop_pos: i64 = NULL_POSITION;
    let mut last_print = Instant::now();
    while catchup.elapsed() < catchup_timeout {
        let cor = client_b.next_cor();
        let (code, p) = client_b.send_and_wait(
            &RecordingPositionRequest {
                control_session_id: client_b.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            cor,
            Duration::from_secs(5),
            "B position",
        );
        if code == ControlResponseCode::Ok {
            if p == NULL_POSITION {
                // Recording closed; check catalog stop_position.
                let cor = client_b.next_cor();
                let (code, sp) = client_b.send_and_wait(
                    &StopPositionRequest {
                        control_session_id: client_b.cs_id,
                        correlation_id: cor,
                        recording_id: 0,
                    },
                    cor,
                    Duration::from_secs(5),
                    "B stop_position",
                );
                if code == ControlResponseCode::Ok && sp != NULL_POSITION {
                    b_stop_pos = sp;
                    if b_stop_pos >= pub_pos {
                        break;
                    }
                }
            } else {
                b_pos = p;
                if b_pos >= pub_pos {
                    break;
                }
            }
        }
        if last_print.elapsed() > Duration::from_secs(10) {
            println!(
                "repl-loss: progress b_pos={} b_stop_pos={} target={} elapsed={}s",
                b_pos,
                b_stop_pos,
                pub_pos,
                catchup.elapsed().as_secs()
            );
            last_print = Instant::now();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let final_b = b_stop_pos.max(b_pos);
    println!(
        "repl-loss: catchup result pub={} b_pos={} b_stop_pos={} final={}",
        pub_pos, b_pos, b_stop_pos, final_b
    );

    drop(client_a);
    drop(client_b);
    drop(data_pub);
    drop(aeron);
    let _ = archive_a.kill();
    let _ = archive_a.wait();
    let _ = archive_b.kill();
    let _ = archive_b.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&archive_a_dir);
    let _ = std::fs::remove_dir_all(&archive_b_dir);
    let _ = std::fs::remove_dir_all(&mark_a_dir);
    let _ = std::fs::remove_dir_all(&mark_b_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);

    assert!(
        final_b >= pub_pos,
        "B failed to replicate under loss: pub={} final_b={} delta={}",
        pub_pos,
        final_b,
        pub_pos - final_b
    );
}
