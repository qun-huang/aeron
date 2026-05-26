//! UDP loss-and-jitter system test. The existing
//! `system_udp_throughput.rs` runs the archive on a clean loopback —
//! Aeron's NAK / retransmit machinery is mostly idle there. This
//! test injects 1% packet loss + 10 ms delay (with 2 ms jitter) on
//! the `lo` interface via Linux `tc qdisc add netem ...` and proves
//! the archive's RecordingPosition still catches up to the
//! publisher's position before timing out.
//!
//! Why this matters: production deployments use real networks. NAK
//! storms, occasional drops, and reorders are normal. The 2-hour
//! soak on clean loopback proves nothing about that.
//!
//! Requirements (test SKIPs if not met):
//!   * Linux only
//!   * `tc` binary on PATH or at `/sbin/tc`
//!   * Passwordless `sudo` (CAP_NET_ADMIN — the test needs to set
//!     up + tear down the qdisc on `lo`)
//!   * Nothing else competing for `lo`'s root qdisc
//!
//! WARNING: this test changes the kernel's `lo` qdisc for the
//! duration of the run. It cleans up in a Drop guard, but a SIGKILL
//! of the test binary will leave the qdisc in place. Run with
//! `--test-threads=1` so concurrent tests don't observe the
//! injected loss.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_udp_netem -- --ignored --test-threads=1 --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]
#![cfg(target_os = "linux")]

use std::process::{Command, Stdio};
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

/// Try to find a usable `tc` binary. Returns its absolute path. The
/// test SKIPs (returns `None`) if `tc` isn't installed or if
/// passwordless `sudo` isn't available — there's no point pretending
/// the test ran when we can't actually inject the loss.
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
            // Probe sudo too — adding/removing a qdisc needs root.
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

/// RAII: ensures `tc qdisc del dev lo root` runs even on panic.
/// Without this a test failure leaves the kernel applying packet
/// loss to every loopback connection on the box — every subsequent
/// system test would see weird behaviour.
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
    // Best-effort cleanup of any existing root qdisc on lo (might
    // be a leftover from a previous crashed test). The "no qdisc"
    // case returns nonzero — ignore.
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

#[test]
#[ignore = "needs sudo + tc; injects 1% loss + 10±2 ms jitter on lo for the duration"]
fn archive_catches_up_under_udp_loss() {
    let tc = match find_tc_or_skip() {
        Some(t) => t,
        None => {
            eprintln!("SKIP: tc / sudo not available");
            return;
        }
    };

    let now = Aeron::epoch_clock();
    let control_port = pick_port();
    let data_port = pick_port();
    let resp_port = pick_port();

    let aeron_dir = format!("/tmp/aeron-archive-netem-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-netem-{}-arc", now);
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", control_port);
    // Use a generous term length: with 1% loss + retransmits the
    // publication backs up briefly. spies-simulate-connection is
    // OFF — we want a real network sub at the archive, not a spy.
    let data_channel = format!("aeron:udp?endpoint=localhost:{}|term-length=1m", data_port);
    let resp_channel = format!("aeron:udp?endpoint=localhost:{}", resp_port);

    // 1. Driver
    let md_bin = env!("CARGO_BIN_EXE_aeron-md-runner");
    let mut driver_child = Command::new(md_bin)
        .arg(&aeron_dir)
        .arg((1024 * 1024).to_string())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("spawn driver");

    let cnc = format!("{}/cnc.dat", aeron_dir);
    let start = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if start.elapsed() > Duration::from_secs(10) {
            let _ = driver_child.kill();
            panic!("driver CnC not ready");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // 2. archive-server (external driver)
    let archive_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut archive_child = Command::new(archive_bin)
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
        .expect("spawn archive");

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
    assert!(attached, "archive not ready");

    // 3. Connect a client and request recording BEFORE installing
    //    netem — the connect handshake on a lossy network is very
    //    slow and would just time out. The data publication will
    //    suffer the loss; the control plane just needs to get
    //    going.
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();
    let data_stream = 2901;
    let resp_stream = 99;
    let ctrl_poll = aeron
        .async_add_publication(&control_channel.clone().into_c_string(), 10)
        .unwrap();
    let resp_poll = aeron
        .async_add_subscription(
            &resp_channel.clone().into_c_string(),
            resp_stream,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let data_pub_poll = aeron
        .async_add_publication(&data_channel.clone().into_c_string(), data_stream)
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
            response_stream_id: resp_stream,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: resp_channel.clone(),
        },
        "connect",
    );
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(10));
    assert_eq!(code, ControlResponseCode::Ok);

    cid += 1;
    // REMOTE: data flows over the network to the archive (the
    // whole point of this test is to subject that path to loss).
    offer(
        &cp,
        &StartRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            source_location: SourceLocation::Remote,
            channel: data_channel.clone(),
        },
        "start_recording",
    );
    let (code, _) = await_response(&mut poller, &fs, cid, Duration::from_secs(10));
    assert_eq!(code, ControlResponseCode::Ok);

    // Wait for data_pub to connect to the archive's network sub
    // (still on a clean network — netem isn't on yet).
    let s = Instant::now();
    while !data_pub.is_connected() && s.elapsed() < Duration::from_secs(15) {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        data_pub.is_connected(),
        "data publication never connected to archive sub"
    );
    println!("netem: warm-up connection established");

    // 4. Install netem and start publishing through the loss
    let _netem = install_netem(&tc, 1, 10, 2).expect("install netem on lo");
    println!("netem: 1% loss + 10±2 ms jitter installed on lo");

    let payload_size = 1024;
    let target_msgs = 4096;
    let payload = vec![0xC1u8; payload_size];
    let mut sent = 0u64;
    let publish_start = Instant::now();
    for _ in 0..target_msgs {
        let s = Instant::now();
        loop {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                sent += 1;
                break;
            }
            if s.elapsed() > Duration::from_secs(15) {
                panic!(
                    "offer timed out under loss (msg {}/{})",
                    sent + 1,
                    target_msgs
                );
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();
    let publish_secs = publish_start.elapsed().as_secs_f64();
    println!(
        "netem: published {} msgs ({} bytes) in {:.1}s ({:.2} MiB/s)",
        sent,
        pub_pos,
        publish_secs,
        (pub_pos as f64) / publish_secs / 1_048_576.0
    );

    // 5. Wait for archive catch-up. Give it a generous deadline —
    //    under 1% loss with retransmits, the recording may lag the
    //    publication by a couple of seconds.
    let mut last_pos: i64 = 0;
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(30) {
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
        if code == ControlResponseCode::Ok {
            last_pos = pos;
            if last_pos >= pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    println!(
        "netem: catchup result pub_pos={} archive_pos={} (delta={})",
        pub_pos,
        last_pos,
        pub_pos - last_pos
    );
    assert!(
        last_pos >= pub_pos,
        "archive failed to catch up under loss: pub={} got={} (delta={})",
        pub_pos,
        last_pos,
        pub_pos - last_pos
    );

    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    let _ = archive_child.kill();
    let _ = archive_child.wait();
    let _ = driver_child.kill();
    let _ = driver_child.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
    // _netem drops here → tc qdisc del runs.
}
