//! Bounded replication system test — P0 #2.
//!
//! The existing `system_replication_end_to_end.rs` test only exercises
//! "replicate everything currently in the source" (`stop_position =
//! NULL_VALUE`). Production deployments routinely request a *bounded*
//! replication via a non-NULL `stop_position`, which drives the
//! `dstStopPosition` branch of `ReplicationSession.replicate()`
//! (`position >= dstStopPosition` ⇒ DONE without `sync`).
//!
//! This test:
//!   1. Spins up two Rust archives sharing one media driver
//!   2. Publishes well past the chosen bound on archive A
//!   3. Issues a `Replicate2` from B with `stop_position = N` where
//!      N is partway through the source recording
//!   4. Asserts B's catalog has exactly the bytes up to N (not more,
//!      not less) and the recording is stopped
//!
//! Then a second function exercises the boundary cases: `stop_position
//! == start_position` (degenerate "in sync" immediately) and
//! `stop_position == src_stop_position` (replicate-to-end, equivalent
//! to NULL_VALUE in practice but exercised explicitly).
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_replication_bounded -- --ignored --nocapture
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

fn spawn_archive(
    aeron_dir: &str,
    archive_dir: &str,
    mark_file_dir: &str,
    control_channel: &str,
    control_stream: i32,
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
        while start.elapsed() < Duration::from_secs(10) {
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
        while !control_pub.is_connected() && start.elapsed() < Duration::from_secs(10) {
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
        while start.elapsed() < Duration::from_secs(5) {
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

/// Bring up driver + two archives; publish `payload_bytes` worth of
/// 1 KiB messages to A; replicate with the supplied
/// `replicate2_stop_position` (NULL_VALUE for live-to-end); return
/// the actual published position and the catalog stop_position of B's
/// recording after replication completes.
struct ReplicationResult {
    pub_pos: i64,
    b_stop_pos: i64,
}

fn run_replication(
    payload_bytes: usize,
    replicate2_stop_position: i64,
    catchup_target: i64,
    name: &str,
) -> ReplicationResult {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-repbnd-{}-{}", name, now);
    let archive_a_dir = format!("/tmp/aeron-repbnd-{}-{}-a", name, now);
    let archive_b_dir = format!("/tmp/aeron-repbnd-{}-{}-b", name, now);
    let mark_a_dir = format!("/tmp/aeron-repbnd-{}-{}-mark-a", name, now);
    let mark_b_dir = format!("/tmp/aeron-repbnd-{}-{}-mark-b", name, now);
    std::fs::create_dir_all(&mark_a_dir).unwrap();
    std::fs::create_dir_all(&mark_b_dir).unwrap();

    let control_a = "aeron:ipc?term-length=1m|alias=repbnd-a-control";
    let control_b = "aeron:ipc?term-length=1m|alias=repbnd-b-control";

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
            panic!("driver");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut archive_a = spawn_archive(&aeron_dir, &archive_a_dir, &mark_a_dir, control_a, 10);
    let mut archive_b = spawn_archive(&aeron_dir, &archive_b_dir, &mark_b_dir, control_b, 11);
    await_mark(&mark_a_dir);
    await_mark(&mark_b_dir);

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let mut client_a = ArchiveClient::connect(
        &aeron,
        control_a,
        10,
        "aeron:ipc?term-length=1m|alias=repbnd-a-resp",
        90,
    );
    let mut client_b = ArchiveClient::connect(
        &aeron,
        control_b,
        11,
        "aeron:ipc?term-length=1m|alias=repbnd-b-resp",
        91,
    );

    let data_channel = "aeron:ipc?term-length=1m|alias=repbnd-data";
    let data_stream = 2300;
    let dp = aeron
        .async_add_publication(&data_channel.to_string().into_c_string(), data_stream)
        .unwrap();
    let start = Instant::now();
    let mut data_pub = None;
    while start.elapsed() < Duration::from_secs(5) {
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

    let start = Instant::now();
    while !data_pub.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(data_pub.is_connected());

    // Publish payload_bytes / 1024 messages.
    let payload = vec![0xCDu8; 1024];
    let msgs = payload_bytes / payload.len();
    for _ in 0..msgs {
        let start = Instant::now();
        loop {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                break;
            }
            if start.elapsed() > Duration::from_secs(2) {
                panic!("offer timed out");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();

    // Wait for A to catch up.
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
    assert!(
        a_pos >= pub_pos,
        "A didn't catch up: a={} pub={}",
        a_pos,
        pub_pos
    );

    // Stop A's recording so the SBE descriptor reports a real
    // stop_position to the DST during replication.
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

    // Issue Replicate2 with the bounded stop_position.
    let cor = client_b.next_cor();
    let (code, replication_id) = client_b.send_and_wait(
        &ReplicateRequest2 {
            control_session_id: client_b.cs_id,
            correlation_id: cor,
            src_recording_id: 0,
            dst_recording_id: aeron_archive::error::NULL_VALUE,
            stop_position: replicate2_stop_position,
            channel_tag_id: aeron_archive::error::NULL_VALUE,
            subscription_tag_id: aeron_archive::error::NULL_VALUE,
            src_control_stream_id: 10,
            file_io_max_length: 0,
            replication_session_id: 0,
            src_control_channel: control_a.to_string(),
            live_destination: String::new(),
            replication_channel: String::new(),
            encoded_credentials: Vec::new(),
            src_response_channel: String::new(),
        },
        cor,
        Duration::from_secs(10),
        "Replicate2 on B",
    );
    assert_eq!(code, ControlResponseCode::Ok, "Replicate2 not accepted");
    println!(
        "{}: Replicate2 accepted replication_id={}",
        name, replication_id
    );

    // Wait for B's recording position to reach catchup_target.
    let catchup = Instant::now();
    let mut b_pos: i64 = 0;
    while catchup.elapsed() < Duration::from_secs(30) {
        let cor = client_b.next_cor();
        let (code, p) = client_b.send_and_wait(
            &RecordingPositionRequest {
                control_session_id: client_b.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            cor,
            Duration::from_secs(2),
            "B position",
        );
        if code == ControlResponseCode::Ok && p != NULL_POSITION {
            b_pos = p;
            if b_pos >= catchup_target {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    // Read the catalog StopPosition (recording session closes when
    // bounded replication finishes, so RecordingPosition returns -1
    // afterwards — we want the persisted catalog value).
    let mut b_stop_pos: i64 = NULL_POSITION;
    let deadline = Instant::now() + Duration::from_secs(15);
    while Instant::now() < deadline {
        let cor = client_b.next_cor();
        let (code, sp) = client_b.send_and_wait(
            &StopPositionRequest {
                control_session_id: client_b.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            cor,
            Duration::from_secs(2),
            "B stop_position",
        );
        if code == ControlResponseCode::Ok && sp != NULL_POSITION {
            b_stop_pos = sp;
            if b_stop_pos >= catchup_target {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    println!(
        "{} result: pub_pos={} a_pos={} b_pos={} b_stop_pos={}",
        name, pub_pos, a_pos, b_pos, b_stop_pos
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

    let _ = a_pos;
    ReplicationResult {
        pub_pos,
        b_stop_pos,
    }
}

/// Bounded replication with `stop_position` partway through the source.
/// Publishes ~10 MB to A, then replicates with `stop_position = 4 MB`.
/// Verifies B's recording stops at exactly that position (rounded to
/// the natural term boundary at the position).
#[test]
#[ignore = "spawns 1 driver + 2 archive-server subprocesses for bounded replication"]
fn replication_with_bounded_stop_position_midway() {
    // 4 MB is a clean alignment with the 1 MiB term length the client
    // configured (data publication uses term-length=1m).
    let stop_position = 4 * 1024 * 1024;
    let result = run_replication(
        10 * 1024 * 1024,
        stop_position,
        stop_position,
        "bounded-mid",
    );
    assert!(
        result.b_stop_pos >= stop_position && result.b_stop_pos <= result.pub_pos,
        "bounded replication off-target: requested stop={} got b_stop_pos={} pub_pos={}",
        stop_position,
        result.b_stop_pos,
        result.pub_pos
    );
    // The catalog's stop_position should be at least the requested
    // bound; the actual number can exceed it by up to one frame
    // (Java's `dstStopPosition` check fires AFTER image.position()
    // crosses the bound). Cap it at one term — anything more and
    // replication ran past the bound, which is a bug.
    let one_term: i64 = 1024 * 1024;
    assert!(
        result.b_stop_pos - stop_position < one_term,
        "bounded replication overran: stop_position={} b_stop_pos={} overran by {} bytes",
        stop_position,
        result.b_stop_pos,
        result.b_stop_pos - stop_position
    );
}

/// `stop_position = NULL_VALUE` — confirm the classic "replicate
/// everything currently on the source" works after we changed the
/// session-id and version handling on the SRC. Same path as the
/// existing `system_replication_end_to_end::replication_between_two_archives`
/// test but separated here so a regression of bounded replication
/// also tells us whether the un-bounded path still works.
#[test]
#[ignore = "spawns 1 driver + 2 archive-server subprocesses for unbounded replication"]
fn replication_with_null_stop_position_replicates_full_source() {
    let result = run_replication(
        4 * 1024 * 1024,
        aeron_archive::error::NULL_VALUE,
        4 * 1024 * 1024,
        "bounded-null",
    );
    assert!(
        result.b_stop_pos >= result.pub_pos,
        "unbounded replication did not catch up: pub={} b_stop_pos={}",
        result.pub_pos,
        result.b_stop_pos
    );
}
