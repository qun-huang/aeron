//! Replication two-archive end-to-end test. Brings up:
//!
//! 1. A single shared media driver subprocess (`aeron-md-runner`).
//! 2. Two `archive-server` subprocesses A and B, each with its own
//!    `archive.dir`, attached to the shared driver.
//! 3. A client publishes N payloads recorded by archive A.
//! 4. Client tells archive B to `Replicate2` from A — issues the
//!    state machine that opens a control publication to A, issues a
//!    Replay, and locally records the inbound replay stream.
//! 5. Test asserts B's catalog contains a recording with byte count
//!    equal to A's recording.
//!
//! Backs the previously-untested "replication is wired" claim.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_replication_end_to_end -- --ignored --nocapture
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
    StartRecordingRequest, StopRecordingSubscriptionRequest,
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
impl_encodable!(StopRecordingSubscriptionRequest);
impl_encodable!(RecordingPositionRequest);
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
        poller.poll(fs, 16);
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
            poller.poll(&fs, 16);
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

#[test]
#[ignore = "spawns 1 driver + 2 archive-server subprocesses for replication"]
fn replication_between_two_archives() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-rep-{}", now);
    let archive_a_dir = format!("/tmp/aeron-rep-{}-a", now);
    let archive_b_dir = format!("/tmp/aeron-rep-{}-b", now);
    let mark_a_dir = format!("/tmp/aeron-rep-{}-mark-a", now);
    let mark_b_dir = format!("/tmp/aeron-rep-{}-mark-b", now);
    std::fs::create_dir_all(&mark_a_dir).unwrap();
    std::fs::create_dir_all(&mark_b_dir).unwrap();

    let control_a = "aeron:ipc?term-length=1m|alias=archive-a-control";
    let control_b = "aeron:ipc?term-length=1m|alias=archive-b-control";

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
    let start = Instant::now();
    while !std::path::Path::new(&cnc).exists() {
        if start.elapsed() > Duration::from_secs(10) {
            let _ = driver.kill();
            panic!("driver");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // Two archives.
    let mut archive_a = spawn_archive(&aeron_dir, &archive_a_dir, &mark_a_dir, control_a, 10);
    let mut archive_b = spawn_archive(&aeron_dir, &archive_b_dir, &mark_b_dir, control_b, 11);

    await_mark(&mark_a_dir);
    await_mark(&mark_b_dir);

    // Client.
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let mut client_a = ArchiveClient::connect(
        &aeron,
        control_a,
        10,
        "aeron:ipc?term-length=1m|alias=rep-a-resp",
        90,
    );
    let mut client_b = ArchiveClient::connect(
        &aeron,
        control_b,
        11,
        "aeron:ipc?term-length=1m|alias=rep-b-resp",
        91,
    );

    // Open data publication.
    let data_channel = "aeron:ipc?term-length=1m|alias=rep-data";
    let data_stream = 2200;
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

    // StartRecording on A.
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

    // Publish > 1 publication term worth so we exercise multi-term
    // replication. The replication channel defaults to a UDP-localhost
    // channel internally (see `handle_replicate`) because IPC
    // cross-process flow-control stalls around 64 KiB.
    // Multi-term replication (~50 publication terms).
    let payload = vec![0xDEu8; 1024];
    const TOTAL_MSGS: usize = 50_000;
    for _ in 0..TOTAL_MSGS {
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

    // Wait for A's recording to catch up.
    let catchup = Instant::now();
    let mut a_pos: i64 = 0;
    while catchup.elapsed() < Duration::from_secs(10) {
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

    // Stop recording on A.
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

    // Issue Replicate2 to B. We point B at A's control channel + stream.
    // dst_recording_id = NULL_VALUE (B picks one). stop_position =
    // NULL_VALUE (replicate everything currently in A).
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
        "Replicate2 accepted on B: replication_id={}",
        replication_id
    );

    // Wait until B's recording (id=0) has byte count equal to A's
    // pub_pos. Replication FSM does: Connect → query A's position →
    // StartLocalRecording → SendReplay → drain.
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
        if code == ControlResponseCode::Ok {
            b_pos = p;
            if b_pos >= pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    println!();
    println!("=== replication_between_two_archives ===");
    println!(" published     : {} bytes", pub_pos);
    println!(" archive A pos : {} bytes", a_pos);
    println!(" archive B pos : {} bytes (via replication)", b_pos);
    println!();

    assert!(
        b_pos >= pub_pos,
        "replication did not catch up: B={} pub={}",
        b_pos,
        pub_pos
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
}
