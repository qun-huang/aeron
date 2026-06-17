//! Live-merge replication coverage — P0 #3.
//!
//! Java's `ReplicationSession` supports a "live merge" mode where the
//! destination archive starts by replaying historical data from the
//! source archive and then dynamically switches to a LIVE publisher
//! (via Aeron multi-destination subscriptions / `addDestination`) so
//! the dst recording continues uninterrupted from a different source
//! once it catches up. Cluster log replication relies on this.
//!
//! Rust DST now implements the same FSM:
//!   CONNECT → QUERY_SRC_DESCRIPTOR → QUERY_SRC_POSITION → START_LOCAL
//!     → ADD_REPLAY_DESTINATION → SEND_REPLAY → AWAIT_REPLAY
//!     → REPLICATING → CATCHUP → ATTEMPT_LIVE_JOIN → DONE (MERGE)
//!
//! The test:
//!   1. Brings up two Rust archives sharing one media driver.
//!   2. Client opens an MDC publication on `aeron:udp?control-mode=manual`
//!      and adds two destinations: one for archive A (records the
//!      original stream) and one used by archive B as `live_destination`.
//!   3. Publishes the FIRST batch of data, then waits for A's
//!      recording to catch up.
//!   4. Sends `Replicate2` to B with `live_destination` and
//!      `stop_position = NULL_VALUE`.
//!   5. Publishes a SECOND batch CONCURRENTLY while replication is
//!      under way. Verifies B's final recording contains both the
//!      replayed history AND the live tail — i.e. byte count >=
//!      first-batch + second-batch.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_replication_live_merge -- --ignored --nocapture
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
    StartRecordingRequest, StopPositionRequest,
};
use rusteron_client::{Aeron, AeronAsyncDestination, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;
const NULL_POSITION: i64 = -1;

fn pick_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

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
        let consumed = poller.poll(fs, 1);
        if let Some(ControlResponseEvent::Response(r)) = poller.take_last_event() {
            if r.correlation_id == cor_id {
                return (r.code, r.relevant_id);
            }
        }
        if consumed == 0 {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    panic!("response timeout cor_id={}", cor_id);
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
        while !control_pub.is_connected() {
            std::thread::sleep(Duration::from_millis(5));
        }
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
            let consumed = poller.poll(&fs, 1);
            if let Some(ControlResponseEvent::Response(r)) = poller.take_last_event() {
                if r.correlation_id == cid && r.code == ControlResponseCode::Ok {
                    cs_id = r.relevant_id;
                    break;
                }
            }
            if consumed == 0 {
                std::thread::sleep(Duration::from_millis(2));
            }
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
}

/// Full live-merge round trip: MDC publisher feeds archive A; we then
/// replicate from A to B with `live_destination` set, publish more
/// data during the replication, and verify B's catalog ends with
/// `first_batch + second_batch` bytes.
#[test]
#[ignore = "spawns 1 driver + 2 archives + an MDC publisher; live-merges A → B"]
fn rust_dst_live_merges_replication_into_live_publisher() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-livemerge-{}", now);
    let archive_a_dir = format!("/tmp/aeron-livemerge-{}-a", now);
    let archive_b_dir = format!("/tmp/aeron-livemerge-{}-b", now);
    let mark_a_dir = format!("/tmp/aeron-livemerge-{}-mark-a", now);
    let mark_b_dir = format!("/tmp/aeron-livemerge-{}-mark-b", now);
    std::fs::create_dir_all(&mark_a_dir).unwrap();
    std::fs::create_dir_all(&mark_b_dir).unwrap();

    let port_a_data = pick_port();
    let port_b_live = pick_port();
    let port_a_control = pick_port();
    let port_b_control = pick_port();
    let port_a_repl = pick_port();
    let port_b_repl = pick_port();

    let control_a = format!("aeron:udp?endpoint=localhost:{}", port_a_control);
    let control_b = format!("aeron:udp?endpoint=localhost:{}", port_b_control);
    let repl_a = format!(
        "aeron:udp?endpoint=localhost:{}|term-length=1m",
        port_a_repl
    );
    let repl_b = format!(
        "aeron:udp?endpoint=localhost:{}|term-length=1m",
        port_b_repl
    );

    // Driver.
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
            panic!("driver");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut archive_a = spawn_archive(
        &aeron_dir,
        &archive_a_dir,
        &mark_a_dir,
        &control_a,
        10,
        &repl_a,
    );
    let mut archive_b = spawn_archive(
        &aeron_dir,
        &archive_b_dir,
        &mark_b_dir,
        &control_b,
        11,
        &repl_b,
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
        "aeron:ipc?term-length=1m|alias=livemerge-a-resp",
        90,
    );
    let mut client_b = ArchiveClient::connect(
        &aeron,
        &control_b,
        11,
        "aeron:ipc?term-length=1m|alias=livemerge-b-resp",
        91,
    );

    // ---- MDC publication: control-mode=manual; add destinations
    // for A's recording endpoint and B's live destination ----
    let data_stream: i32 = 2900;
    let mdc_channel = "aeron:udp?control-mode=manual|term-length=1m|fc=min";
    let dp = aeron
        .async_add_publication(&mdc_channel.to_string().into_c_string(), data_stream)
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

    // A's recording endpoint.
    let endpoint_a = format!("aeron:udp?endpoint=localhost:{}", port_a_data);
    // B's live destination (will be added to the MDC publication BEFORE
    // we tell B to replicate, so when B is ready to live-join, the data
    // is already flowing through).
    let live_destination = format!("aeron:udp?endpoint=localhost:{}", port_b_live);

    // Add A's recording endpoint as a destination on the MDC publication.
    {
        let uri_c = std::ffi::CString::new(endpoint_a.clone()).unwrap();
        let _handle = AeronAsyncDestination::aeron_publication_async_add_destination(
            &aeron,
            &data_pub,
            uri_c.as_c_str(),
        )
        .expect("add A destination");
        std::mem::forget(_handle);
    }
    // Add B's live endpoint as a destination too — we don't want the
    // publisher to ever drop frames for B once live merge happens.
    {
        let uri_c = std::ffi::CString::new(live_destination.clone()).unwrap();
        let _handle = AeronAsyncDestination::aeron_publication_async_add_destination(
            &aeron,
            &data_pub,
            uri_c.as_c_str(),
        )
        .expect("add B live destination");
        std::mem::forget(_handle);
    }

    // Tell A to record the recording endpoint as a REMOTE subscription.
    let cor = client_a.next_cor();
    offer(
        &client_a.cp,
        &StartRecordingRequest {
            control_session_id: client_a.cs_id,
            correlation_id: cor,
            stream_id: data_stream,
            source_location: SourceLocation::Remote,
            channel: format!(
                "aeron:udp?endpoint=localhost:{}|term-length=1m",
                port_a_data
            ),
        },
        "A: start_recording",
    );
    let (code, _) = await_response(
        &mut client_a.poller,
        &client_a.fs,
        cor,
        Duration::from_secs(10),
    );
    assert_eq!(code, ControlResponseCode::Ok);

    // Wait for the publication to connect to A's subscription.
    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }
    println!("live-merge: data pub connected; publishing initial batch");

    // ---- Publish initial batch ----
    let payload = vec![0xCAu8; 1024];
    let first_batch = 1024_usize; // 1 MiB
    for _ in 0..first_batch {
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
                panic!("publish stalled in first batch");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pos_after_first = data_pub.position();

    // Wait for A to catch up to first batch.
    let catchup = Instant::now();
    while catchup.elapsed() < Duration::from_secs(15) {
        let cor = client_a.next_cor();
        offer(
            &client_a.cp,
            &RecordingPositionRequest {
                control_session_id: client_a.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            "A: position",
        );
        let (code, p) = await_response(
            &mut client_a.poller,
            &client_a.fs,
            cor,
            Duration::from_secs(5),
        );
        if code == ControlResponseCode::Ok && p >= pos_after_first {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    println!(
        "live-merge: A recorded first batch to position {}",
        pos_after_first
    );

    // ---- Issue Replicate2 to B with live_destination ----
    let cor = client_b.next_cor();
    offer(
        &client_b.cp,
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
            live_destination: live_destination.clone(),
            replication_channel: String::new(),
            encoded_credentials: Vec::new(),
            src_response_channel: String::new(),
        },
        "B: Replicate2 (live)",
    );
    let (code, _replication_id) = await_response(
        &mut client_b.poller,
        &client_b.fs,
        cor,
        Duration::from_secs(15),
    );
    assert_eq!(
        code,
        ControlResponseCode::Ok,
        "B rejected Replicate2 with live_destination"
    );
    println!("live-merge: B accepted Replicate2; publishing live tail");

    // ---- Publish a SECOND batch CONCURRENTLY with replication ----
    let second_batch = 1024_usize; // another 1 MiB
    for _ in 0..second_batch {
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
                panic!("publish stalled in second batch");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pos_final = data_pub.position();
    println!(
        "live-merge: published {} total bytes through MDC publication",
        pos_final
    );

    // ---- Wait for B to catch up to pos_final ----
    // RecordingPosition will return -1 once the bounded recording is
    // closed; we expect B's recording to stay OPEN here (live merge
    // → continues live until stopped). Just poll until pos catches.
    let catchup = Instant::now();
    let mut b_pos: i64 = 0;
    let mut last_print = Instant::now();
    while catchup.elapsed() < Duration::from_secs(60) {
        let cor = client_b.next_cor();
        offer(
            &client_b.cp,
            &RecordingPositionRequest {
                control_session_id: client_b.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            "B: position",
        );
        let (code, p) = await_response(
            &mut client_b.poller,
            &client_b.fs,
            cor,
            Duration::from_secs(5),
        );
        if code == ControlResponseCode::Ok {
            if p == NULL_POSITION {
                // Bounded ended unexpectedly; check catalog.
                let cor = client_b.next_cor();
                offer(
                    &client_b.cp,
                    &StopPositionRequest {
                        control_session_id: client_b.cs_id,
                        correlation_id: cor,
                        recording_id: 0,
                    },
                    "B: stop_position",
                );
                let (_, sp) = await_response(
                    &mut client_b.poller,
                    &client_b.fs,
                    cor,
                    Duration::from_secs(5),
                );
                if sp != NULL_POSITION {
                    b_pos = sp;
                    break;
                }
            } else {
                b_pos = p;
                if b_pos >= pos_final {
                    break;
                }
            }
        }
        if last_print.elapsed() > Duration::from_secs(5) {
            println!(
                "live-merge: B position progress = {} (target {})",
                b_pos, pos_final
            );
            last_print = Instant::now();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    println!(
        "live-merge: final B position = {} (pos_final = {})",
        b_pos, pos_final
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
        b_pos >= pos_final,
        "live-merge failed: B reached {} bytes, expected >= {} (pub completed at {})",
        b_pos,
        pos_final,
        pos_final
    );
}

/// Tagged (MDS-only, no live_destination) replication: ensure that
/// `channel_tag_id` / `subscription_tag_id` flow through without
/// failure and the replication completes byte-for-byte. The MDS
/// subscription is opened with the tags so the channel is reachable
/// by other subscribers via the tag filter — this is what cluster
/// recording uses to multiplex multiple consumers off one log.
#[test]
#[ignore = "spawns 1 driver + 2 archives; tagged (MDS) replication"]
fn rust_dst_completes_tagged_mds_replication() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-tagged-{}", now);
    let archive_a_dir = format!("/tmp/aeron-tagged-{}-a", now);
    let archive_b_dir = format!("/tmp/aeron-tagged-{}-b", now);
    let mark_a_dir = format!("/tmp/aeron-tagged-{}-mark-a", now);
    let mark_b_dir = format!("/tmp/aeron-tagged-{}-mark-b", now);
    std::fs::create_dir_all(&mark_a_dir).unwrap();
    std::fs::create_dir_all(&mark_b_dir).unwrap();

    let port_a_data = pick_port();
    let port_a_control = pick_port();
    let port_b_control = pick_port();
    let port_a_repl = pick_port();
    let port_b_repl = pick_port();

    let control_a = format!("aeron:udp?endpoint=localhost:{}", port_a_control);
    let control_b = format!("aeron:udp?endpoint=localhost:{}", port_b_control);
    let repl_a = format!(
        "aeron:udp?endpoint=localhost:{}|term-length=1m",
        port_a_repl
    );
    let repl_b = format!(
        "aeron:udp?endpoint=localhost:{}|term-length=1m",
        port_b_repl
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
            panic!("driver");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut archive_a = spawn_archive(
        &aeron_dir,
        &archive_a_dir,
        &mark_a_dir,
        &control_a,
        10,
        &repl_a,
    );
    let mut archive_b = spawn_archive(
        &aeron_dir,
        &archive_b_dir,
        &mark_b_dir,
        &control_b,
        11,
        &repl_b,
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
        "aeron:ipc?term-length=1m|alias=tagged-a-resp",
        90,
    );
    let mut client_b = ArchiveClient::connect(
        &aeron,
        &control_b,
        11,
        "aeron:ipc?term-length=1m|alias=tagged-b-resp",
        91,
    );

    // Plain UDP unicast publication; A records it.
    let data_stream: i32 = 3000;
    let endpoint_a = format!(
        "aeron:udp?endpoint=localhost:{}|term-length=1m",
        port_a_data
    );
    let dp = aeron
        .async_add_publication(&endpoint_a.clone().into_c_string(), data_stream)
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
    offer(
        &client_a.cp,
        &StartRecordingRequest {
            control_session_id: client_a.cs_id,
            correlation_id: cor,
            stream_id: data_stream,
            source_location: SourceLocation::Remote,
            channel: endpoint_a.clone(),
        },
        "A: start_recording",
    );
    let (code, _) = await_response(
        &mut client_a.poller,
        &client_a.fs,
        cor,
        Duration::from_secs(10),
    );
    assert_eq!(code, ControlResponseCode::Ok);
    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }

    let payload = vec![0xCEu8; 1024];
    for _ in 0..2048 {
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
                panic!("publish stalled");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();

    let catchup = Instant::now();
    while catchup.elapsed() < Duration::from_secs(15) {
        let cor = client_a.next_cor();
        offer(
            &client_a.cp,
            &RecordingPositionRequest {
                control_session_id: client_a.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            "A: position",
        );
        let (code, p) = await_response(
            &mut client_a.poller,
            &client_a.fs,
            cor,
            Duration::from_secs(5),
        );
        if code == ControlResponseCode::Ok && p >= pub_pos {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    // BOUNDED replication so the dst recording naturally closes
    // after replay (no live_destination → no live tail expected).
    let bound: i64 = pub_pos;
    let cor = client_b.next_cor();
    offer(
        &client_b.cp,
        &ReplicateRequest2 {
            control_session_id: client_b.cs_id,
            correlation_id: cor,
            src_recording_id: 0,
            dst_recording_id: aeron_archive::error::NULL_VALUE,
            stop_position: bound,
            channel_tag_id: 1234,
            subscription_tag_id: 5678,
            src_control_stream_id: 10,
            file_io_max_length: 0,
            replication_session_id: 0,
            src_control_channel: control_a.clone(),
            live_destination: String::new(),
            replication_channel: String::new(),
            encoded_credentials: Vec::new(),
            src_response_channel: String::new(),
        },
        "B: Replicate2 (tagged)",
    );
    let (code, _replication_id) = await_response(
        &mut client_b.poller,
        &client_b.fs,
        cor,
        Duration::from_secs(15),
    );
    assert_eq!(
        code,
        ControlResponseCode::Ok,
        "B rejected tagged Replicate2"
    );

    // Wait for B to catch up to `bound`. RecordingPosition returns -1
    // once bounded replication closes the recording; fall back to
    // StopPosition.
    let catchup = Instant::now();
    let mut b_pos: i64 = 0;
    while catchup.elapsed() < Duration::from_secs(60) {
        let cor = client_b.next_cor();
        offer(
            &client_b.cp,
            &RecordingPositionRequest {
                control_session_id: client_b.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            "B: position",
        );
        let (code, p) = await_response(
            &mut client_b.poller,
            &client_b.fs,
            cor,
            Duration::from_secs(5),
        );
        if code == ControlResponseCode::Ok {
            if p == NULL_POSITION {
                let cor = client_b.next_cor();
                offer(
                    &client_b.cp,
                    &StopPositionRequest {
                        control_session_id: client_b.cs_id,
                        correlation_id: cor,
                        recording_id: 0,
                    },
                    "B: stop_position",
                );
                let (_, sp) = await_response(
                    &mut client_b.poller,
                    &client_b.fs,
                    cor,
                    Duration::from_secs(5),
                );
                if sp != NULL_POSITION {
                    b_pos = sp;
                    if b_pos >= bound {
                        break;
                    }
                }
            } else {
                b_pos = p;
                if b_pos >= bound {
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    println!("tagged: B reached {} bytes (bound {})", b_pos, bound);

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
        b_pos >= bound,
        "tagged replication did not catch up: pos={} bound={}",
        b_pos,
        bound
    );
}
