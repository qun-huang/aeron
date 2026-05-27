//! Recording-signal wire-level coverage — P0 #5.
//!
//! Java's `ArchiveConductor` and `ReplicationSession` emit
//! `RecordingSignal` events on the control session's response stream
//! at every meaningful state transition (START, STOP, REPLICATE, SYNC,
//! REPLICATE_END, EXTEND, MERGE, ...). Clients track these via
//! `RecordingSignalPoller`; cluster modules in particular depend on
//! START / STOP to gate consensus decisions.
//!
//! Before this test landed, the Rust archive emitted **zero** signals
//! — `ControlResponseProxy::send_recording_signal` existed but
//! nothing called it. A client waiting for `RecordingSignal::Start`
//! would hang forever.
//!
//! This test covers:
//!   * `START` after `StartRecording` once the first image binds
//!   * `STOP` after `StopRecordingSubscription` once the recording
//!     subscription is closed and the catalog stop_position is sealed
//!   * `REPLICATE` shortly after a Replicate2 begins moving bytes
//!   * `SYNC` when a bounded replication reaches its `stop_position`
//!   * `REPLICATE_END` after the replication session is removed
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_recording_signals -- --ignored --test-threads=1 \
//!       --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, RecordingSignal,
    RecordingSignalEvent, ReplicateRequest2, StartRecordingRequest,
    StopRecordingSubscriptionRequest,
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

/// Drains events into `seen_responses` and `seen_signals` until both
/// the `expect_response_cor` is observed AND every `signal` in
/// `expect_signals` has been observed, or `timeout` elapses.
///
/// We poll one fragment at a time so we don't lose events: the
/// underlying `ControlResponsePoller` stores only the most-recent
/// event, so a poll with a higher fragment limit will drop everything
/// except the last fragment it sees.
fn drain_until(
    poller: &mut ControlResponsePoller,
    fs: &RusteronFragmentSource,
    expect_response_cor: i64,
    expect_signals: &[RecordingSignal],
    timeout: Duration,
    seen_responses: &mut Vec<(i64, ControlResponseCode, i64)>,
    seen_signals: &mut Vec<RecordingSignalEvent>,
) {
    let start = Instant::now();
    let mut got_response = false;
    while start.elapsed() < timeout {
        let consumed = poller.poll(fs, 1);
        if let Some(ev) = poller.take_last_event() {
            match ev {
                ControlResponseEvent::Response(r) => {
                    seen_responses.push((r.correlation_id, r.code, r.relevant_id));
                    if r.correlation_id == expect_response_cor {
                        got_response = true;
                    }
                }
                ControlResponseEvent::SignalEvent(s) => {
                    seen_signals.push(s);
                }
                _ => {}
            }
        }
        if got_response
            && expect_signals
                .iter()
                .all(|exp| seen_signals.iter().any(|s| s.signal == *exp))
        {
            return;
        }
        if consumed == 0 {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

fn await_response_only(
    poller: &mut ControlResponsePoller,
    fs: &RusteronFragmentSource,
    cor_id: i64,
    timeout: Duration,
    seen_signals: &mut Vec<RecordingSignalEvent>,
) -> (ControlResponseCode, i64) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        let consumed = poller.poll(fs, 1);
        if let Some(ev) = poller.take_last_event() {
            match ev {
                ControlResponseEvent::Response(r) => {
                    if r.correlation_id == cor_id {
                        return (r.code, r.relevant_id);
                    }
                }
                ControlResponseEvent::SignalEvent(s) => seen_signals.push(s),
                _ => {}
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
        while start.elapsed() < Duration::from_secs(5) {
            poller.poll(&fs, 1);
            if let Some(ControlResponseEvent::Response(r)) = poller.take_last_event() {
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
}

/// Recording START + STOP signals on a single Rust archive.
#[test]
#[ignore = "spawns 1 driver + 1 archive-server"]
fn start_and_stop_signals_emitted_for_recording() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-sigtest-rec-{}", now);
    let archive_dir = format!("/tmp/aeron-sigtest-rec-{}-arc", now);
    let mark_dir = format!("/tmp/aeron-sigtest-rec-{}-mark", now);
    std::fs::create_dir_all(&mark_dir).unwrap();

    let control_channel = "aeron:ipc?term-length=1m|alias=sigtest-control";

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
            panic!("driver");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut archive = spawn_archive(&aeron_dir, &archive_dir, &mark_dir, control_channel, 10);
    await_mark(&mark_dir);

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let mut client = ArchiveClient::connect(
        &aeron,
        control_channel,
        10,
        "aeron:ipc?term-length=1m|alias=sigtest-resp",
        90,
    );

    let data_channel = "aeron:ipc?term-length=1m|alias=sigtest-data";
    let data_stream = 2500;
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

    // StartRecording. After OK the archive subscribes; once the first
    // image binds, a START signal is emitted.
    let start_cor = client.next_cor();
    offer(
        &client.cp,
        &StartRecordingRequest {
            control_session_id: client.cs_id,
            correlation_id: start_cor,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
        "start_recording",
    );

    let mut signals: Vec<RecordingSignalEvent> = Vec::new();
    let mut responses: Vec<(i64, ControlResponseCode, i64)> = Vec::new();
    // OK response + START signal arrival.
    drain_until(
        &mut client.poller,
        &client.fs,
        start_cor,
        &[RecordingSignal::Start],
        Duration::from_secs(10),
        &mut responses,
        &mut signals,
    );

    let ok = responses
        .iter()
        .find(|(c, _, _)| *c == start_cor)
        .expect("no OK to StartRecording");
    assert_eq!(ok.1, ControlResponseCode::Ok);
    let subscription_id = ok.2;

    // We need the first image to actually bind (otherwise no START
    // signal). Publish one fragment then drain again.
    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }
    let payload = vec![0xA1u8; 256];
    while data_pub.offer(
        &payload,
        rusteron_client::Handlers::no_reserved_value_supplier_handler(),
    ) <= 0
    {
        std::thread::sleep(Duration::from_millis(5));
    }
    if !signals.iter().any(|s| s.signal == RecordingSignal::Start) {
        drain_until(
            &mut client.poller,
            &client.fs,
            // Wait specifically for the signal — we already have OK
            // for start_cor; pass an impossible cor that always
            // "matches" via the signal predicate.
            -999_999,
            &[RecordingSignal::Start],
            Duration::from_secs(10),
            &mut responses,
            &mut signals,
        );
    }
    let start_sig = signals
        .iter()
        .find(|s| s.signal == RecordingSignal::Start)
        .expect("no START signal seen");
    assert_eq!(start_sig.control_session_id, client.cs_id);
    assert_eq!(start_sig.correlation_id, start_cor);
    assert_eq!(start_sig.subscription_id, subscription_id);
    assert!(start_sig.recording_id >= 0);
    println!(
        "start signal: cs={} cor={} rec={} sub={} pos={}",
        start_sig.control_session_id,
        start_sig.correlation_id,
        start_sig.recording_id,
        start_sig.subscription_id,
        start_sig.position
    );
    let recording_id = start_sig.recording_id;
    let start_position = start_sig.position;

    // Publish a bit more so a non-zero stop position is recorded.
    let payload = vec![0xA1u8; 1024];
    for _ in 0..1024 {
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

    // Wait for archive's RecordingPosition to catch up before stop.
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(10) {
        let cor = client.next_cor();
        offer(
            &client.cp,
            &RecordingPositionRequest {
                control_session_id: client.cs_id,
                correlation_id: cor,
                recording_id,
            },
            "rec pos",
        );
        let (code, pos) = await_response_only(
            &mut client.poller,
            &client.fs,
            cor,
            Duration::from_secs(5),
            &mut signals,
        );
        if code == ControlResponseCode::Ok && pos >= pub_pos {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // Stop the subscription and verify STOP signal.
    let stop_cor = client.next_cor();
    offer(
        &client.cp,
        &StopRecordingSubscriptionRequest {
            control_session_id: client.cs_id,
            correlation_id: stop_cor,
            subscription_id,
        },
        "stop_recording",
    );
    drain_until(
        &mut client.poller,
        &client.fs,
        stop_cor,
        &[RecordingSignal::Stop],
        Duration::from_secs(10),
        &mut responses,
        &mut signals,
    );
    let stop_sig = signals
        .iter()
        .find(|s| s.signal == RecordingSignal::Stop)
        .expect("no STOP signal seen");
    assert_eq!(stop_sig.recording_id, recording_id);
    assert_eq!(stop_sig.subscription_id, subscription_id);
    assert_eq!(stop_sig.control_session_id, client.cs_id);
    assert_eq!(stop_sig.correlation_id, start_cor);
    assert!(
        stop_sig.position >= pub_pos,
        "stop signal position={} < pub_pos={}",
        stop_sig.position,
        pub_pos
    );
    assert!(start_position <= stop_sig.position);
    println!(
        "stop signal: cs={} cor={} rec={} sub={} pos={}",
        stop_sig.control_session_id,
        stop_sig.correlation_id,
        stop_sig.recording_id,
        stop_sig.subscription_id,
        stop_sig.position
    );

    drop(client);
    drop(data_pub);
    drop(aeron);
    let _ = archive.kill();
    let _ = archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&mark_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}

/// REPLICATE + SYNC + REPLICATE_END signals across a Rust → Rust
/// bounded replication.
#[test]
#[ignore = "spawns 1 driver + 2 archive-server subprocesses"]
fn replicate_sync_and_end_signals_emitted_for_bounded_replication() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-sigtest-repl-{}", now);
    let archive_a_dir = format!("/tmp/aeron-sigtest-repl-{}-a", now);
    let archive_b_dir = format!("/tmp/aeron-sigtest-repl-{}-b", now);
    let mark_a_dir = format!("/tmp/aeron-sigtest-repl-{}-mark-a", now);
    let mark_b_dir = format!("/tmp/aeron-sigtest-repl-{}-mark-b", now);
    std::fs::create_dir_all(&mark_a_dir).unwrap();
    std::fs::create_dir_all(&mark_b_dir).unwrap();

    let control_a = "aeron:ipc?term-length=1m|alias=sig-repl-a-ctl";
    let control_b = "aeron:ipc?term-length=1m|alias=sig-repl-b-ctl";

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
        "aeron:ipc?term-length=1m|alias=sig-repl-a-resp",
        90,
    );
    let mut client_b = ArchiveClient::connect(
        &aeron,
        control_b,
        11,
        "aeron:ipc?term-length=1m|alias=sig-repl-b-resp",
        91,
    );

    // Publish 6 MiB to A.
    let data_channel = "aeron:ipc?term-length=1m|alias=sig-repl-data";
    let data_stream = 2600;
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

    let start_cor = client_a.next_cor();
    offer(
        &client_a.cp,
        &StartRecordingRequest {
            control_session_id: client_a.cs_id,
            correlation_id: start_cor,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
        "start_recording on A",
    );
    let mut a_signals: Vec<RecordingSignalEvent> = Vec::new();
    let (code, _sub_a) = await_response_only(
        &mut client_a.poller,
        &client_a.fs,
        start_cor,
        Duration::from_secs(5),
        &mut a_signals,
    );
    assert_eq!(code, ControlResponseCode::Ok);
    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }
    let payload = vec![0xB2u8; 1024];
    for _ in 0..6 * 1024 {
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
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(15) {
        let cor = client_a.next_cor();
        offer(
            &client_a.cp,
            &RecordingPositionRequest {
                control_session_id: client_a.cs_id,
                correlation_id: cor,
                recording_id: 0,
            },
            "A rec pos",
        );
        let (code, pos) = await_response_only(
            &mut client_a.poller,
            &client_a.fs,
            cor,
            Duration::from_secs(5),
            &mut a_signals,
        );
        if code == ControlResponseCode::Ok && pos >= pub_pos {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    // Bounded Replicate2 on B: bound at 2 MiB.
    let bound: i64 = 2 * 1024 * 1024;
    let repl_cor = client_b.next_cor();
    offer(
        &client_b.cp,
        &ReplicateRequest2 {
            control_session_id: client_b.cs_id,
            correlation_id: repl_cor,
            src_recording_id: 0,
            dst_recording_id: aeron_archive::error::NULL_VALUE,
            stop_position: bound,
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
        "Replicate2 on B",
    );
    let mut b_signals: Vec<RecordingSignalEvent> = Vec::new();
    let mut b_responses: Vec<(i64, ControlResponseCode, i64)> = Vec::new();
    drain_until(
        &mut client_b.poller,
        &client_b.fs,
        repl_cor,
        &[
            RecordingSignal::Start,
            RecordingSignal::Replicate,
            RecordingSignal::Sync,
            RecordingSignal::ReplicateEnd,
        ],
        Duration::from_secs(45),
        &mut b_responses,
        &mut b_signals,
    );
    let replication_id = b_responses
        .iter()
        .find(|(c, _, _)| *c == repl_cor)
        .map(|(_, code, rid)| {
            assert_eq!(*code, ControlResponseCode::Ok);
            *rid
        })
        .expect("no OK to Replicate2");

    println!(
        "B signals observed: {:?}",
        b_signals.iter().map(|s| s.signal).collect::<Vec<_>>()
    );

    let start = b_signals
        .iter()
        .find(|s| s.signal == RecordingSignal::Start)
        .expect("no START signal on B");
    assert_eq!(start.control_session_id, client_b.cs_id);

    let replicate = b_signals
        .iter()
        .find(|s| s.signal == RecordingSignal::Replicate)
        .expect("no REPLICATE signal on B");
    assert_eq!(replicate.correlation_id, replication_id);
    assert_eq!(replicate.control_session_id, client_b.cs_id);
    assert!(replicate.recording_id >= 0);
    assert!(replicate.position > 0);

    let sync = b_signals
        .iter()
        .find(|s| s.signal == RecordingSignal::Sync)
        .expect("no SYNC signal on B");
    assert_eq!(sync.correlation_id, replication_id);
    assert!(
        sync.position >= bound,
        "SYNC position {} < bound {}",
        sync.position,
        bound
    );

    let end = b_signals
        .iter()
        .find(|s| s.signal == RecordingSignal::ReplicateEnd)
        .expect("no REPLICATE_END signal on B");
    assert_eq!(end.correlation_id, replication_id);
    assert_eq!(end.position, aeron_archive::error::NULL_VALUE);
    println!(
        "all replication signals present (replication_id={}, recording_id={}, bound={})",
        replication_id, replicate.recording_id, bound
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
}
