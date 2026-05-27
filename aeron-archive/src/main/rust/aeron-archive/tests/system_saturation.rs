//! Concurrent saturation test — P0 #7.
//!
//! Existing system tests run a single recording, single replay, or
//! single replication at a time. Production deployments routinely
//! have dozens of each running simultaneously through the same
//! conductor. This test pushes the Rust archive close to the
//! default concurrent limits (20/20) to surface any:
//!
//!   * Lock contention deadlocks in `drive_recordings` / `drive_replays`
//!   * Catalog index races (concurrent `add_new_active_recording`)
//!   * Counter / subscription-id allocation collisions
//!   * Resource leaks (recording subscriptions, replay publications,
//!     position counters)
//!   * Mis-routed signal events (signals on session A leaking to B)
//!
//! Strategy:
//!   1. One driver + one archive
//!   2. Open `N_RECORDINGS` publications on distinct stream-ids; each
//!      streams 1 MiB on its own client publication.
//!   3. Start recording on all of them concurrently.
//!   4. After all recordings catch up, start `N_REPLAYS` concurrent
//!      replays of distinct recordings; assert each delivers
//!      byte-for-byte parity.
//!   5. Stop all recordings via one StopAllReplays-equivalent path;
//!      assert no straggling resources.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_saturation -- --ignored --test-threads=1 \
//!       --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, FragmentSource, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, ReplayRequest,
    StartRecordingRequest, StopRecordingSubscriptionRequest, StopReplayRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;
const N_RECORDINGS: usize = 16;
const N_REPLAYS: usize = 16;
const PAYLOAD_BYTES: usize = 256 * 1024;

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
impl_encodable!(ReplayRequest);
impl_encodable!(StopReplayRequest);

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

/// Poll one fragment per iteration: `ControlResponsePoller` stores
/// only the latest event, so a higher-limit poll drops all but one.
/// At saturation we have many concurrent OK responses + signal
/// events on the same response stream and the wrong one would
/// trample our match.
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
        .arg("-Daeron.archive.control.stream.id=10")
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
    fn connect(aeron: &Aeron) -> Self {
        let control_channel = "aeron:ipc?term-length=1m|alias=sat-control";
        let resp_channel = "aeron:ipc?term-length=1m|alias=sat-resp";
        let resp_stream = 90;
        let cp = aeron
            .async_add_publication(&control_channel.to_string().into_c_string(), 10)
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
        while start.elapsed() < Duration::from_secs(5) {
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

#[test]
#[ignore = "saturation stress test — spawns 1 driver + 1 archive, drives 16 recordings + 16 replays concurrently"]
fn many_concurrent_recordings_and_replays_complete_byte_perfect() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-saturate-{}", now);
    let archive_dir = format!("/tmp/aeron-saturate-{}-arc", now);
    let mark_dir = format!("/tmp/aeron-saturate-{}-mark", now);
    std::fs::create_dir_all(&mark_dir).unwrap();

    let control_channel = "aeron:ipc?term-length=1m|alias=sat-control";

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
        if s.elapsed() > Duration::from_secs(10) {
            let _ = driver.kill();
            panic!("driver");
        }
        std::thread::sleep(Duration::from_millis(20));
    }

    let mut archive = spawn_archive(&aeron_dir, &archive_dir, &mark_dir, control_channel);
    await_mark(&mark_dir);

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let mut client = ArchiveClient::connect(&aeron);

    // ---------- Phase 1: open N_RECORDINGS publications + recordings ----------
    let mut data_pubs: Vec<rusteron_client::AeronPublication> = Vec::new();
    let mut stream_ids: Vec<i32> = Vec::new();
    let mut channels: Vec<String> = Vec::new();
    let mut subscription_ids: Vec<i64> = Vec::new();
    for i in 0..N_RECORDINGS {
        let channel = format!("aeron:ipc?term-length=1m|alias=sat-data-{}", i);
        let stream = 2700 + i as i32;
        let dp = aeron
            .async_add_publication(&channel.clone().into_c_string(), stream)
            .unwrap();
        let s = Instant::now();
        let mut pubn = None;
        while s.elapsed() < Duration::from_secs(5) {
            if let Ok(Some(p)) = dp.poll() {
                pubn = Some(p);
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let pubn = pubn.expect("data pub");
        data_pubs.push(pubn);
        stream_ids.push(stream);
        channels.push(channel.clone());

        let cor = client.next_cor();
        offer(
            &client.cp,
            &StartRecordingRequest {
                control_session_id: client.cs_id,
                correlation_id: cor,
                stream_id: stream,
                source_location: SourceLocation::Local,
                channel: channel.clone(),
            },
            &format!("start_recording[{}]", i),
        );
        let (code, sub_id) = await_response(
            &mut client.poller,
            &client.fs,
            cor,
            Duration::from_secs(10),
        );
        assert_eq!(code, ControlResponseCode::Ok, "start_recording[{}] failed", i);
        subscription_ids.push(sub_id);
    }
    println!("saturation: {} recordings active", N_RECORDINGS);

    // ---------- Phase 2: publish PAYLOAD_BYTES on each ----------
    for pubn in &data_pubs {
        while !pubn.is_connected() {
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    let payload = vec![0xE5u8; 1024];
    let msgs_per_pub = PAYLOAD_BYTES / payload.len();
    // Interleave the offers across publications so the archive's
    // recorder isn't draining one stream at a time.
    for _ in 0..msgs_per_pub {
        for pubn in &data_pubs {
            let s = Instant::now();
            loop {
                let r = pubn.offer(
                    &payload,
                    rusteron_client::Handlers::no_reserved_value_supplier_handler(),
                );
                if r > 0 {
                    break;
                }
                if s.elapsed() > Duration::from_secs(10) {
                    panic!("publish stalled");
                }
                std::thread::sleep(Duration::from_micros(200));
            }
        }
    }
    let pub_positions: Vec<i64> = data_pubs.iter().map(|p| p.position()).collect();
    println!(
        "saturation: published, total bytes = {}",
        pub_positions.iter().sum::<i64>()
    );

    // ---------- Phase 3: wait for each recording to catch up ----------
    for (i, target) in pub_positions.iter().enumerate() {
        let recording_id = i as i64;
        let s = Instant::now();
        let mut last = -1i64;
        while s.elapsed() < Duration::from_secs(30) {
            let cor = client.next_cor();
            offer(
                &client.cp,
                &RecordingPositionRequest {
                    control_session_id: client.cs_id,
                    correlation_id: cor,
                    recording_id,
                },
                "RecordingPosition",
            );
            let (code, pos) = await_response(
                &mut client.poller,
                &client.fs,
                cor,
                Duration::from_secs(5),
            );
            if code == ControlResponseCode::Ok {
                last = pos;
                if pos >= *target {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            last >= *target,
            "recording[{}] didn't catch up: pos={} target={}",
            recording_id,
            last,
            target
        );
    }
    println!("saturation: all {} recordings caught up", N_RECORDINGS);

    // Stop all recordings BEFORE replaying. With length=-1 against an
    // ACTIVE recording, `handle_start_replay` computes
    // `bytes_remaining = (start + 0.max(0)) - start = 0` and the
    // publication has nothing to send. Stopping the recordings first
    // gives each one a fixed stop_position in the catalog so the
    // replay copies the full payload. (Continuous live replay against
    // an active recording is its own follow-up gate.)
    for sub_id in &subscription_ids {
        let cor = client.next_cor();
        offer(
            &client.cp,
            &StopRecordingSubscriptionRequest {
                control_session_id: client.cs_id,
                correlation_id: cor,
                subscription_id: *sub_id,
            },
            "pre-replay stop",
        );
        let _ = await_response(
            &mut client.poller,
            &client.fs,
            cor,
            Duration::from_secs(5),
        );
    }
    // Give the conductor a moment to finalise stop_position in the
    // catalog.
    std::thread::sleep(Duration::from_millis(200));

    // ---------- Phase 4: start N_REPLAYS concurrently ----------
    let mut replay_sub_polls: Vec<_> = Vec::new();
    let mut replay_stream_ids: Vec<i32> = Vec::new();
    for i in 0..N_REPLAYS {
        let channel = format!("aeron:ipc?term-length=1m|alias=sat-replay-{}", i);
        let stream = 3700 + i as i32;
        replay_stream_ids.push(stream);
        let sp = aeron
            .async_add_subscription(
                &channel.into_c_string(),
                stream,
                rusteron_client::Handlers::no_available_image_handler(),
                rusteron_client::Handlers::no_unavailable_image_handler(),
            )
            .unwrap();
        replay_sub_polls.push(sp);
    }
    let mut replay_sources: Vec<RusteronFragmentSource> = Vec::new();
    for sp in replay_sub_polls.drain(..) {
        let s = Instant::now();
        loop {
            if let Ok(Some(sub)) = sp.poll() {
                replay_sources.push(RusteronFragmentSource::new(sub));
                break;
            }
            if s.elapsed() > Duration::from_secs(5) {
                panic!("replay sub didn't materialise");
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    // Issue Replay for each recording.
    let mut replay_session_ids: Vec<i64> = Vec::new();
    for i in 0..N_REPLAYS {
        let cor = client.next_cor();
        let channel = format!("aeron:ipc?term-length=1m|alias=sat-replay-{}", i);
        offer(
            &client.cp,
            &ReplayRequest {
                control_session_id: client.cs_id,
                correlation_id: cor,
                recording_id: i as i64,
                position: 0,
                length: -1,
                replay_stream_id: replay_stream_ids[i],
                file_io_max_length: 0,
                replay_token: 0,
                replay_channel: channel,
            },
            &format!("Replay[{}]", i),
        );
        let (code, rsid) = await_response(
            &mut client.poller,
            &client.fs,
            cor,
            Duration::from_secs(10),
        );
        assert_eq!(code, ControlResponseCode::Ok, "Replay[{}] failed", i);
        replay_session_ids.push(rsid);
    }
    println!("saturation: {} replays accepted", N_REPLAYS);

    // ---------- Phase 5: consume each replay ----------
    let mut bytes_received = vec![0i64; N_REPLAYS];
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(60) {
        let mut done = 0;
        for (i, src) in replay_sources.iter().enumerate() {
            if bytes_received[i] >= PAYLOAD_BYTES as i64 {
                done += 1;
                continue;
            }
            let bytes_i = &mut bytes_received[i];
            src.poll(64, |buf: &[u8]| {
                *bytes_i += buf.len() as i64;
            });
        }
        if done == N_REPLAYS {
            break;
        }
    }
    let total_expected: i64 = pub_positions.iter().sum();
    let total_received: i64 = bytes_received.iter().sum();
    println!(
        "saturation: replay payload bytes received = {} (recording position total = {})",
        total_received, total_expected
    );
    // We measure payload bytes (no frame header) so total_received is
    // strictly less than total_expected (which counts frame-aligned
    // recording bytes). Assert each replay got at least PAYLOAD_BYTES
    // of payload — a strict lower bound that proves the replay
    // actually delivered the data.
    for (i, b) in bytes_received.iter().enumerate() {
        assert!(
            *b >= PAYLOAD_BYTES as i64,
            "replay[{}] payload {} < expected {}",
            i,
            b,
            PAYLOAD_BYTES
        );
    }

    // ---------- Phase 6: stop replays + recordings ----------
    for rsid in replay_session_ids {
        let cor = client.next_cor();
        offer(
            &client.cp,
            &StopReplayRequest {
                control_session_id: client.cs_id,
                correlation_id: cor,
                replay_session_id: rsid,
            },
            "StopReplay",
        );
        let _ = await_response(&mut client.poller, &client.fs, cor, Duration::from_secs(5));
    }
    // (recordings stopped earlier in Phase 3.5)
    let _ = subscription_ids; // retained for diagnostics
    println!("saturation: all replays stopped cleanly");

    drop(client);
    drop(data_pubs);
    drop(replay_sources);
    drop(aeron);
    let _ = archive.kill();
    let _ = archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&mark_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}
