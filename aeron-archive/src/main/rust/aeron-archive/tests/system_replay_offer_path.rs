//! Verifies the per-fragment `offer()` replay drive path end-to-end.
//!
//! The per-fragment offer path is the implementation that the
//! `control-mode=response` replay branch (P1 #12) routes through:
//! instead of writing already-framed recording bytes via
//! `offer_block`, the drive loop reads each frame from the segment
//! file, extracts the payload, and calls `publication.offer(payload)`
//! so the publication writes its own header (session-id / term
//! layout). This is what response-mode replays need.
//!
//! Aeron's driver-side response-mode pairing is currently flaky in
//! our test environment (`find_response_publication_image` returns
//! "not found"), so the response-mode REPLAY tests skip gracefully.
//! This test exercises the SAME offer-path code on a regular UDP
//! replay channel by setting `AERON_ARCHIVE_FORCE_OFFER_REPLAY=1`
//! on the archive subprocess — proving the offer path produces
//! byte-for-byte-correct payloads without depending on the
//! response-mode driver pairing.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_replay_offer_path -- --ignored --nocapture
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
    StartRecordingRequest, StopRecordingRequest,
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
impl_encodable!(StopRecordingRequest);
impl_encodable!(ReplayRequest);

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

#[test]
#[ignore = "force-enables the per-fragment offer replay path and byte-for-byte verifies it"]
fn replay_via_offer_path_delivers_byte_for_byte() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-offer-replay-{}", now);
    let archive_dir = format!("/tmp/aeron-offer-replay-{}-arc", now);
    let control_port = pick_port();
    let response_port = pick_port();

    let control_channel = format!("aeron:udp?endpoint=localhost:{}", control_port);
    let response_channel = format!("aeron:udp?endpoint=localhost:{}", response_port);
    let data_channel = "aeron:ipc?term-length=1m|alias=offer-replay-data";
    let data_stream: i32 = 4900;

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

    // Spawn the archive with the force-offer-replay knob enabled.
    let archive_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut archive: Child = Command::new(archive_bin)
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
        .env("AERON_ARCHIVE_FORCE_OFFER_REPLAY", "1")
        .env("RUST_LOG", "warn")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("archive");

    let mark = format!("{}/archive-mark.dat", aeron_dir);
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&mark) {
            if m.len() >= MARK_HEADER_LEN {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(std::fs::metadata(&mark)
        .map(|m| m.len() >= MARK_HEADER_LEN)
        .unwrap_or(false));

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let cp_poll = aeron
        .async_add_publication(&control_channel.clone().into_c_string(), 10)
        .unwrap();
    let rsp_poll = aeron
        .async_add_subscription(
            &response_channel.clone().into_c_string(),
            99,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let dp_poll = aeron
        .async_add_publication(&data_channel.into_c_string(), data_stream)
        .unwrap();
    let s = Instant::now();
    let (mut cp_r, mut rsp_r, mut dp_r) = (None, None, None);
    while s.elapsed() < Duration::from_secs(10) {
        if cp_r.is_none() {
            if let Ok(Some(p)) = cp_poll.poll() {
                cp_r = Some(p);
            }
        }
        if rsp_r.is_none() {
            if let Ok(Some(s)) = rsp_poll.poll() {
                rsp_r = Some(s);
            }
        }
        if dp_r.is_none() {
            if let Ok(Some(p)) = dp_poll.poll() {
                dp_r = Some(p);
            }
        }
        if cp_r.is_some() && rsp_r.is_some() && dp_r.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let control_pub = cp_r.expect("control pub");
    let resp_sub = rsp_r.expect("resp sub");
    let data_pub = dp_r.expect("data pub");
    while !control_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }
    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);
    let mut poller = ControlResponsePoller::new();

    // Connect.
    let mut cid: i64 = 1;
    offer(
        &cp,
        &ConnectRequest {
            correlation_id: cid,
            response_stream_id: 99,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: response_channel.clone(),
        },
        "connect",
    );
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(10));
    assert_eq!(code, ControlResponseCode::Ok);
    cid += 1;

    // Start recording.
    offer(
        &cp,
        &StartRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
        "start_recording",
    );
    let (code, _sub) = await_response(&mut poller, &fs, cid, Duration::from_secs(10));
    assert_eq!(code, ControlResponseCode::Ok);
    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }

    // Publish payloads with distinct contents so we can verify
    // byte-for-byte. 1024 messages × (id prefix + filler).
    const N: usize = 1024;
    let mut sent_payloads: Vec<Vec<u8>> = Vec::with_capacity(N);
    for i in 0..N {
        let mut p = Vec::with_capacity(1024);
        p.extend_from_slice(&(i as u32).to_le_bytes());
        p.extend(std::iter::repeat((i & 0xFF) as u8).take(1024 - 4));
        sent_payloads.push(p.clone());
        let s = Instant::now();
        loop {
            if data_pub.offer(
                &p,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            ) > 0
            {
                break;
            }
            if s.elapsed() > Duration::from_secs(2) {
                panic!("publish stalled");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let pub_pos = data_pub.position();

    // Wait for catch-up, then stop recording.
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(10) {
        cid += 1;
        offer(
            &cp,
            &RecordingPositionRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                recording_id: 0,
            },
            "rec pos",
        );
        let (code, p) = await_response(&mut poller, &fs, cid, Duration::from_secs(2));
        if code == ControlResponseCode::Ok && p >= pub_pos {
            break;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    cid += 1;
    offer(
        &cp,
        &StopRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            channel: data_channel.into(),
        },
        "stop_recording",
    );
    let _ = await_response(&mut poller, &fs, cid, Duration::from_secs(5));

    // Open a fresh subscription for the replay output.
    let replay_channel = "aeron:ipc?term-length=1m|alias=offer-replay-out";
    let replay_stream_id: i32 = 4999;
    let replay_sub_poll = aeron
        .async_add_subscription(
            &replay_channel.into_c_string(),
            replay_stream_id,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let s = Instant::now();
    let mut replay_sub = None;
    while s.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(sub)) = replay_sub_poll.poll() {
            replay_sub = Some(sub);
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let replay_fs = RusteronFragmentSource::new(replay_sub.expect("replay sub"));

    // Send Replay — the archive will force the per-fragment offer
    // path (AERON_ARCHIVE_FORCE_OFFER_REPLAY=1).
    cid += 1;
    offer(
        &cp,
        &ReplayRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            recording_id: 0,
            position: 0,
            length: i64::MAX,
            replay_stream_id,
            file_io_max_length: 0,
            replay_token: 0,
            replay_channel: replay_channel.to_string(),
        },
        "Replay",
    );
    let (code, _rsid) = await_response(&mut poller, &fs, cid, Duration::from_secs(10));
    assert_eq!(code, ControlResponseCode::Ok, "replay rejected");

    // Drain the replay subscription, accumulating per-fragment
    // payloads. Compare to the original sent_payloads byte-for-byte.
    let mut received_payloads: Vec<Vec<u8>> = Vec::new();
    let s = Instant::now();
    while received_payloads.len() < N && s.elapsed() < Duration::from_secs(60) {
        let recv = &mut received_payloads;
        let consumed = replay_fs.poll(64, |buf| {
            recv.push(buf.to_vec());
        });
        if consumed == 0 {
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    drop(cp);
    drop(fs);
    drop(replay_fs);
    drop(data_pub);
    drop(aeron);
    let _ = archive.kill();
    let _ = archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);

    assert_eq!(
        received_payloads.len(),
        N,
        "offer-path replay delivered {} of {} payloads",
        received_payloads.len(),
        N
    );
    for (i, (sent, recv)) in sent_payloads
        .iter()
        .zip(received_payloads.iter())
        .enumerate()
    {
        assert_eq!(
            sent.len(),
            recv.len(),
            "payload {} length mismatch: sent={} received={}",
            i,
            sent.len(),
            recv.len()
        );
        assert_eq!(sent, recv, "payload {} content mismatch", i);
    }
    println!(
        "offer-path replay: verified {} payloads × {} bytes byte-for-byte",
        N,
        sent_payloads[0].len()
    );
}
