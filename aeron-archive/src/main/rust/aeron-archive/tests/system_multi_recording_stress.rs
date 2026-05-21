//! Stress test for multi-recording DEDICATED-mode operation.
//!
//! Until now the only multi-stream coverage we had was at the catalog
//! unit level. This test drives N concurrent recordings + publishers
//! against the live archive-server (DEDICATED mode), then asserts:
//!
//! 1. All N recordings reach their published byte position (no data
//!    loss, no head-of-line blocking by one slow stream).
//! 2. The conductor remained responsive (RecordingPosition queries
//!    return promptly).
//! 3. Stopping a subset mid-flight does not affect the rest.
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_multi_recording_stress -- --ignored --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, StartRecordingRequest,
    StopRecordingSubscriptionRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;
// `N_RECORDINGS = 8` was the previous fanout; bumped to 32 so the
// test surfaces any `recordings: Mutex<Vec<...>>` contention or
// per-image counter-allocation bottleneck under realistic load.
const N_RECORDINGS: usize = 32;
const MSGS_PER_STREAM: usize = 1024;
const MSG_SIZE: usize = 1024;

struct Server {
    child: Child,
    aeron_dir: String,
    archive_dir: String,
}

impl Server {
    fn launch(aeron_dir: &str, archive_dir: &str, control: &str) -> Self {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        let mut cmd = Command::new(bin);
        cmd.arg(format!("-Daeron.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.dir={}", archive_dir))
            .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
            .arg(format!("-Daeron.archive.control.channel={}", control))
            .arg("-Daeron.archive.control.stream.id=10")
            .arg(format!(
                "-Daeron.archive.max.concurrent.recordings={}",
                N_RECORDINGS + 2
            ))
            .arg("-Daeron.archive.threading.mode=DEDICATED")
            .arg("-Daeron.archive.segment.file.length=67108864")
            .arg("-Daeron.archive.file.sync.level=0")
            .arg("-Daeron.archive.recording.events.enabled=false")
            .arg("-Daeron.term.buffer.length=1m")
            .arg("-Daeron.ipc.term.buffer.length=1m")
            .arg("-Daeron.dir.delete.on.start=true")
            .arg("-Daeron.dir.delete.on.shutdown=true")
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .env("RUST_LOG", "warn");
        Self {
            child: cmd.spawn().expect("spawn"),
            aeron_dir: aeron_dir.into(),
            archive_dir: archive_dir.into(),
        }
    }
    fn await_mark(&self) {
        let p = format!("{}/archive-mark.dat", self.aeron_dir);
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(15) {
            if let Ok(m) = std::fs::metadata(&p) {
                if m.len() >= MARK_HEADER_LEN {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("mark file");
    }
    fn shutdown(mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.archive_dir);
    }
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
impl_encodable!(StopRecordingSubscriptionRequest);
impl_encodable!(RecordingPositionRequest);

fn offer<E: Encodable>(cp: &RusteronControlPublication, req: &E, name: &str) {
    let mut buf = vec![0u8; req.encoded_length().max(256)];
    let n = req.encode(&mut buf);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(3) {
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

#[test]
#[ignore = "spawns archive-server + 8 concurrent recordings"]
fn multi_recording_dedicated_stress() {
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-multi-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-multi-{}-arc", now);
    let control = "aeron:ipc?term-length=1m";

    let server = Server::launch(&aeron_dir, &archive_dir, control);
    server.await_mark();

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

    let resp_channel = "aeron:ipc?term-length=1m|alias=multi-resp";
    let resp_stream = 99;

    let ctrl_poll = aeron
        .async_add_publication(&control.to_string().into_c_string(), 10)
        .unwrap();
    let resp_poll = aeron
        .async_add_subscription(
            &resp_channel.to_string().into_c_string(),
            resp_stream,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();

    // Bring up control pub + resp sub.
    let start = Instant::now();
    let (mut control_pub, mut resp_sub) = (None, None);
    while start.elapsed() < Duration::from_secs(5) {
        if control_pub.is_none() {
            if let Ok(Some(p)) = ctrl_poll.poll() {
                control_pub = Some(p);
            }
        }
        if resp_sub.is_none() {
            if let Ok(Some(s)) = resp_poll.poll() {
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
    while !control_pub.is_connected() && start.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(control_pub.is_connected());

    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);

    // Connect.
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
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    // Open data publications and StartRecording for each.
    let mut data_pubs = Vec::new();
    let mut sub_ids = Vec::new();
    for i in 0..N_RECORDINGS {
        let data_channel = format!("aeron:ipc?term-length=1m|alias=multi-data-{}", i);
        let stream = 3000 + i as i32;
        let pp = aeron
            .async_add_publication(&data_channel.clone().into_c_string(), stream)
            .unwrap();
        let start = Instant::now();
        let mut pub_ = None;
        while start.elapsed() < Duration::from_secs(5) {
            if let Ok(Some(p)) = pp.poll() {
                pub_ = Some(p);
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        let pub_ = pub_.expect("data pub");

        cid += 1;
        offer(
            &cp,
            &StartRecordingRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                stream_id: stream,
                source_location: SourceLocation::Local,
                channel: data_channel,
            },
            "start_recording",
        );
        let (code, sub_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
        assert_eq!(code, ControlResponseCode::Ok, "StartRecording #{}", i);

        // Wait for the archive's subscription to be in place.
        let start = Instant::now();
        while !pub_.is_connected() && start.elapsed() < Duration::from_secs(5) {
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(pub_.is_connected(), "data pub #{} not connected", i);

        data_pubs.push(pub_);
        sub_ids.push(sub_id);
    }

    // Publish MSGS_PER_STREAM × MSG_SIZE bytes per stream, round-robin.
    let payload = vec![0xCDu8; MSG_SIZE];
    let pub_start = Instant::now();
    for msg_idx in 0..MSGS_PER_STREAM {
        for (stream_idx, pub_) in data_pubs.iter().enumerate() {
            let start = Instant::now();
            loop {
                let r = pub_.offer(
                    &payload,
                    rusteron_client::Handlers::no_reserved_value_supplier_handler(),
                );
                if r > 0 {
                    break;
                }
                if start.elapsed() > Duration::from_secs(2) {
                    panic!("stream {} msg {} offer timed out", stream_idx, msg_idx);
                }
                std::hint::spin_loop();
            }
        }
    }
    let pub_elapsed = pub_start.elapsed();

    // Capture publisher positions, then poll RecordingPosition for each.
    let publisher_positions: Vec<i64> = data_pubs.iter().map(|p| p.position()).collect();

    // recording_ids are assigned in StartRecording order: 0..N_RECORDINGS.
    let catchup_start = Instant::now();
    let mut caught_up = [false; N_RECORDINGS];
    while !caught_up.iter().all(|c| *c) && catchup_start.elapsed() < Duration::from_secs(20) {
        for i in 0..N_RECORDINGS {
            if caught_up[i] {
                continue;
            }
            cid += 1;
            offer(
                &cp,
                &RecordingPositionRequest {
                    control_session_id: cs_id,
                    correlation_id: cid,
                    recording_id: i as i64,
                },
                "recording_position",
            );
            let (code, pos) = await_response(&mut poller, &fs, cid, Duration::from_secs(2));
            if code == ControlResponseCode::Ok && pos >= publisher_positions[i] {
                caught_up[i] = true;
            }
        }
        if !caught_up.iter().all(|c| *c) {
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let catchup_elapsed = catchup_start.elapsed();

    println!();
    println!("=== multi_recording_dedicated_stress ===");
    println!(" recordings          : {}", N_RECORDINGS);
    println!(" msgs per stream     : {}", MSGS_PER_STREAM);
    println!(" msg size            : {} bytes", MSG_SIZE);
    println!(" publish elapsed     : {:.2} s", pub_elapsed.as_secs_f64());
    println!(
        " catchup elapsed     : {:.2} s",
        catchup_elapsed.as_secs_f64()
    );
    for (i, pos) in publisher_positions.iter().enumerate() {
        println!(" stream {} pub_pos={} caught_up={}", i, pos, caught_up[i]);
    }

    assert!(
        caught_up.iter().all(|c| *c),
        "not all recordings caught up within timeout: {:?}",
        caught_up
    );

    // Stop a subset (half) mid-life and verify the rest survive.
    for (i, sub_id) in sub_ids.iter().enumerate().take(N_RECORDINGS / 2) {
        cid += 1;
        offer(
            &cp,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                subscription_id: *sub_id,
            },
            "stop_recording_subscription",
        );
        let (code, _) = await_response(&mut poller, &fs, cid, Duration::from_secs(3));
        assert_eq!(code, ControlResponseCode::Ok, "stop #{}", i);
    }

    // Publish another batch on the surviving streams only.
    for msg_idx in 0..256 {
        for (stream_idx, pub_) in data_pubs.iter().enumerate().skip(N_RECORDINGS / 2) {
            let start = Instant::now();
            loop {
                let r = pub_.offer(
                    &payload,
                    rusteron_client::Handlers::no_reserved_value_supplier_handler(),
                );
                if r > 0 {
                    break;
                }
                if start.elapsed() > Duration::from_secs(2) {
                    panic!(
                        "post-stop stream {} msg {} offer timed out",
                        stream_idx, msg_idx
                    );
                }
                std::hint::spin_loop();
            }
        }
    }

    // Confirm survivors caught up to their new positions.
    let after_positions: Vec<i64> = data_pubs.iter().map(|p| p.position()).collect();
    let recheck_start = Instant::now();
    let mut done_recheck = [false; N_RECORDINGS];
    let survivors = N_RECORDINGS / 2..N_RECORDINGS;
    while !survivors.clone().all(|i| done_recheck[i])
        && recheck_start.elapsed() < Duration::from_secs(15)
    {
        for i in survivors.clone() {
            if done_recheck[i] {
                continue;
            }
            cid += 1;
            offer(
                &cp,
                &RecordingPositionRequest {
                    control_session_id: cs_id,
                    correlation_id: cid,
                    recording_id: i as i64,
                },
                "recording_position",
            );
            let (code, pos) = await_response(&mut poller, &fs, cid, Duration::from_secs(2));
            if code == ControlResponseCode::Ok && pos >= after_positions[i] {
                done_recheck[i] = true;
            }
        }
        if !survivors.clone().all(|i| done_recheck[i]) {
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    for i in survivors.clone() {
        assert!(done_recheck[i], "survivor stream {} did not catch up", i);
    }

    // Stop the rest.
    for (i, sub_id) in sub_ids.iter().enumerate().skip(N_RECORDINGS / 2) {
        cid += 1;
        offer(
            &cp,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                subscription_id: *sub_id,
            },
            "stop_recording_subscription",
        );
        let (code, _) = await_response(&mut poller, &fs, cid, Duration::from_secs(3));
        assert_eq!(code, ControlResponseCode::Ok, "stop survivor #{}", i);
    }

    drop(cp);
    drop(fs);
    drop(data_pubs);
    drop(aeron);
    server.shutdown();
}
