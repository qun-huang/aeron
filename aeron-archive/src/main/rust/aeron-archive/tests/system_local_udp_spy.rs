//! System test for `SourceLocation::Local` + UDP — verifies the
//! archive actually subscribes via the publication-side spy (the
//! Java behaviour mirrored by `effective_recording_channel`). The
//! existing UDP throughput test uses `SourceLocation::Remote`,
//! which exercises the normal network path; this complements it.
//!
//! Spies on UDP require the publisher to opt in via
//! `spies-simulate-connection=true`; without that flag the publisher
//! refuses to send because no network subscriber is attached. That's
//! Java's contract too. So this test:
//!
//!   1. starts an external aeronmd + archive-server
//!   2. publishes on `aeron:udp?endpoint=localhost:N|spies-simulate-connection=true`
//!   3. sends `StartRecording { source_location: LOCAL }` for that channel
//!   4. asserts the publication becomes "connected" purely through
//!      the archive's spy attaching
//!   5. publishes a small batch and asserts the archive's
//!      RecordingPosition advances past it
//!
//! If the LOCAL→spy rewrite is missing or broken, step 4 times out.

#![cfg(feature = "rusteron-transport")]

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
#[ignore = "spawns external driver + archive-server, UDP loopback, validates LOCAL+UDP→spy"]
fn local_udp_records_via_spy() {
    let now = Aeron::epoch_clock();
    let control_port = pick_port();
    let data_port = pick_port();
    let resp_port = pick_port();

    let aeron_dir = format!("/tmp/aeron-archive-spytest-{}", now);
    let archive_dir = format!("/tmp/aeron-archive-spytest-{}-arc", now);
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", control_port);
    // `ssc=true` is the Aeron URI param key for
    // spies-simulate-connection (see
    // `AERON_URI_SPIES_SIMULATE_CONNECTION_KEY` in aeron_uri.h). With
    // this on the publication, a spy attaching counts as a connected
    // subscriber and the publisher is willing to offer.
    let data_channel = format!(
        "aeron:udp?endpoint=localhost:{}|term-length=1m|ssc=true",
        data_port
    );
    let resp_channel = format!("aeron:udp?endpoint=localhost:{}", resp_port);
    let data_stream = 4801;
    let resp_stream = 99;

    // External media driver.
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

    // archive-server attached to the external driver.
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

    let mark_path = format!("{}/archive-mark.dat", aeron_dir);
    let start = Instant::now();
    let mut attached = false;
    while start.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&mark_path) {
            if m.len() >= MARK_HEADER_LEN {
                attached = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(attached, "archive did not attach to driver");

    // Test client.
    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();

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

    let start = Instant::now();
    let (mut control_pub, mut resp_sub, mut data_pub) = (None, None, None);
    while start.elapsed() < Duration::from_secs(10) {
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

    // Connect.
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
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    // StartRecording with LOCAL — archive must subscribe via spy.
    cid += 1;
    offer(
        &cp,
        &StartRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.clone(),
        },
        "start_recording",
    );
    let (code, _sub_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(
        code,
        ControlResponseCode::Ok,
        "StartRecording(LOCAL) on UDP channel should succeed"
    );

    // The archive should now have attached its spy subscription.
    // With spies-simulate-connection=true on the publication, the
    // publication treats the spy as a connected subscriber and
    // pub.is_connected() returns true.
    let connect_deadline = Instant::now() + Duration::from_secs(15);
    while !data_pub.is_connected() && Instant::now() < connect_deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        data_pub.is_connected(),
        "publication should report connected via spy attachment after LOCAL+UDP StartRecording"
    );

    // Publish some data and verify the archive records it via the
    // spy path. We don't need to pump a lot — proving the recording
    // position advances is enough to validate the path.
    let payload = vec![0xA7u8; 1024];
    let target_msgs = 32;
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
    assert!(pub_pos > 0);

    let mut last_pos: i64 = 0;
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(15) {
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
        let (code, pos) = await_response(&mut poller, &fs, cid, Duration::from_secs(2));
        if code == ControlResponseCode::Ok {
            last_pos = pos;
            if last_pos >= pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    println!(
        "spy recording verified: pub_pos={} archive_pos={}",
        pub_pos, last_pos
    );
    assert!(
        last_pos >= pub_pos,
        "archive position {} did not catch publication position {}",
        last_pos,
        pub_pos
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
}
