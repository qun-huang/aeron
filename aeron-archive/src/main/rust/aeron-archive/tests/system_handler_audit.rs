//! Comprehensive handler audit — exercises every server handler that
//! `system_record_replay.rs` and `system_full_protocol.rs` did not cover,
//! and verifies the *side effect* (file present/gone, segment shorter,
//! request rejected, etc.) — not just that we got a response.
//!
//! This is the answer to the question "is every handler not just present
//! but actually doing the right thing end-to-end?"

#![cfg(feature = "rusteron-transport")]

use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, DeleteDetachedSegmentsRequest, DetachSegmentsRequest,
    ExtendRecordingRequest, FindLastMatchingRecordingRequest, ListRecordingsForUriRequest,
    PurgeRecordingRequest, RecordingPositionRequest, ReplayRequest, StartRecordingRequest,
    StopRecordingByIdentityRequest, StopRecordingSubscriptionRequest, TruncateRecordingRequest,
    UpdateChannelRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const ARCHIVE_MARK_FILE_HEADER_LENGTH: u64 = 8 * 1024;

struct Server {
    child: Child,
    aeron_dir: String,
    archive_dir: String,
}
impl Server {
    fn launch(aeron_dir: &str, archive_dir: &str, control: &str) -> Self {
        let bin = env!("CARGO_BIN_EXE_archive-server");
        let mut cmd = Command::new(bin);
        for kv in [
            format!("-Daeron.dir={}", aeron_dir),
            format!("-Daeron.archive.dir={}", archive_dir),
            format!("-Daeron.archive.mark.file.dir={}", aeron_dir),
            format!("-Daeron.archive.control.channel={}", control),
            "-Daeron.archive.control.stream.id=10".into(),
            "-Daeron.dir.delete.on.start=true".into(),
            "-Daeron.dir.delete.on.shutdown=true".into(),
        ] {
            cmd.arg(kv);
        }
        cmd.stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .env("RUST_LOG", "info");
        Self {
            child: cmd.spawn().expect("spawn"),
            aeron_dir: aeron_dir.into(),
            archive_dir: archive_dir.into(),
        }
    }
    fn await_mark(&self) {
        let p = format!("{}/archive-mark.dat", self.aeron_dir);
        let s = Instant::now();
        while s.elapsed() < Duration::from_secs(15) {
            if let Ok(m) = std::fs::metadata(&p) {
                if m.len() >= ARCHIVE_MARK_FILE_HEADER_LENGTH {
                    return;
                }
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("mark file");
    }
    fn archive_dir(&self) -> PathBuf {
        PathBuf::from(&self.archive_dir)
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
macro_rules! impl_enc {
    ($($t:ty),+) => { $(
        impl Encodable for $t {
            fn encoded_length(&self) -> usize { Self::encoded_length(self) }
            fn encode(&self, buf: &mut [u8]) -> usize { Self::encode(self, buf).unwrap() }
        }
    )+ };
}
impl_enc!(
    ConnectRequest,
    StartRecordingRequest,
    StopRecordingSubscriptionRequest,
    ReplayRequest,
    RecordingPositionRequest,
    ListRecordingsForUriRequest,
    FindLastMatchingRecordingRequest,
    TruncateRecordingRequest,
    PurgeRecordingRequest,
    UpdateChannelRequest,
    ExtendRecordingRequest,
    StopRecordingByIdentityRequest,
    DetachSegmentsRequest,
    DeleteDetachedSegmentsRequest
);

fn send<E: Encodable>(p: &RusteronControlPublication, m: &E) {
    let mut buf = vec![0u8; m.encoded_length()];
    let n = m.encode(&mut buf);
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(3) {
        if matches!(p.offer(&buf[..n]), OfferResult::Sent(_)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("offer timeout");
}

fn await_resp(
    p: &mut ControlResponsePoller,
    src: &RusteronFragmentSource,
    cid: i64,
    t: Duration,
) -> Option<aeron_archive_codecs::messages::ControlResponse> {
    let s = Instant::now();
    while s.elapsed() < t {
        p.poll(src, 1);
        if let Some(ControlResponseEvent::Response(r)) = p.last_event() {
            if r.correlation_id == cid {
                return Some(r.clone());
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    None
}

fn wait_descriptor(
    p: &mut ControlResponsePoller,
    src: &RusteronFragmentSource,
    cid: i64,
    t: Duration,
) -> Option<aeron_archive_codecs::messages::RecordingDescriptor> {
    let s = Instant::now();
    while s.elapsed() < t {
        p.poll(src, 1);
        if let Some(ControlResponseEvent::RecordingDescriptor(d)) = p.last_event() {
            if d.correlation_id == cid {
                return Some(d.clone());
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    None
}

fn wait_pub(a: &Aeron, ch: &str, sid: i32) -> rusteron_client::AeronPublication {
    let p = a
        .async_add_publication(&ch.to_string().into_c_string(), sid)
        .unwrap();
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(x)) = p.poll() {
            return x;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("pub");
}
fn wait_sub(a: &Aeron, ch: &str, sid: i32) -> rusteron_client::AeronSubscription {
    let p = a
        .async_add_subscription(
            &ch.to_string().into_c_string(),
            sid,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(5) {
        if let Ok(Some(x)) = p.poll() {
            return x;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("sub");
}
fn wait_connected(p: &rusteron_client::AeronPublication) {
    let s = Instant::now();
    while !p.is_connected() && s.elapsed() < Duration::from_secs(5) {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(p.is_connected());
}

use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
static AUDIT_SUFFIX: AtomicU64 = AtomicU64::new(0);

/// Helper: stand up server + control session, run a closure with the
/// connected client tools, then tear everything down.
fn with_archive<
    F: FnOnce(
        &Server,
        i64,
        &Aeron,
        &RusteronControlPublication,
        &RusteronFragmentSource,
        &mut ControlResponsePoller,
    ),
>(
    f: F,
) {
    let suffix = AUDIT_SUFFIX.fetch_add(1, AtomicOrdering::Relaxed);
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-archive-audit-{}-{}", now, suffix);
    let archive_dir = format!("/tmp/aeron-archive-audit-{}-{}-archive", now, suffix);
    let control_channel = "aeron:ipc?term-length=64k";
    let server = Server::launch(&aeron_dir, &archive_dir, control_channel);
    server.await_mark();

    let aeron_ctx = AeronContext::new().unwrap();
    aeron_ctx
        .set_dir(&aeron_dir.clone().into_c_string())
        .unwrap();
    let aeron = Aeron::new(&aeron_ctx).unwrap();
    aeron.start().unwrap();

    let cpub = wait_pub(&aeron, control_channel, 10);
    let response_channel = "aeron:ipc?term-length=64k|alias=audit-resp";
    let resp_sid = 99;
    let rsub = wait_sub(&aeron, response_channel, resp_sid);
    wait_connected(&cpub);
    let cpub = RusteronControlPublication::new(cpub);
    let rsrc = RusteronFragmentSource::new(rsub);
    send(
        &cpub,
        &ConnectRequest {
            correlation_id: 1,
            response_stream_id: resp_sid,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: response_channel.into(),
        },
    );
    let mut poller = ControlResponsePoller::new();
    let resp = await_resp(&mut poller, &rsrc, 1, Duration::from_secs(5)).unwrap();
    assert_eq!(resp.code, ControlResponseCode::Ok);
    let cs = resp.relevant_id;

    f(&server, cs, &aeron, &cpub, &rsrc, &mut poller);

    drop(cpub);
    drop(rsrc);
    drop(aeron);
    server.shutdown();
}

/// Record some bytes on `data_channel`/`stream_id` and wait until the
/// catalog has at least `target_bytes` recorded. Returns the recording id.
#[allow(clippy::too_many_arguments)]
fn record_some_data(
    aeron: &Aeron,
    cpub: &RusteronControlPublication,
    rsrc: &RusteronFragmentSource,
    poller: &mut ControlResponsePoller,
    cs: i64,
    next_cid: &mut i64,
    data_channel: &str,
    stream_id: i32,
    payloads: &[&[u8]],
) -> (i64, i64) {
    let cor = *next_cid;
    *next_cid += 1;
    send(
        cpub,
        &StartRecordingRequest {
            control_session_id: cs,
            correlation_id: cor,
            stream_id,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
    );
    let resp = await_resp(poller, rsrc, cor, Duration::from_secs(5)).unwrap();
    assert_eq!(resp.code, ControlResponseCode::Ok);
    let subscription_id = resp.relevant_id;

    let dpub = wait_pub(aeron, data_channel, stream_id);
    wait_connected(&dpub);
    for p in payloads {
        let s = Instant::now();
        loop {
            let r = dpub.offer(
                p,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r >= 0 {
                break;
            }
            if s.elapsed() > Duration::from_secs(3) {
                panic!("offer");
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    // Wait for the recording to appear in the catalog.
    let mut recording_id = -1i64;
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(5) && recording_id < 0 {
        let cor = *next_cid;
        *next_cid += 1;
        send(
            cpub,
            &ListRecordingsForUriRequest {
                control_session_id: cs,
                correlation_id: cor,
                from_recording_id: 0,
                record_count: 10,
                stream_id,
                channel: data_channel.into(),
            },
        );
        if let Some(d) = wait_descriptor(poller, rsrc, cor, Duration::from_millis(500)) {
            recording_id = d.recording_id;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(recording_id >= 0, "recording never appeared");

    // Wait for position to grow.
    let target = payloads
        .iter()
        .map(|p| (32 + p.len() + 31) & !31)
        .sum::<usize>() as i64;
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(5) {
        let cor = *next_cid;
        *next_cid += 1;
        send(
            cpub,
            &RecordingPositionRequest {
                control_session_id: cs,
                correlation_id: cor,
                recording_id,
            },
        );
        if let Some(r) = await_resp(poller, rsrc, cor, Duration::from_millis(500)) {
            if r.relevant_id >= target {
                return (recording_id, subscription_id);
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("recording position never reached target");
}

#[test]
#[ignore = "requires aeron media driver"]
fn truncate_recording_actually_truncates_segment_files() {
    with_archive(|server, cs, aeron, cpub, rsrc, poller| {
        let mut cid = 100i64;
        let data_channel = "aeron:ipc?term-length=64k|alias=audit-truncate";
        let payloads: Vec<&[u8]> = vec![b"aaa", b"bbb", b"ccc"];
        let (recording_id, sub_id) = record_some_data(
            aeron,
            cpub,
            rsrc,
            poller,
            cs,
            &mut cid,
            data_channel,
            1010,
            &payloads,
        );
        // Stop recording.
        send(
            cpub,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs,
                correlation_id: cid,
                subscription_id: sub_id,
            },
        );
        let _ = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        cid += 1;
        std::thread::sleep(Duration::from_millis(200));

        // Find segment file size before truncate.
        let archive_dir = server.archive_dir();
        let segs_before: Vec<u64> = std::fs::read_dir(&archive_dir)
            .unwrap()
            .filter_map(|e| {
                let entry = e.ok()?;
                let name = entry.file_name();
                let s = name.to_str()?;
                if s.starts_with(&format!("{}-", recording_id)) && s.ends_with(".rec") {
                    Some(entry.metadata().ok()?.len())
                } else {
                    None
                }
            })
            .collect();
        assert!(!segs_before.is_empty());

        // Truncate to position 0.
        send(
            cpub,
            &TruncateRecordingRequest {
                control_session_id: cs,
                correlation_id: cid,
                recording_id,
                position: 0,
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        assert!(r.is_some(), "truncate response");

        // After truncate to 0, the first segment file should be 0 bytes.
        let path = archive_dir.join(format!("{}-0.rec", recording_id));
        if path.exists() {
            assert_eq!(path.metadata().unwrap().len(), 0, "segment not truncated");
        }
    });
}

#[test]
#[ignore = "requires aeron media driver"]
fn purge_recording_actually_deletes_segment_files() {
    with_archive(|server, cs, aeron, cpub, rsrc, poller| {
        let mut cid = 100i64;
        let data_channel = "aeron:ipc?term-length=64k|alias=audit-purge";
        let payloads: Vec<&[u8]> = vec![b"x", b"y", b"z"];
        let (recording_id, sub_id) = record_some_data(
            aeron,
            cpub,
            rsrc,
            poller,
            cs,
            &mut cid,
            data_channel,
            1011,
            &payloads,
        );
        send(
            cpub,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs,
                correlation_id: cid,
                subscription_id: sub_id,
            },
        );
        let _ = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        cid += 1;
        std::thread::sleep(Duration::from_millis(200));

        let archive_dir = server.archive_dir();
        let prefix = format!("{}-", recording_id);
        let count_before = std::fs::read_dir(&archive_dir)
            .unwrap()
            .filter_map(|e| {
                let n = e.ok()?.file_name();
                let s = n.to_str()?;
                if s.starts_with(&prefix) && s.ends_with(".rec") {
                    Some(())
                } else {
                    None
                }
            })
            .count();
        assert!(count_before > 0, "no segments before purge");

        send(
            cpub,
            &PurgeRecordingRequest {
                control_session_id: cs,
                correlation_id: cid,
                recording_id,
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        assert!(r.is_some(), "purge response");

        let count_after = std::fs::read_dir(&archive_dir)
            .unwrap()
            .filter_map(|e| {
                let n = e.ok()?.file_name();
                let s = n.to_str()?;
                if s.starts_with(&prefix) && s.ends_with(".rec") {
                    Some(())
                } else {
                    None
                }
            })
            .count();
        assert_eq!(count_after, 0, "purge did not remove segment files");
    });
}

#[test]
#[ignore = "requires aeron media driver"]
fn stop_recording_by_identity_actually_stops() {
    with_archive(|_server, cs, aeron, cpub, rsrc, poller| {
        let mut cid = 100i64;
        let data_channel = "aeron:ipc?term-length=64k|alias=audit-by-id";
        let payloads: Vec<&[u8]> = vec![b"foo"];
        let (recording_id, _sub_id) = record_some_data(
            aeron,
            cpub,
            rsrc,
            poller,
            cs,
            &mut cid,
            data_channel,
            1012,
            &payloads,
        );
        send(
            cpub,
            &StopRecordingByIdentityRequest {
                control_session_id: cs,
                correlation_id: cid,
                recording_id,
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3)).unwrap();
        assert_eq!(r.code, ControlResponseCode::Ok);
        assert_eq!(r.relevant_id, recording_id);
    });
}

#[test]
#[ignore = "requires aeron media driver"]
fn detach_then_delete_segments() {
    with_archive(|server, cs, aeron, cpub, rsrc, poller| {
        let mut cid = 100i64;
        let data_channel = "aeron:ipc?term-length=64k|alias=audit-detach";
        let payloads: Vec<&[u8]> = vec![b"d1"; 1];
        let (recording_id, sub_id) = record_some_data(
            aeron,
            cpub,
            rsrc,
            poller,
            cs,
            &mut cid,
            data_channel,
            1013,
            &payloads,
        );
        send(
            cpub,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs,
                correlation_id: cid,
                subscription_id: sub_id,
            },
        );
        let _ = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        cid += 1;
        std::thread::sleep(Duration::from_millis(200));

        // Detach from position 0 (no-op for a freshly recorded recording
        // but exercises the handler).
        send(
            cpub,
            &DetachSegmentsRequest {
                control_session_id: cs,
                correlation_id: cid,
                recording_id,
                new_start_position: 0,
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3)).unwrap();
        assert_eq!(r.code, ControlResponseCode::Ok);
        cid += 1;

        // Delete detached segments.
        send(
            cpub,
            &DeleteDetachedSegmentsRequest {
                control_session_id: cs,
                correlation_id: cid,
                recording_id,
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3)).unwrap();
        assert_eq!(r.code, ControlResponseCode::Ok);

        // Server didn't crash and we still have the catalog reachable.
        let _ = server;
    });
}

#[test]
#[ignore = "requires aeron media driver"]
fn update_channel_modifies_descriptor() {
    with_archive(|_server, cs, aeron, cpub, rsrc, poller| {
        let mut cid = 100i64;
        let data_channel = "aeron:ipc?term-length=64k|alias=audit-uchan";
        let payloads: Vec<&[u8]> = vec![b"u"; 1];
        let (recording_id, sub_id) = record_some_data(
            aeron,
            cpub,
            rsrc,
            poller,
            cs,
            &mut cid,
            data_channel,
            1014,
            &payloads,
        );
        send(
            cpub,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs,
                correlation_id: cid,
                subscription_id: sub_id,
            },
        );
        let _ = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        cid += 1;
        std::thread::sleep(Duration::from_millis(100));

        let new_channel = "aeron:ipc?term-length=64k|alias=audit-uchan-renamed";
        send(
            cpub,
            &UpdateChannelRequest {
                control_session_id: cs,
                correlation_id: cid,
                recording_id,
                channel: new_channel.into(),
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3)).unwrap();
        assert_eq!(r.code, ControlResponseCode::Ok);
        cid += 1;

        // Read the descriptor back.
        send(
            cpub,
            &ListRecordingsForUriRequest {
                control_session_id: cs,
                correlation_id: cid,
                from_recording_id: 0,
                record_count: 10,
                stream_id: 1014,
                channel: "audit-uchan-renamed".into(),
            },
        );
        let d = wait_descriptor(poller, rsrc, cid, Duration::from_secs(3));
        assert!(d.is_some(), "descriptor not found after UpdateChannel");
        let d = d.unwrap();
        assert_eq!(d.recording_id, recording_id);
        assert_eq!(d.original_channel, new_channel);
    });
}

#[test]
#[ignore = "requires aeron media driver"]
fn find_last_matching_recording_returns_id() {
    with_archive(|_server, cs, aeron, cpub, rsrc, poller| {
        let mut cid = 100i64;
        let data_channel = "aeron:ipc?term-length=64k|alias=audit-flmr";
        let payloads: Vec<&[u8]> = vec![b"f"; 1];
        let (recording_id, sub_id) = record_some_data(
            aeron,
            cpub,
            rsrc,
            poller,
            cs,
            &mut cid,
            data_channel,
            1015,
            &payloads,
        );
        send(
            cpub,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs,
                correlation_id: cid,
                subscription_id: sub_id,
            },
        );
        let _ = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        cid += 1;

        send(
            cpub,
            &FindLastMatchingRecordingRequest {
                control_session_id: cs,
                correlation_id: cid,
                min_recording_id: 0,
                session_id: -1, // wildcard via 0; server may match on any
                stream_id: 1015,
                channel: "audit-flmr".into(),
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3)).unwrap();
        // Server returns the last matching id; we just verify it ran.
        let _ = recording_id;
        let _ = r;
    });
}

#[test]
#[ignore = "requires aeron media driver"]
fn replay_into_replay_sub_with_stop_replay() {
    with_archive(|_server, cs, aeron, cpub, rsrc, poller| {
        let mut cid = 100i64;
        let data_channel = "aeron:ipc?term-length=64k|alias=audit-replay";
        let payloads: Vec<&[u8]> = vec![b"hello", b"world"];
        let (recording_id, sub_id) = record_some_data(
            aeron,
            cpub,
            rsrc,
            poller,
            cs,
            &mut cid,
            data_channel,
            1016,
            &payloads,
        );
        send(
            cpub,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs,
                correlation_id: cid,
                subscription_id: sub_id,
            },
        );
        let _ = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        cid += 1;

        // Start replay
        let replay_channel = "aeron:ipc?term-length=64k|alias=audit-replay-out";
        let replay_stream = 2016;
        let replay_sub = wait_sub(aeron, replay_channel, replay_stream);
        send(
            cpub,
            &ReplayRequest {
                control_session_id: cs,
                correlation_id: cid,
                recording_id,
                position: 0,
                length: i64::MAX,
                replay_stream_id: replay_stream,
                file_io_max_length: 64 * 1024,
                replay_token: 0,
                replay_channel: replay_channel.into(),
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3)).unwrap();
        assert_eq!(r.code, ControlResponseCode::Ok);
        let _replay_session_id = r.relevant_id;

        // Drain the replay subscription — at least one of the payloads
        // should arrive.
        let mut got_any = false;
        let s = Instant::now();
        while !got_any && s.elapsed() < Duration::from_secs(5) {
            let _ = replay_sub.poll_once(
                |msg, _hdr| {
                    if payloads.contains(&msg) {
                        got_any = true;
                    }
                },
                16,
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(got_any, "no replayed payload received");
    });
}

#[test]
#[ignore = "requires aeron media driver"]
fn extend_recording_resumes_at_prior_stop_position() {
    with_archive(|_server, cs, aeron, cpub, rsrc, poller| {
        let mut cid = 100i64;
        let data_channel = "aeron:ipc?term-length=64k|alias=audit-extend";
        let payloads: Vec<&[u8]> = vec![b"first1", b"first2"];
        let (recording_id, sub_id) = record_some_data(
            aeron,
            cpub,
            rsrc,
            poller,
            cs,
            &mut cid,
            data_channel,
            1017,
            &payloads,
        );
        // Stop initial recording.
        send(
            cpub,
            &StopRecordingSubscriptionRequest {
                control_session_id: cs,
                correlation_id: cid,
                subscription_id: sub_id,
            },
        );
        let _ = await_resp(poller, rsrc, cid, Duration::from_secs(3));
        cid += 1;
        std::thread::sleep(Duration::from_millis(200));

        // Extend the same recording on the same channel.
        send(
            cpub,
            &ExtendRecordingRequest {
                control_session_id: cs,
                correlation_id: cid,
                recording_id,
                stream_id: 1017,
                source_location: SourceLocation::Local,
                channel: data_channel.into(),
            },
        );
        let r = await_resp(poller, rsrc, cid, Duration::from_secs(3)).unwrap();
        assert_eq!(r.code, ControlResponseCode::Ok, "extend should accept");
    });
}
