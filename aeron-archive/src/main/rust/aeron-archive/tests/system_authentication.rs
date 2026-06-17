//! P1 #8: end-to-end Authenticator coverage.
//!
//! `system_aeron_archive.rs` exercises the Connect / control-session
//! wire path but never sends credentials. The Rust archive ships a
//! port of Java's `SampleAuthenticator`
//! (`server::authentication::SampleAuthenticator`), but until this
//! test landed, the full handshake — `AuthConnectRequest →
//! Challenge response → ChallengeResponse` — wasn't validated end
//! to end.
//!
//! Scenarios (matching `io.aeron.samples.archive.SampleAuthenticator`):
//!   1. credentials = "admin:admin" → server authenticates
//!      immediately, returns OK on the AuthConnectRequest.
//!   2. credentials = "admin:adminC" → server replies with a
//!      `Challenge` event; client responds with "admin:CSadmin"
//!      via `ChallengeResponse`; server replies with OK.
//!   3. credentials = "hacker:1234" → server replies with an
//!      ERROR control response (authentication rejected).
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_authentication -- --ignored --test-threads=1 \
//!       --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{
    AeronArchive, AeronArchiveContext, ControlResponseEvent, ControlResponsePoller,
    NullCredentialsSupplier, StaticCredentialsSupplier,
};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::{
    AuthConnectRequest, ChallengeResponse as ChallengeResponseMsg, ControlResponseCode,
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
impl_encodable!(AuthConnectRequest);
impl_encodable!(ChallengeResponseMsg);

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

fn pick_port() -> u16 {
    use std::net::TcpListener;
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// One auth scenario observation.
#[derive(Debug)]
struct AuthOutcome {
    code: ControlResponseCode,
    relevant_id: i64,
    error_message: String,
    /// `Some(bytes)` if a server-side `Challenge` event was received
    /// during the wait (before any `ControlResponse`).
    challenge: Option<Vec<u8>>,
}

/// Spawn one Rust archive and a single client. Run the closure with
/// (cp, fs, poller) bound to the archive's control channel; tear
/// everything down on exit.
fn with_archive<F>(use_sample_auth: bool, f: F)
where
    F: FnOnce(
        &RusteronControlPublication,
        &RusteronFragmentSource,
        &mut ControlResponsePoller,
        i64,
        &str,
    ),
{
    let now = Aeron::epoch_clock();
    let aeron_dir = format!("/tmp/aeron-auth-{}", now);
    let archive_dir = format!("/tmp/aeron-auth-{}-arc", now);
    let control_port = pick_port();
    let response_port = pick_port();
    let control_channel = format!("aeron:udp?endpoint=localhost:{}", control_port);
    let response_channel = format!("aeron:udp?endpoint=localhost:{}", response_port);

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

    let archive_bin = env!("CARGO_BIN_EXE_archive-server");
    let mut cmd = Command::new(archive_bin);
    cmd.arg(format!("-Daeron.dir={}", aeron_dir))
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
        .arg("-Daeron.archive.threading.mode=DEDICATED");
    if use_sample_auth {
        cmd.arg(
            "-Daeron.archive.authenticator.supplier=\
                 io.aeron.samples.archive.SampleAuthenticatorSupplier",
        );
    }
    let mut archive: Child = cmd
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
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
    let rs_poll = aeron
        .async_add_subscription(
            &response_channel.clone().into_c_string(),
            99,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let s = Instant::now();
    let (mut cp, mut rs) = (None, None);
    while s.elapsed() < Duration::from_secs(10) {
        if cp.is_none() {
            if let Ok(Some(p)) = cp_poll.poll() {
                cp = Some(p);
            }
        }
        if rs.is_none() {
            if let Ok(Some(s)) = rs_poll.poll() {
                rs = Some(s);
            }
        }
        if cp.is_some() && rs.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let control_pub = cp.expect("control pub");
    let resp_sub = rs.expect("resp sub");
    while !control_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }
    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);
    let mut poller = ControlResponsePoller::new();
    // Settle.
    std::thread::sleep(Duration::from_millis(100));

    // Pass a fresh correlation id seed so callers don't collide.
    f(&cp, &fs, &mut poller, 1, &response_channel);

    drop(cp);
    drop(fs);
    drop(aeron);
    let _ = archive.kill();
    let _ = archive.wait();
    let _ = driver.kill();
    let _ = driver.wait();
    let _ = std::fs::remove_dir_all(&archive_dir);
    let _ = std::fs::remove_dir_all(&aeron_dir);
}

/// Drain events from `poller` until a `Response` matching `cor_id`
/// is observed, OR a `Challenge` event is observed. Returns whatever
/// arrived first (along with any prior challenge if applicable).
fn await_auth(
    poller: &mut ControlResponsePoller,
    fs: &RusteronFragmentSource,
    cor_id: i64,
    timeout: Duration,
) -> AuthOutcome {
    let mut challenge: Option<Vec<u8>> = None;
    let start = Instant::now();
    while start.elapsed() < timeout {
        let consumed = poller.poll(fs, 1);
        while let Some(ev) = poller.take_next_event() {
            match ev {
                ControlResponseEvent::Response(r) if r.correlation_id == cor_id => {
                    return AuthOutcome {
                        code: r.code,
                        relevant_id: r.relevant_id,
                        error_message: r.error_message.clone(),
                        challenge,
                    };
                }
                ControlResponseEvent::Challenge(c) if c.correlation_id == cor_id => {
                    challenge = Some(c.encoded_challenge.clone());
                }
                _ => {}
            }
        }
        if consumed == 0 {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    panic!(
        "no auth response for cor_id={} within {:?} (challenge seen: {})",
        cor_id,
        timeout,
        challenge.is_some()
    );
}

#[test]
#[ignore = "spawns 1 driver + 1 archive with SampleAuthenticator wired in"]
fn sample_auth_accepts_no_challenge_credentials() {
    with_archive(true, |cp, fs, poller, cor, response_channel| {
        offer(
            cp,
            &AuthConnectRequest {
                correlation_id: cor,
                response_stream_id: 99,
                version: aeron_archive_codecs::SCHEMA_VERSION as i32,
                response_channel: response_channel.to_string(),
                client_info: "auth-test".to_string(),
                encoded_credentials: b"admin:admin".to_vec(),
            },
            "AuthConnect (admin:admin)",
        );
        let r = await_auth(poller, fs, cor, Duration::from_secs(10));
        assert_eq!(
            r.code,
            ControlResponseCode::Ok,
            "expected OK on admin:admin, got code={:?} msg={:?}",
            r.code,
            r.error_message
        );
        assert!(r.challenge.is_none(), "should not have been challenged");
        assert!(
            r.relevant_id > 0,
            "expected positive control_session_id, got {}",
            r.relevant_id
        );
        println!("auth(admin:admin) → OK cs_id={}", r.relevant_id);
    });
}

#[test]
#[ignore = "spawns 1 driver + 1 archive with SampleAuthenticator wired in"]
fn sample_auth_challenges_and_then_accepts() {
    with_archive(true, |cp, fs, poller, cor, response_channel| {
        offer(
            cp,
            &AuthConnectRequest {
                correlation_id: cor,
                response_stream_id: 99,
                version: aeron_archive_codecs::SCHEMA_VERSION as i32,
                response_channel: response_channel.to_string(),
                client_info: "auth-test".to_string(),
                encoded_credentials: b"admin:adminC".to_vec(),
            },
            "AuthConnect (admin:adminC)",
        );

        // First event should be a Challenge — drain until we see it
        // and capture both the encoded challenge AND the server's
        // allocated control_session_id (carried in the Challenge
        // message, used as the addressing key for ChallengeResponse).
        let mut challenge: Option<(Vec<u8>, i64)> = None;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(10) {
            let consumed = poller.poll(fs, 1);
            while let Some(ev) = poller.take_next_event() {
                if let ControlResponseEvent::Challenge(c) = ev {
                    if c.correlation_id == cor {
                        challenge = Some((c.encoded_challenge.clone(), c.control_session_id));
                    }
                }
            }
            if challenge.is_some() {
                break;
            }
            if consumed == 0 {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        let (challenge_bytes, cs_id) = challenge.expect("server did not issue Challenge");
        assert_eq!(
            challenge_bytes,
            b"challenge!".to_vec(),
            "unexpected challenge payload: {:?}",
            challenge_bytes
        );
        println!(
            "auth(admin:adminC) → Challenge {:?} cs_id={}",
            challenge_bytes, cs_id
        );

        // ChallengeResponse carries the server-allocated cs_id so the
        // archive can route the credentials to the correct session.
        offer(
            cp,
            &ChallengeResponseMsg {
                control_session_id: cs_id,
                correlation_id: cor,
                encoded_credentials: b"admin:CSadmin".to_vec(),
            },
            "ChallengeResponse",
        );

        // Now expect a Response OK.
        let start = Instant::now();
        let mut got = None;
        while start.elapsed() < Duration::from_secs(10) {
            let consumed = poller.poll(fs, 1);
            while let Some(ev) = poller.take_next_event() {
                if let ControlResponseEvent::Response(r) = ev {
                    if r.correlation_id == cor {
                        got = Some(r);
                    }
                }
            }
            if got.is_some() {
                break;
            }
            if consumed == 0 {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
        let r = got.expect("no Response after ChallengeResponse");
        assert_eq!(
            r.code,
            ControlResponseCode::Ok,
            "expected OK after ChallengeResponse, got code={:?} msg={:?}",
            r.code,
            r.error_message
        );
        assert!(r.relevant_id > 0);
        println!(
            "auth(admin:adminC + admin:CSadmin) → OK cs_id={}",
            r.relevant_id
        );
    });
}

#[test]
#[ignore = "spawns 1 driver + 1 archive with SampleAuthenticator wired in"]
fn sample_auth_rejects_bad_credentials() {
    with_archive(true, |cp, fs, poller, cor, response_channel| {
        offer(
            cp,
            &AuthConnectRequest {
                correlation_id: cor,
                response_stream_id: 99,
                version: aeron_archive_codecs::SCHEMA_VERSION as i32,
                response_channel: response_channel.to_string(),
                client_info: "auth-test".to_string(),
                encoded_credentials: b"hacker:1234".to_vec(),
            },
            "AuthConnect (hacker:1234)",
        );
        let r = await_auth(poller, fs, cor, Duration::from_secs(10));
        assert_eq!(
            r.code,
            ControlResponseCode::Error,
            "expected ERROR on bad creds, got code={:?} msg={:?}",
            r.code,
            r.error_message
        );
        assert!(
            r.error_message.to_lowercase().contains("auth")
                || r.error_message.to_lowercase().contains("reject"),
            "error message should mention auth/reject; got: {}",
            r.error_message
        );
        println!("auth(hacker:1234) → ERROR ({:?})", r.error_message);
    });
}

#[test]
#[ignore = "spawns 1 driver + 1 archive with SampleAuthenticator; exercises AeronArchive::connect"]
fn aeron_archive_connect_drives_credentials_supplier_handshake() {
    with_archive(true, |cp, fs, _poller, cor_seed, response_channel| {
        let ctx = AeronArchiveContext {
            control_session_id: 0,
            ..Default::default()
        };
        let mut archive = AeronArchive::new(cp, fs, ctx);
        // Seed the next-correlation-id so the connect's cor_id matches the
        // scaffold's expectations (1) — the harness reserves a fresh range.
        let _ = cor_seed; // semantic compatibility w/ other tests' shape
        let supplier =
            StaticCredentialsSupplier::new(b"admin:adminC".to_vec(), b"admin:CSadmin".to_vec());
        let cs_id = archive
            .connect(
                response_channel,
                99,
                aeron_archive_codecs::SCHEMA_VERSION as i32,
                "rust-credentials-supplier-test",
                supplier,
            )
            .expect("AeronArchive::connect failed");
        assert!(
            cs_id > 0,
            "expected positive controlSessionId, got {}",
            cs_id
        );
        println!(
            "AeronArchive::connect (admin:adminC + admin:CSadmin) -> OK cs_id={}",
            cs_id
        );
        // Followup: close cleanly to make sure the session is real.
        archive.close().expect("close_session should succeed");
    });
}

#[test]
#[ignore = "spawns 1 driver + 1 archive without SampleAuthenticator; NullCredentialsSupplier path"]
fn aeron_archive_connect_with_null_credentials_supplier() {
    with_archive(false, |cp, fs, _poller, _cor_seed, response_channel| {
        let mut archive = AeronArchive::new(cp, fs, AeronArchiveContext::default());
        let cs_id = archive
            .connect(
                response_channel,
                99,
                aeron_archive_codecs::SCHEMA_VERSION as i32,
                "rust-null-cred-test",
                NullCredentialsSupplier,
            )
            .expect("AeronArchive::connect (null supplier) failed");
        assert!(cs_id > 0);
        println!(
            "AeronArchive::connect (NullCredentialsSupplier) -> OK cs_id={}",
            cs_id
        );
        archive.close().expect("close_session should succeed");
    });
}

#[test]
#[ignore = "spawns 1 driver + 1 archive with NullAuthenticator (no auth)"]
fn null_auth_accepts_any_credentials() {
    with_archive(false, |cp, fs, poller, cor, response_channel| {
        offer(
            cp,
            &AuthConnectRequest {
                correlation_id: cor,
                response_stream_id: 99,
                version: aeron_archive_codecs::SCHEMA_VERSION as i32,
                response_channel: response_channel.to_string(),
                client_info: "auth-test".to_string(),
                encoded_credentials: b"whatever".to_vec(),
            },
            "AuthConnect (no authenticator)",
        );
        let r = await_auth(poller, fs, cor, Duration::from_secs(10));
        assert_eq!(
            r.code,
            ControlResponseCode::Ok,
            "NullAuthenticator should always OK; got {:?} msg={:?}",
            r.code,
            r.error_message
        );
        assert!(
            r.challenge.is_none(),
            "no challenge expected without sample auth"
        );
        assert!(r.relevant_id > 0);
    });
}
