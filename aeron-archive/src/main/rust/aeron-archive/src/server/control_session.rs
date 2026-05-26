//! `ControlSession` — port of `io.aeron.archive.ControlSession`.
//!
//! Drives a single client's control session through its lifecycle:
//!
//! ```text
//!   Init → AuthChallenged → AuthRejected
//!   Init → Authenticated → Active → Inactive → Closed
//! ```
//!
//! The session does not itself talk to Aeron — it consumes already-decoded
//! `ControlRequest` values and produces responses via a
//! `ControlResponseProxy`. Wiring to the wire is done by `ControlSessionAdapter`
//! and `ArchiveConductor` in their respective modules.

use crate::error::{ArchiveError, ArchiveResult};
use crate::server::control_response_proxy::ControlResponseProxy;
use crate::server::control_session_adapter::ControlRequest;
use crate::server::publication::RecordingEventsPublication;
use aeron_archive_codecs::messages::ControlResponseCode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlSessionState {
    Init,
    AuthChallenged,
    Authenticated,
    Active,
    Inactive,
    Closed,
    Rejected,
}

/// An authenticator decides whether to accept a connect / challenge response.
pub trait Authenticator: Send {
    fn authenticate(&mut self, encoded_credentials: &[u8]) -> AuthResult;
    fn on_challenge_response(&mut self, encoded_credentials: &[u8]) -> AuthResult;
}

/// Outcome of an authentication step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthResult {
    Authenticated,
    Challenge { encoded_challenge: Vec<u8> },
    Rejected { reason: String },
}

/// Default authenticator that accepts everything (`NullAuthenticator` in
/// Java).
pub struct NullAuthenticator;
impl Authenticator for NullAuthenticator {
    fn authenticate(&mut self, _: &[u8]) -> AuthResult {
        AuthResult::Authenticated
    }
    fn on_challenge_response(&mut self, _: &[u8]) -> AuthResult {
        AuthResult::Authenticated
    }
}

pub struct ControlSession<P: RecordingEventsPublication, A: Authenticator> {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub response_stream_id: i32,
    pub response_channel: String,
    state: ControlSessionState,
    proxy: ControlResponseProxy<P>,
    authenticator: A,
    last_activity_ms: i64,
    /// Used for liveness checks; set on every dispatch.
    pub session_liveness_ms: i64,
}

impl<P: RecordingEventsPublication, A: Authenticator> ControlSession<P, A> {
    pub fn new(
        control_session_id: i64,
        correlation_id: i64,
        response_stream_id: i32,
        response_channel: String,
        proxy: ControlResponseProxy<P>,
        authenticator: A,
        now_ms: i64,
    ) -> Self {
        Self {
            control_session_id,
            correlation_id,
            response_stream_id,
            response_channel,
            state: ControlSessionState::Init,
            proxy,
            authenticator,
            last_activity_ms: now_ms,
            session_liveness_ms: now_ms,
        }
    }

    pub fn state(&self) -> ControlSessionState {
        self.state
    }

    pub fn proxy_mut(&mut self) -> &mut ControlResponseProxy<P> {
        &mut self.proxy
    }

    pub fn close(&mut self) {
        self.state = ControlSessionState::Closed;
    }

    /// Process the `Connect` / `AuthConnect` from the client. Must be called
    /// exactly once during `Init`.
    pub fn on_connect(&mut self, encoded_credentials: &[u8]) -> ArchiveResult<()> {
        if self.state != ControlSessionState::Init {
            return Err(ArchiveError::generic(format!(
                "on_connect called in wrong state: {:?}",
                self.state
            )));
        }
        match self.authenticator.authenticate(encoded_credentials) {
            AuthResult::Authenticated => {
                self.state = ControlSessionState::Authenticated;
                self.proxy.send_ok(
                    self.control_session_id,
                    self.correlation_id,
                    self.control_session_id,
                    // Report the WIRE PROTOCOL version (1.12.0),
                    // not the SBE schema version. Java's AsyncConnect
                    // reads this and decides whether to send a
                    // follow-up ArchiveIdRequest (does so iff
                    // version >= 1.11.0). Reporting 13 here makes
                    // Java think we're an ancient (0.0.13) archive
                    // and replication breaks downstream.
                    crate::version::PROTOCOL_SEMANTIC_VERSION,
                )?;
                self.state = ControlSessionState::Active;
            }
            AuthResult::Challenge { encoded_challenge } => {
                self.state = ControlSessionState::AuthChallenged;
                self.proxy.send_challenge(
                    self.control_session_id,
                    self.correlation_id,
                    crate::version::PROTOCOL_SEMANTIC_VERSION,
                    &encoded_challenge,
                )?;
            }
            AuthResult::Rejected { reason } => {
                self.state = ControlSessionState::Rejected;
                self.proxy.send_error(
                    self.control_session_id,
                    self.correlation_id,
                    crate::error::ErrorCode::AuthenticationRejected as i64,
                    &reason,
                )?;
            }
        }
        Ok(())
    }

    /// Process a `ChallengeResponse` while in `AuthChallenged`.
    pub fn on_challenge_response(&mut self, encoded_credentials: &[u8]) -> ArchiveResult<()> {
        if self.state != ControlSessionState::AuthChallenged {
            return Err(ArchiveError::generic(format!(
                "on_challenge_response called in wrong state: {:?}",
                self.state
            )));
        }
        match self
            .authenticator
            .on_challenge_response(encoded_credentials)
        {
            AuthResult::Authenticated => {
                self.state = ControlSessionState::Active;
                self.proxy.send_ok(
                    self.control_session_id,
                    self.correlation_id,
                    self.control_session_id,
                    // Report the WIRE PROTOCOL version (1.12.0),
                    // not the SBE schema version. Java's AsyncConnect
                    // reads this and decides whether to send a
                    // follow-up ArchiveIdRequest (does so iff
                    // version >= 1.11.0). Reporting 13 here makes
                    // Java think we're an ancient (0.0.13) archive
                    // and replication breaks downstream.
                    crate::version::PROTOCOL_SEMANTIC_VERSION,
                )?;
            }
            AuthResult::Challenge { .. } => {
                // Per Java semantics, only one challenge round; reject second.
                self.state = ControlSessionState::Rejected;
                self.proxy.send_error(
                    self.control_session_id,
                    self.correlation_id,
                    crate::error::ErrorCode::AuthenticationRejected as i64,
                    "challenge already issued",
                )?;
            }
            AuthResult::Rejected { reason } => {
                self.state = ControlSessionState::Rejected;
                self.proxy.send_error(
                    self.control_session_id,
                    self.correlation_id,
                    crate::error::ErrorCode::AuthenticationRejected as i64,
                    &reason,
                )?;
            }
        }
        Ok(())
    }

    /// Update last-activity timestamp and dispatch a generic request to the
    /// caller. Returns `false` if the session is no longer active.
    pub fn touch(&mut self, now_ms: i64) -> bool {
        self.last_activity_ms = now_ms;
        self.session_liveness_ms = now_ms;
        matches!(self.state, ControlSessionState::Active)
    }

    /// Generic dispatch path: caller passes the decoded request and a
    /// session-id-aware handler that returns the OK-relevant id.
    pub fn dispatch<F: FnOnce(&ControlRequest) -> ArchiveResult<i64>>(
        &mut self,
        req: &ControlRequest,
        handler: F,
    ) -> ArchiveResult<()> {
        if !matches!(self.state, ControlSessionState::Active) {
            return Err(ArchiveError::generic(format!(
                "dispatch called in state {:?}",
                self.state
            )));
        }
        let correlation_id = correlation_id_of(req);
        match handler(req) {
            Ok(relevant_id) => {
                self.proxy
                    .send_ok(self.control_session_id, correlation_id, relevant_id, 0)?;
            }
            Err(ArchiveError::Archive { message, code, .. }) => {
                self.proxy.send_error(
                    self.control_session_id,
                    correlation_id,
                    code as i64,
                    &message,
                )?;
            }
            Err(other) => {
                self.proxy.send_error(
                    self.control_session_id,
                    correlation_id,
                    ControlResponseCode::Error.value() as i64,
                    &other.to_string(),
                )?;
            }
        }
        Ok(())
    }

    pub fn last_activity_ms(&self) -> i64 {
        self.last_activity_ms
    }
}

fn correlation_id_of(req: &ControlRequest) -> i64 {
    use ControlRequest::*;
    match req {
        Connect(r) => r.correlation_id,
        AuthConnect(r) => r.correlation_id,
        CloseSession(_) => 0,
        KeepAlive(r) => r.correlation_id,
        Ping(_) => 0,
        ChallengeResponse(r) => r.correlation_id,
        ArchiveId(r) => r.correlation_id,
        StartRecording(r) => r.correlation_id,
        StartRecording2(r) => r.correlation_id,
        StopRecording(r) => r.correlation_id,
        StopRecordingSubscription(r) => r.correlation_id,
        StopRecordingByIdentity(r) => r.correlation_id,
        ExtendRecording(r) => r.correlation_id,
        ExtendRecording2(r) => r.correlation_id,
        TruncateRecording(r) => r.correlation_id,
        UpdateChannel(r) => r.correlation_id,
        PurgeRecording(r) => r.correlation_id,
        ListRecording(r) => r.correlation_id,
        ListRecordings(r) => r.correlation_id,
        ListRecordingsForUri(r) => r.correlation_id,
        ListRecordingSubscriptions(r) => r.correlation_id,
        FindLastMatchingRecording(r) => r.correlation_id,
        RecordingPosition(r) => r.correlation_id,
        StartPosition(r) => r.correlation_id,
        StopPosition(r) => r.correlation_id,
        MaxRecordedPosition(r) => r.correlation_id,
        Replay(r) => r.correlation_id,
        BoundedReplay(r) => r.correlation_id,
        StopReplay(r) => r.correlation_id,
        StopAllReplays(r) => r.correlation_id,
        ReplayToken(r) => r.correlation_id,
        Replicate2(r) => r.correlation_id,
        StopReplication(r) => r.correlation_id,
        DetachSegments(r) => r.correlation_id,
        DeleteDetachedSegments(r) => r.correlation_id,
        PurgeSegments(r) => r.correlation_id,
        AttachSegments(r) => r.correlation_id,
        MigrateSegments(r) => r.correlation_id,
        Unknown { .. } | OtherSchema { .. } => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::publication::MockPublication;
    use aeron_archive_codecs::buffer::Slice;
    use aeron_archive_codecs::messages::{ControlResponse, ControlResponseCode};
    use std::sync::Arc;

    struct ArcPub(Arc<MockPublication>);
    impl RecordingEventsPublication for ArcPub {
        fn offer(&self, b: &[u8]) -> bool {
            self.0.offer(b)
        }
    }

    struct ChallengeAuth {
        challenged: bool,
        reject_response: bool,
    }
    impl Authenticator for ChallengeAuth {
        fn authenticate(&mut self, _: &[u8]) -> AuthResult {
            self.challenged = true;
            AuthResult::Challenge {
                encoded_challenge: vec![1, 2, 3],
            }
        }
        fn on_challenge_response(&mut self, _: &[u8]) -> AuthResult {
            if self.reject_response {
                AuthResult::Rejected {
                    reason: "bad creds".into(),
                }
            } else {
                AuthResult::Authenticated
            }
        }
    }

    fn fresh_session(
        pub_: Arc<MockPublication>,
        auth: impl Authenticator + 'static,
    ) -> ControlSession<ArcPub, Box<dyn Authenticator>> {
        let proxy = ControlResponseProxy::new(ArcPub(pub_));
        ControlSession::new(
            1,
            10,
            7,
            "aeron:udp".into(),
            proxy,
            Box::new(auth) as Box<dyn Authenticator>,
            0,
        )
    }

    impl Authenticator for Box<dyn Authenticator> {
        fn authenticate(&mut self, c: &[u8]) -> AuthResult {
            (**self).authenticate(c)
        }
        fn on_challenge_response(&mut self, c: &[u8]) -> AuthResult {
            (**self).on_challenge_response(c)
        }
    }

    #[test]
    fn null_auth_goes_straight_to_active() {
        let p = Arc::new(MockPublication::new());
        let mut s = fresh_session(p.clone(), NullAuthenticator);
        s.on_connect(&[]).unwrap();
        assert_eq!(s.state(), ControlSessionState::Active);
        // OK response was sent
        let frames = p.frames();
        assert_eq!(frames.len(), 1);
        let r = ControlResponse::decode(Slice::new(&frames[0])).unwrap();
        assert_eq!(r.code, ControlResponseCode::Ok);
    }

    #[test]
    fn challenge_auth_emits_challenge_then_authenticates() {
        let p = Arc::new(MockPublication::new());
        let mut s = fresh_session(
            p.clone(),
            ChallengeAuth {
                challenged: false,
                reject_response: false,
            },
        );
        s.on_connect(b"first").unwrap();
        assert_eq!(s.state(), ControlSessionState::AuthChallenged);
        s.on_challenge_response(b"second").unwrap();
        assert_eq!(s.state(), ControlSessionState::Active);
        // Two frames: challenge + ok
        assert_eq!(p.frames().len(), 2);
    }

    #[test]
    fn rejected_challenge_response_transitions_to_rejected() {
        let p = Arc::new(MockPublication::new());
        let mut s = fresh_session(
            p.clone(),
            ChallengeAuth {
                challenged: false,
                reject_response: true,
            },
        );
        s.on_connect(b"first").unwrap();
        assert_eq!(s.state(), ControlSessionState::AuthChallenged);
        s.on_challenge_response(b"bad").unwrap();
        assert_eq!(s.state(), ControlSessionState::Rejected);
    }
}
