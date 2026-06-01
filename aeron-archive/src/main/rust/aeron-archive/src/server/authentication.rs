//! `Authenticator` trait + reference implementations matching
//! `io.aeron.security.Authenticator` and
//! `io.aeron.samples.archive.SampleAuthenticator`.
//!
//! The archive uses an `Authenticator` to gate `Connect` / `AuthConnect`
//! requests. Each per-client connect goes through:
//!
//!   1. `on_connect_request(session_id, credentials, now_ms)` — record the
//!      decision (Authenticated / Challenge / Reject)
//!   2. `on_connected_session(proxy, now_ms)` — invoked on the next duty
//!      cycle so the authenticator can call back into the archive (via
//!      `SessionProxy`) to send a challenge / authenticate / reject.
//!   3. If a challenge was issued: `on_challenge_response(...)` then
//!      `on_challenged_session(...)` repeats the proxy callback shape.
//!
//! In practice the archive shortcuts the two-step pattern when using
//! `NullAuthenticator` (always authenticates immediately).

use parking_lot::Mutex;
use std::collections::HashMap;

/// Outcome of a single authenticator step. See module docs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthDecision {
    /// Issue a challenge with the given encoded challenge bytes.
    Challenge { encoded_challenge: Vec<u8> },
    /// Accept the connect with `principal` (UTF-8) attached to the session.
    Authenticate { principal: Vec<u8> },
    /// Reject the connect with the given reason.
    Reject { reason: String },
    /// Defer — re-call on a later duty cycle (rarely used).
    Pending,
}

/// `Authenticator` — port of `io.aeron.security.Authenticator`.
pub trait Authenticator: Send + Sync {
    fn on_connect_request(&self, session_id: i64, encoded_credentials: &[u8], now_ms: i64);
    fn on_challenge_response(&self, session_id: i64, encoded_credentials: &[u8], now_ms: i64);

    /// Called every duty cycle while the session is in the
    /// "connected, awaiting auth decision" state. Returns the next
    /// authenticator action.
    fn on_connected_session(&self, session_id: i64, now_ms: i64) -> AuthDecision;

    /// Called every duty cycle while the session is in the "challenged,
    /// awaiting response" state.
    fn on_challenged_session(&self, session_id: i64, now_ms: i64) -> AuthDecision;

    /// Called when a control session is torn down (closed by the client,
    /// evicted by the liveness sweep, or abandoned after a connect
    /// timeout). Lets stateful authenticators release any per-session
    /// bookkeeping so it can't leak for sessions that were challenged
    /// but never reached a terminal decision. Default: no-op (stateless
    /// authenticators like `NullAuthenticator` need nothing).
    fn on_session_closed(&self, _session_id: i64) {}
}

/// `NullAuthenticator` — accepts every connect.
pub struct NullAuthenticator;
impl Authenticator for NullAuthenticator {
    fn on_connect_request(&self, _: i64, _: &[u8], _: i64) {}
    fn on_challenge_response(&self, _: i64, _: &[u8], _: i64) {}
    fn on_connected_session(&self, _: i64, _: i64) -> AuthDecision {
        AuthDecision::Authenticate {
            principal: Vec::new(),
        }
    }
    fn on_challenged_session(&self, _: i64, _: i64) -> AuthDecision {
        AuthDecision::Authenticate {
            principal: Vec::new(),
        }
    }
}

/// `SampleAuthenticator` — port of `io.aeron.samples.archive.SampleAuthenticator`.
///
/// Hardcoded credentials matching the Java sample, used by the existing
/// test rig (`aeron.archive.authenticator.supplier=io.aeron.samples.archive.SampleAuthenticatorSupplier`).
pub struct SampleAuthenticator {
    state: Mutex<HashMap<i64, SessionState>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SessionState {
    Challenge,
    Authenticated,
    Reject,
}

const CREDS_NO_CHALLENGE: &str = "admin:admin";
const CREDS_WITH_CHALLENGE: &str = "admin:adminC";
const CHALLENGE_RESPONSE_CREDS: &str = "admin:CSadmin";
const CHALLENGE_PAYLOAD: &[u8] = b"challenge!";
const PRINCIPAL: &str = "admin";

impl SampleAuthenticator {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(HashMap::new()),
        }
    }

    fn principal_bytes() -> Vec<u8> {
        PRINCIPAL.as_bytes().to_vec()
    }

    /// Number of sessions currently tracked. Test-only — used to prove
    /// the on_session_closed GC actually releases entries.
    #[cfg(test)]
    pub fn tracked_session_count(&self) -> usize {
        self.state.lock().len()
    }
}

impl Default for SampleAuthenticator {
    fn default() -> Self {
        Self::new()
    }
}

impl Authenticator for SampleAuthenticator {
    fn on_connect_request(&self, session_id: i64, encoded_credentials: &[u8], _now_ms: i64) {
        let creds = std::str::from_utf8(encoded_credentials).unwrap_or("");
        let new_state = if creds == CREDS_NO_CHALLENGE {
            SessionState::Authenticated
        } else if creds == CREDS_WITH_CHALLENGE {
            SessionState::Challenge
        } else {
            SessionState::Reject
        };
        self.state.lock().insert(session_id, new_state);
    }

    fn on_challenge_response(&self, session_id: i64, encoded_credentials: &[u8], _now_ms: i64) {
        let creds = std::str::from_utf8(encoded_credentials).unwrap_or("");
        let mut state = self.state.lock();
        let entry = state.entry(session_id).or_insert(SessionState::Reject);
        if *entry == SessionState::Challenge && creds == CHALLENGE_RESPONSE_CREDS {
            *entry = SessionState::Authenticated;
        } else if creds != CHALLENGE_RESPONSE_CREDS {
            *entry = SessionState::Reject;
        }
    }

    fn on_connected_session(&self, session_id: i64, _now_ms: i64) -> AuthDecision {
        let state = self.state.lock().get(&session_id).copied();
        match state {
            Some(SessionState::Challenge) => AuthDecision::Challenge {
                encoded_challenge: CHALLENGE_PAYLOAD.to_vec(),
            },
            Some(SessionState::Authenticated) => {
                self.state.lock().remove(&session_id);
                AuthDecision::Authenticate {
                    principal: Self::principal_bytes(),
                }
            }
            Some(SessionState::Reject) => {
                self.state.lock().remove(&session_id);
                AuthDecision::Reject {
                    reason: "authentication rejected".into(),
                }
            }
            None => AuthDecision::Pending,
        }
    }

    fn on_challenged_session(&self, session_id: i64, _now_ms: i64) -> AuthDecision {
        let state = self.state.lock().get(&session_id).copied();
        match state {
            Some(SessionState::Challenge) => AuthDecision::Pending,
            Some(SessionState::Authenticated) => {
                self.state.lock().remove(&session_id);
                AuthDecision::Authenticate {
                    principal: Self::principal_bytes(),
                }
            }
            Some(SessionState::Reject) => {
                self.state.lock().remove(&session_id);
                AuthDecision::Reject {
                    reason: "authentication rejected".into(),
                }
            }
            None => AuthDecision::Pending,
        }
    }

    fn on_session_closed(&self, session_id: i64) {
        // Drop any lingering per-session state. Without this, a session
        // that was challenged but never sent a ChallengeResponse (so it
        // never hit the Authenticated/Reject branches that remove the
        // entry) would leak its HashMap slot forever.
        self.state.lock().remove(&session_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn null_auth_accepts_anything() {
        let a = NullAuthenticator;
        a.on_connect_request(1, b"anything", 0);
        match a.on_connected_session(1, 0) {
            AuthDecision::Authenticate { .. } => {}
            other => panic!("expected Authenticate, got {:?}", other),
        }
    }

    #[test]
    fn sample_no_challenge() {
        let a = SampleAuthenticator::new();
        a.on_connect_request(7, b"admin:admin", 0);
        match a.on_connected_session(7, 0) {
            AuthDecision::Authenticate { principal } => assert_eq!(principal, b"admin"),
            other => panic!("expected Authenticate, got {:?}", other),
        }
    }

    #[test]
    fn sample_challenge_flow() {
        let a = SampleAuthenticator::new();
        a.on_connect_request(7, b"admin:adminC", 0);
        match a.on_connected_session(7, 0) {
            AuthDecision::Challenge { encoded_challenge } => {
                assert_eq!(encoded_challenge, b"challenge!".to_vec());
            }
            other => panic!("expected Challenge, got {:?}", other),
        }
        // Wrong response → reject
        a.on_challenge_response(7, b"wrong", 0);
        assert!(matches!(
            a.on_challenged_session(7, 0),
            AuthDecision::Reject { .. }
        ));
        // Right response → authenticate
        let a = SampleAuthenticator::new();
        a.on_connect_request(7, b"admin:adminC", 0);
        let _ = a.on_connected_session(7, 0);
        a.on_challenge_response(7, b"admin:CSadmin", 0);
        assert!(matches!(
            a.on_challenged_session(7, 0),
            AuthDecision::Authenticate { .. }
        ));
    }

    #[test]
    fn sample_rejects_unknown() {
        let a = SampleAuthenticator::new();
        a.on_connect_request(7, b"hacker:1234", 0);
        match a.on_connected_session(7, 0) {
            AuthDecision::Reject { .. } => {}
            other => panic!("expected Reject, got {:?}", other),
        }
    }

    #[test]
    fn challenged_then_closed_session_is_gced() {
        let a = SampleAuthenticator::new();
        // Session is challenged but never answers — leaves a tracked
        // entry stuck in the Challenge state.
        a.on_connect_request(7, b"admin:adminC", 0);
        let _ = a.on_connected_session(7, 0); // issues Challenge, keeps entry
        assert_eq!(a.tracked_session_count(), 1);
        // Session torn down → entry must be released.
        a.on_session_closed(7);
        assert_eq!(a.tracked_session_count(), 0);
    }

    #[test]
    fn on_session_closed_is_idempotent_and_safe_for_unknown() {
        let a = SampleAuthenticator::new();
        // Closing an unknown session is a harmless no-op.
        a.on_session_closed(999);
        assert_eq!(a.tracked_session_count(), 0);
        // NullAuthenticator's default hook is also a harmless no-op.
        let n = NullAuthenticator;
        n.on_session_closed(1);
    }
}
