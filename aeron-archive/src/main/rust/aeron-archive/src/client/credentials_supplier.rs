//! Port of Java's `CredentialsSupplier`.
//!
//! Plugin point that lets a client customise the auth handshake:
//!
//!   * `encoded_credentials()` is called once before sending
//!     `AuthConnectRequest`. The returned bytes are the
//!     `encodedCredentials` payload.
//!   * `on_challenge()` is called if the server replies with a
//!     `Challenge` instead of `OK`; the returned bytes are sent in
//!     `ChallengeResponse`.
//!
//! Java's `NullCredentialsSupplier` returns empty byte slices for
//! both calls; we mirror that with `NullCredentialsSupplier`.

/// Customises how an `AeronArchive` client populates the auth
/// handshake fields.
pub trait CredentialsSupplier: Send {
    /// Credentials sent with the initial `AuthConnectRequest`. May be
    /// empty (which is what `NullCredentialsSupplier` does).
    fn encoded_credentials(&mut self) -> Vec<u8>;

    /// Called when the server replies with a `Challenge`. The
    /// supplier should produce a `ChallengeResponse` payload — for
    /// example, a server-issued nonce signed with the client's key.
    fn on_challenge(&mut self, encoded_challenge: &[u8]) -> Vec<u8>;
}

/// No-auth default that always sends empty payloads — matches Java's
/// `NullCredentialsSupplier`.
#[derive(Default, Debug, Clone, Copy)]
pub struct NullCredentialsSupplier;

impl CredentialsSupplier for NullCredentialsSupplier {
    fn encoded_credentials(&mut self) -> Vec<u8> {
        Vec::new()
    }
    fn on_challenge(&mut self, _: &[u8]) -> Vec<u8> {
        Vec::new()
    }
}

/// Convenience supplier that sends a fixed `encoded_credentials`
/// payload and, if challenged, a fixed challenge response. Maps to
/// the common test/sample case where both blobs are known up-front.
#[derive(Debug, Clone)]
pub struct StaticCredentialsSupplier {
    pub initial: Vec<u8>,
    pub challenge_response: Vec<u8>,
}

impl StaticCredentialsSupplier {
    pub fn new(initial: impl Into<Vec<u8>>, challenge_response: impl Into<Vec<u8>>) -> Self {
        Self {
            initial: initial.into(),
            challenge_response: challenge_response.into(),
        }
    }
}

impl CredentialsSupplier for StaticCredentialsSupplier {
    fn encoded_credentials(&mut self) -> Vec<u8> {
        self.initial.clone()
    }
    fn on_challenge(&mut self, _: &[u8]) -> Vec<u8> {
        self.challenge_response.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn null_is_empty() {
        let mut n = NullCredentialsSupplier;
        assert!(n.encoded_credentials().is_empty());
        assert!(n.on_challenge(b"x").is_empty());
    }

    #[test]
    fn static_returns_configured_payloads() {
        let mut s =
            StaticCredentialsSupplier::new(b"admin:adminC".to_vec(), b"admin:CSadmin".to_vec());
        assert_eq!(s.encoded_credentials(), b"admin:adminC");
        assert_eq!(s.on_challenge(b"challenge!"), b"admin:CSadmin");
    }
}
