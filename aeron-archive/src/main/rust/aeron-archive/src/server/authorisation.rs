//! `AuthorisationService` — port of `io.aeron.security.AuthorisationService`.
//!
//! Per-action gate that runs after authentication. The default
//! implementation allows everything (matches Java's
//! `AllowAllAuthorisationService`).

/// Action codes mirroring SBE template ids — passing the template id is
/// sufficient for the use cases in `aeron-archive` (authorise per
/// request type).
pub use aeron_archive_codecs::messages as actions;

/// `AuthorisationService` trait.
pub trait AuthorisationService: Send + Sync {
    /// Decide whether `principal` may invoke the action identified by the
    /// SBE `template_id`. Return `true` to allow.
    fn is_authorised(&self, protocol_id: u16, action_id: u16, type_: i64, principal: &[u8])
        -> bool;
}

/// Allows every action — matches Java's `AllowAllAuthorisationService`.
pub struct AllowAll;

impl AuthorisationService for AllowAll {
    fn is_authorised(
        &self,
        _protocol_id: u16,
        _action_id: u16,
        _type_: i64,
        _principal: &[u8],
    ) -> bool {
        true
    }
}

/// Denies every action — matches Java's `DenyAllAuthorisationService`.
pub struct DenyAll;

impl AuthorisationService for DenyAll {
    fn is_authorised(
        &self,
        _protocol_id: u16,
        _action_id: u16,
        _type_: i64,
        _principal: &[u8],
    ) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allow_all_returns_true() {
        let a = AllowAll;
        assert!(a.is_authorised(101, 4, 0, b"admin"));
    }

    #[test]
    fn deny_all_returns_false() {
        let d = DenyAll;
        assert!(!d.is_authorised(101, 4, 0, b"admin"));
    }
}
