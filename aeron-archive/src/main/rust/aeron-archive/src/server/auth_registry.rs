//! Name-keyed `ServerAuthenticator` factory registry.
//!
//! Rust can't load Java classes by reflection, so we can't honour
//! arbitrary `aeron.archive.authenticator.supplier=<FQCN>` strings the
//! way Java does. The equivalent pattern is a registry of builder
//! functions: crates that embed `aeron-archive` (or the stock
//! `archive-server` binary, extended) call [`register_authenticator`]
//! once at startup with the FQCN they want to recognise. The
//! archive-server binary then looks up the configured supplier name
//! and installs the matching authenticator.
//!
//! Built-in registrations (no caller setup needed):
//!
//!   * `io.aeron.security.DefaultAuthenticatorSupplier`
//!     → `NullAuthenticator` (Java's no-auth default).
//!   * `io.aeron.samples.archive.SampleAuthenticatorSupplier`
//!     → `SampleAuthenticator` (the canonical test fixture).
//!
//! Operators running the stock binary against an unregistered FQCN
//! still get a clear log message instead of silent fallback.

use crate::server::authentication::{
    Authenticator as ServerAuthenticator, NullAuthenticator, SampleAuthenticator,
};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::OnceLock;

type Builder = Box<dyn Fn() -> Box<dyn ServerAuthenticator> + Send + Sync>;

static REGISTRY: OnceLock<Mutex<HashMap<String, Builder>>> = OnceLock::new();

fn registry() -> &'static Mutex<HashMap<String, Builder>> {
    REGISTRY.get_or_init(|| {
        let mut m: HashMap<String, Builder> = HashMap::new();
        m.insert(
            "io.aeron.security.DefaultAuthenticatorSupplier".to_string(),
            Box::new(|| Box::new(NullAuthenticator)),
        );
        m.insert(
            "io.aeron.samples.archive.SampleAuthenticatorSupplier".to_string(),
            Box::new(|| Box::new(SampleAuthenticator::new())),
        );
        Mutex::new(m)
    })
}

/// Register a builder for the given supplier name. Replaces any
/// existing registration for the same name.
pub fn register_authenticator<S, B>(name: S, builder: B)
where
    S: Into<String>,
    B: Fn() -> Box<dyn ServerAuthenticator> + Send + Sync + 'static,
{
    registry().lock().insert(name.into(), Box::new(builder));
}

/// Look up the supplier `name`. If a builder exists, invoke it and
/// return the resulting authenticator. Returns `None` for unknown
/// names — callers decide whether to fall back to a default or
/// abort.
pub fn instantiate_authenticator(name: &str) -> Option<Box<dyn ServerAuthenticator>> {
    let g = registry().lock();
    g.get(name).map(|b| b())
}

/// True if `name` is recognised (either a built-in or registered).
pub fn has_authenticator(name: &str) -> bool {
    registry().lock().contains_key(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::authentication::AuthDecision;

    #[test]
    fn default_supplier_resolves_to_null_authenticator() {
        let auth = instantiate_authenticator("io.aeron.security.DefaultAuthenticatorSupplier")
            .expect("default registered");
        // NullAuthenticator always Authenticates.
        let decision = auth.on_connected_session(1, 0);
        assert!(matches!(decision, AuthDecision::Authenticate { .. }));
    }

    #[test]
    fn sample_supplier_resolves_to_sample_authenticator() {
        let auth =
            instantiate_authenticator("io.aeron.samples.archive.SampleAuthenticatorSupplier")
                .expect("sample registered");
        // SampleAuthenticator rejects empty creds.
        auth.on_connect_request(2, b"", 0);
        let decision = auth.on_connected_session(2, 0);
        assert!(matches!(decision, AuthDecision::Reject { .. }));
    }

    #[test]
    fn unknown_name_returns_none() {
        assert!(instantiate_authenticator("com.acme.NoSuchSupplier").is_none());
    }

    #[test]
    fn user_can_register_custom_authenticator() {
        struct AlwaysAccept;
        impl ServerAuthenticator for AlwaysAccept {
            fn on_connect_request(&self, _: i64, _: &[u8], _: i64) {}
            fn on_challenge_response(&self, _: i64, _: &[u8], _: i64) {}
            fn on_connected_session(&self, _: i64, _: i64) -> AuthDecision {
                AuthDecision::Authenticate {
                    principal: b"custom".to_vec(),
                }
            }
            fn on_challenged_session(&self, _: i64, _: i64) -> AuthDecision {
                AuthDecision::Authenticate {
                    principal: b"custom".to_vec(),
                }
            }
        }
        register_authenticator("com.example.AlwaysAcceptSupplier", || {
            Box::new(AlwaysAccept)
        });
        let auth =
            instantiate_authenticator("com.example.AlwaysAcceptSupplier").expect("registered");
        let decision = auth.on_connected_session(7, 0);
        match decision {
            AuthDecision::Authenticate { principal } => assert_eq!(principal, b"custom"),
            other => panic!("expected Authenticate, got {:?}", other),
        }
    }
}
