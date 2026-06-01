//! Aeron channel URI parser — `[aeron-spy:]aeron:<media>[?key=value|...]`.
//!
//! Java's `io.aeron.ChannelUri` handles a small canonical grammar.
//! Several call sites in the archive server used to hand-parse with
//! `find('?')` + `split('|')`, which works for the typical case but:
//!
//!   * silently mishandled `aeron-spy:` prefix
//!   * had no way to query a param without scanning the param string
//!     manually each time
//!   * had no consistent way to remove a param while preserving
//!     param order (necessary when building MDS subscription URIs)
//!
//! This module provides a small `ChannelUri` type that mirrors the
//! subset of Java's API we actually need (parse / get / put / remove
//! / contains / to_string) plus exhaustive unit tests.
//!
//! Reference: `io.aeron.ChannelUri` in the aeron-client Java module.

use std::fmt;

/// `aeron:` prefix on every parsed URI.
pub const AERON_PREFIX: &str = "aeron:";
/// Optional `aeron-spy:` prefix on UDP channels — declares the
/// subscription as a "spy" on the publication's egress.
pub const SPY_PREFIX: &str = "aeron-spy:";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParseError {
    Empty,
    MissingAeronPrefix,
    MissingMedia,
    UnexpectedParam(String),
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ParseError::Empty => f.write_str("empty channel URI"),
            ParseError::MissingAeronPrefix => f.write_str("missing `aeron:` prefix"),
            ParseError::MissingMedia => f.write_str("missing media (udp / ipc)"),
            ParseError::UnexpectedParam(s) => write!(f, "malformed param {:?}", s),
        }
    }
}

impl std::error::Error for ParseError {}

/// Parsed Aeron channel URI. Param order is preserved across
/// `put` / `remove` / `to_string` so Aeron's URI-equivalence-by-text
/// checks (used internally by IPC log-buffer keying) remain stable.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelUri {
    /// `true` when the URI is prefixed `aeron-spy:`.
    spy: bool,
    /// `udp` or `ipc`.
    media: String,
    /// Insertion-ordered `(key, value)` pairs.
    params: Vec<(String, String)>,
}

impl ChannelUri {
    pub fn parse(s: &str) -> Result<Self, ParseError> {
        if s.is_empty() {
            return Err(ParseError::Empty);
        }
        let (rest, spy) = if let Some(suffix) = s.strip_prefix(SPY_PREFIX) {
            (suffix, true)
        } else {
            (s, false)
        };
        let rest = rest
            .strip_prefix(AERON_PREFIX)
            .ok_or(ParseError::MissingAeronPrefix)?;
        let (media, param_str) = match rest.find('?') {
            Some(i) => (&rest[..i], &rest[i + 1..]),
            None => (rest, ""),
        };
        if media.is_empty() {
            return Err(ParseError::MissingMedia);
        }
        let mut params = Vec::new();
        if !param_str.is_empty() {
            for kv in param_str.split('|') {
                if kv.is_empty() {
                    continue;
                }
                match kv.split_once('=') {
                    Some((k, v)) if !k.is_empty() => {
                        params.push((k.to_string(), v.to_string()));
                    }
                    _ => return Err(ParseError::UnexpectedParam(kv.to_string())),
                }
            }
        }
        Ok(Self {
            spy,
            media: media.to_string(),
            params,
        })
    }

    pub fn is_spy(&self) -> bool {
        self.spy
    }

    pub fn media(&self) -> &str {
        &self.media
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.params
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub fn contains(&self, key: &str) -> bool {
        self.params.iter().any(|(k, _)| k == key)
    }

    /// Java `ChannelUri.get(key, defaultValue)` — value for `key`, or
    /// `default` when absent.
    pub fn get_or<'a>(&'a self, key: &str, default: &'a str) -> &'a str {
        self.get(key).unwrap_or(default)
    }

    /// Iterate the param keys in insertion order.
    pub fn keys(&self) -> impl Iterator<Item = &str> {
        self.params.iter().map(|(k, _)| k.as_str())
    }

    /// Number of params on this URI.
    pub fn param_count(&self) -> usize {
        self.params.len()
    }

    /// True when the URI carries no params (`aeron:udp` / `aeron:ipc`).
    pub fn is_empty(&self) -> bool {
        self.params.is_empty()
    }

    /// Insert or overwrite a param, preserving insertion order for
    /// existing keys (new keys append at the end).
    pub fn put<V: Into<String>>(&mut self, key: &str, value: V) {
        let v = value.into();
        if let Some(slot) = self.params.iter_mut().find(|(k, _)| k == key) {
            slot.1 = v;
        } else {
            self.params.push((key.to_string(), v));
        }
    }

    pub fn remove(&mut self, key: &str) -> bool {
        let len_before = self.params.len();
        self.params.retain(|(k, _)| k != key);
        self.params.len() != len_before
    }

    /// Java `ChannelUri.isUdp()`.
    pub fn is_udp(&self) -> bool {
        self.media == "udp"
    }

    /// Java `ChannelUri.isProcessLocal()`. IPC channels carry no
    /// network traffic so they short-circuit a number of paths.
    pub fn is_ipc(&self) -> bool {
        self.media == "ipc"
    }

    /// Java `ChannelUri.prefix()` returns `"aeron-spy"` for spy URIs
    /// and `null` otherwise.
    pub fn prefix(&self) -> Option<&str> {
        if self.spy {
            Some("aeron-spy")
        } else {
            None
        }
    }

    /// Java `ChannelUri.channelTag()`. The `tags=<chan>,<entity>` param
    /// uses comma as the separator; this returns `<chan>` if present.
    pub fn channel_tag(&self) -> Option<&str> {
        let tags = self.get("tags")?;
        match tags.split_once(',') {
            Some((c, _)) if !c.is_empty() => Some(c),
            None if !tags.is_empty() => Some(tags),
            _ => None,
        }
    }

    /// Java `ChannelUri.entityTag()`. Second half of `tags=X,Y`.
    pub fn entity_tag(&self) -> Option<&str> {
        let tags = self.get("tags")?;
        match tags.split_once(',') {
            Some((_, e)) if !e.is_empty() => Some(e),
            _ => None,
        }
    }

    /// Java `ChannelUri.hasControlModeResponse()`.
    pub fn has_control_mode_response(&self) -> bool {
        self.get("control-mode") == Some("response")
    }

    /// Java `ChannelUri.isControlMode(mode)`.
    pub fn is_control_mode(&self, mode: &str) -> bool {
        self.get("control-mode") == Some(mode)
    }

    /// Java `ChannelUri.forEachParameter(BiConsumer)`. Iterate in
    /// insertion order; each closure invocation gets `(key, value)`.
    pub fn for_each<F: FnMut(&str, &str)>(&self, mut f: F) {
        for (k, v) in &self.params {
            f(k, v);
        }
    }

    /// Java `ChannelUri.channelTagWithEntityTag()` — returns the
    /// `tags=` param verbatim if present (Java concatenates channel +
    /// `,` + entity tag back into a single string, which is the same
    /// thing our parser sees on input).
    pub fn channel_tag_with_entity_tag(&self) -> Option<String> {
        self.get("tags").map(|s| s.to_string())
    }

    /// Java `ChannelUri.prefix(String)`. Setting `Some("aeron-spy")`
    /// turns this into a spy URI; setting `None` removes the prefix.
    /// Other values are an error (mirrors Java's defensive check).
    pub fn set_prefix(&mut self, prefix: Option<&str>) -> Result<(), ParseError> {
        match prefix {
            None => {
                self.spy = false;
                Ok(())
            }
            Some("aeron-spy") => {
                self.spy = true;
                Ok(())
            }
            Some(other) => Err(ParseError::UnexpectedParam(format!(
                "invalid prefix: {:?}",
                other
            ))),
        }
    }

    /// Java `ChannelUri.media(String)`. Both `udp` and `ipc` are
    /// accepted; other values mirror Java's IllegalArgumentException.
    pub fn set_media(&mut self, media: &str) -> Result<(), ParseError> {
        match media {
            "udp" | "ipc" => {
                self.media = media.to_string();
                Ok(())
            }
            other => Err(ParseError::UnexpectedParam(format!(
                "invalid media: {:?}",
                other
            ))),
        }
    }

    /// Java `ChannelUri.replaceEndpointWildcardPort`. Takes a fully
    /// resolved `host:port` endpoint and rewrites this URI's endpoint
    /// port iff the existing endpoint ends in `:0` (or there is no
    /// existing endpoint at all). Errors mirror Java's
    /// `IllegalArgumentException`: the resolved endpoint must contain a
    /// `:` and must NOT itself end in `:0`.
    pub fn replace_endpoint_wildcard_port(&mut self, resolved_endpoint: &str) -> Result<(), ParseError> {
        let port_sep = resolved_endpoint
            .rfind(':')
            .ok_or_else(|| ParseError::UnexpectedParam(format!(
                "no port on resolved endpoint {:?}",
                resolved_endpoint
            )))?;
        if resolved_endpoint.ends_with(":0") {
            return Err(ParseError::UnexpectedParam(format!(
                "wildcard port on resolved endpoint {:?}",
                resolved_endpoint
            )));
        }

        match self.get("endpoint").map(|s| s.to_string()) {
            None => {
                self.put("endpoint", resolved_endpoint);
            }
            Some(existing) if existing.ends_with(":0") => {
                let base = &existing[..existing.len() - 2];
                let port_part = &resolved_endpoint[port_sep..];
                let new_ep = format!("{}{}", base, port_part);
                self.put("endpoint", new_ep);
            }
            _ => { /* concrete port — leave alone */ }
        }
        Ok(())
    }
}

/// Java `ChannelUri.replacePortWithWildcard(String endpoint)` (static).
/// Rewrites the trailing `:<port>` of `endpoint` with `:0` (the
/// wildcard port). Returns `None` if the input has no port separator.
pub fn replace_port_with_wildcard(endpoint: &str) -> Option<String> {
    let i = endpoint.rfind(':')?;
    Some(format!("{}:0", &endpoint[..i]))
}

impl fmt::Display for ChannelUri {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.spy {
            f.write_str(SPY_PREFIX)?;
        }
        f.write_str(AERON_PREFIX)?;
        f.write_str(&self.media)?;
        for (i, (k, v)) in self.params.iter().enumerate() {
            f.write_str(if i == 0 { "?" } else { "|" })?;
            f.write_str(k)?;
            f.write_str("=")?;
            f.write_str(v)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ipc_no_params() {
        let u = ChannelUri::parse("aeron:ipc").unwrap();
        assert_eq!(u.media(), "ipc");
        assert!(!u.is_spy());
        assert!(u.params.is_empty());
        assert_eq!(u.to_string(), "aeron:ipc");
    }

    #[test]
    fn parse_udp_with_params_preserves_order() {
        let u = ChannelUri::parse(
            "aeron:udp?endpoint=localhost:12345|term-length=1m|alias=foo",
        )
        .unwrap();
        assert_eq!(u.media(), "udp");
        assert_eq!(u.get("endpoint"), Some("localhost:12345"));
        assert_eq!(u.get("term-length"), Some("1m"));
        assert_eq!(u.get("alias"), Some("foo"));
        assert_eq!(
            u.to_string(),
            "aeron:udp?endpoint=localhost:12345|term-length=1m|alias=foo"
        );
    }

    #[test]
    fn parse_spy_prefix() {
        let u = ChannelUri::parse("aeron-spy:aeron:udp?endpoint=h:1").unwrap();
        assert!(u.is_spy());
        assert_eq!(u.media(), "udp");
        assert_eq!(u.get("endpoint"), Some("h:1"));
        assert_eq!(u.to_string(), "aeron-spy:aeron:udp?endpoint=h:1");
    }

    #[test]
    fn parse_empty_param_segments_are_skipped() {
        // Aeron tolerates `aeron:udp?` (trailing `?`) and `||` (double
        // separators) — these should not produce empty params.
        let u = ChannelUri::parse("aeron:udp?endpoint=h:1||alias=x").unwrap();
        assert_eq!(u.params.len(), 2);
        assert_eq!(u.get("alias"), Some("x"));
    }

    #[test]
    fn parse_trailing_question_mark() {
        let u = ChannelUri::parse("aeron:udp?").unwrap();
        assert!(u.params.is_empty());
        assert_eq!(u.to_string(), "aeron:udp");
    }

    #[test]
    fn parse_rejects_empty_string() {
        assert!(matches!(ChannelUri::parse(""), Err(ParseError::Empty)));
    }

    #[test]
    fn parse_rejects_missing_aeron_prefix() {
        assert!(matches!(
            ChannelUri::parse("udp?endpoint=h:1"),
            Err(ParseError::MissingAeronPrefix)
        ));
    }

    #[test]
    fn parse_rejects_missing_media() {
        assert!(matches!(
            ChannelUri::parse("aeron:"),
            Err(ParseError::MissingMedia)
        ));
        assert!(matches!(
            ChannelUri::parse("aeron:?endpoint=h:1"),
            Err(ParseError::MissingMedia)
        ));
    }

    #[test]
    fn parse_rejects_malformed_param() {
        let err = ChannelUri::parse("aeron:udp?nokey").unwrap_err();
        assert!(matches!(err, ParseError::UnexpectedParam(_)));
        let err = ChannelUri::parse("aeron:udp?=novalue").unwrap_err();
        assert!(matches!(err, ParseError::UnexpectedParam(_)));
    }

    #[test]
    fn put_overwrites_existing() {
        let mut u = ChannelUri::parse("aeron:udp?endpoint=h:1|alias=a").unwrap();
        u.put("alias", "b");
        assert_eq!(u.get("alias"), Some("b"));
        assert_eq!(u.to_string(), "aeron:udp?endpoint=h:1|alias=b");
    }

    #[test]
    fn put_appends_new_at_end() {
        let mut u = ChannelUri::parse("aeron:udp?endpoint=h:1").unwrap();
        u.put("alias", "a");
        u.put("term-length", "1m");
        assert_eq!(
            u.to_string(),
            "aeron:udp?endpoint=h:1|alias=a|term-length=1m"
        );
    }

    #[test]
    fn remove_existing_returns_true() {
        let mut u = ChannelUri::parse("aeron:udp?endpoint=h:1|alias=a").unwrap();
        assert!(u.remove("alias"));
        assert!(!u.contains("alias"));
        assert_eq!(u.to_string(), "aeron:udp?endpoint=h:1");
    }

    #[test]
    fn remove_missing_returns_false() {
        let mut u = ChannelUri::parse("aeron:udp?endpoint=h:1").unwrap();
        assert!(!u.remove("alias"));
    }

    #[test]
    fn mds_subscription_round_trip() {
        // The MDS-build pattern used by the replication FSM: parse a
        // base channel with endpoint, strip the endpoint, add tags +
        // control-mode=manual, serialise.
        let mut u = ChannelUri::parse(
            "aeron:udp?endpoint=localhost:9100|term-length=1m|alias=replication-1",
        )
        .unwrap();
        u.remove("endpoint");
        u.put("control-mode", "manual");
        u.put("tags", "1,1");
        assert_eq!(
            u.to_string(),
            "aeron:udp?term-length=1m|alias=replication-1|control-mode=manual|tags=1,1"
        );
    }

    #[test]
    fn append_session_id_to_existing_param_set() {
        // Used by the bounded-replication path: append session-id
        // without disturbing the rest of the URI.
        let mut u = ChannelUri::parse(
            "aeron:ipc?term-length=64k|alias=archive-replay",
        )
        .unwrap();
        u.put("session-id", "12345");
        assert_eq!(u.get("session-id"), Some("12345"));
        assert!(u.to_string().ends_with("|session-id=12345"));
    }

    #[test]
    fn round_trip_keeps_no_param_uri_clean() {
        // Critical: `aeron:ipc` round-trips without a trailing `?`.
        let u = ChannelUri::parse("aeron:ipc").unwrap();
        assert_eq!(u.to_string(), "aeron:ipc");
        let u = ChannelUri::parse("aeron-spy:aeron:udp").unwrap();
        assert_eq!(u.to_string(), "aeron-spy:aeron:udp");
    }

    #[test]
    fn is_ipc_and_is_udp_classify_media() {
        let ipc = ChannelUri::parse("aeron:ipc?term-length=64k").unwrap();
        assert!(ipc.is_ipc());
        assert!(!ipc.is_udp());
        let udp = ChannelUri::parse("aeron:udp?endpoint=h:1").unwrap();
        assert!(udp.is_udp());
        assert!(!udp.is_ipc());
        let spy = ChannelUri::parse("aeron-spy:aeron:udp?endpoint=h:1").unwrap();
        assert!(spy.is_udp(), "spy is UDP-only");
        assert!(!spy.is_ipc());
    }

    #[test]
    fn prefix_matches_java_semantics() {
        let plain = ChannelUri::parse("aeron:udp?endpoint=h:1").unwrap();
        assert_eq!(plain.prefix(), None);
        let spy = ChannelUri::parse("aeron-spy:aeron:udp?endpoint=h:1").unwrap();
        assert_eq!(spy.prefix(), Some("aeron-spy"));
    }

    #[test]
    fn tags_split_into_channel_and_entity() {
        let u = ChannelUri::parse("aeron:udp?endpoint=h:1|tags=10,99").unwrap();
        assert_eq!(u.channel_tag(), Some("10"));
        assert_eq!(u.entity_tag(), Some("99"));
        // Single-value tags (no comma) → channel tag only.
        let u = ChannelUri::parse("aeron:udp?endpoint=h:1|tags=10").unwrap();
        assert_eq!(u.channel_tag(), Some("10"));
        assert_eq!(u.entity_tag(), None);
        // No tags param at all.
        let u = ChannelUri::parse("aeron:udp?endpoint=h:1").unwrap();
        assert_eq!(u.channel_tag(), None);
        assert_eq!(u.entity_tag(), None);
    }

    #[test]
    fn control_mode_detection() {
        let resp =
            ChannelUri::parse("aeron:udp?endpoint=h:1|control-mode=response").unwrap();
        assert!(resp.has_control_mode_response());
        assert!(resp.is_control_mode("response"));
        assert!(!resp.is_control_mode("manual"));

        let mdc = ChannelUri::parse("aeron:udp?control-mode=manual|tags=1,1").unwrap();
        assert!(!mdc.has_control_mode_response());
        assert!(mdc.is_control_mode("manual"));

        let none = ChannelUri::parse("aeron:udp?endpoint=h:1").unwrap();
        assert!(!none.has_control_mode_response());
        assert!(!none.is_control_mode("response"));
    }

    #[test]
    fn replace_wildcard_port_rewrites_zero_port() {
        let mut u =
            ChannelUri::parse("aeron:udp?endpoint=localhost:0|alias=x").unwrap();
        u.replace_endpoint_wildcard_port("127.0.0.1:9876").unwrap();
        assert_eq!(u.get("endpoint"), Some("localhost:9876"));
        // Alias still in place, in its original slot.
        assert_eq!(u.get("alias"), Some("x"));
    }

    #[test]
    fn replace_wildcard_port_inserts_when_endpoint_missing() {
        // Java behaviour: no endpoint at all → whole resolved endpoint
        // is dropped in.
        let mut u = ChannelUri::parse("aeron:udp?alias=x").unwrap();
        u.replace_endpoint_wildcard_port("10.0.0.1:9876").unwrap();
        assert_eq!(u.get("endpoint"), Some("10.0.0.1:9876"));
    }

    #[test]
    fn replace_wildcard_port_keeps_concrete_port() {
        let mut u =
            ChannelUri::parse("aeron:udp?endpoint=localhost:1234").unwrap();
        u.replace_endpoint_wildcard_port("127.0.0.1:9876").unwrap();
        assert_eq!(
            u.get("endpoint"),
            Some("localhost:1234"),
            "concrete port must not be overwritten"
        );
    }

    #[test]
    fn replace_wildcard_port_rejects_bad_resolved_endpoint() {
        let mut u = ChannelUri::parse("aeron:udp?endpoint=h:0").unwrap();
        assert!(u.replace_endpoint_wildcard_port("no-port-here").is_err());
        assert!(u.replace_endpoint_wildcard_port("h:0").is_err());
    }

    #[test]
    fn get_or_keys_count_empty() {
        let u = ChannelUri::parse("aeron:udp?endpoint=h:1|alias=a").unwrap();
        assert_eq!(u.get_or("endpoint", "x"), "h:1");
        assert_eq!(u.get_or("missing", "fallback"), "fallback");
        assert_eq!(u.keys().collect::<Vec<_>>(), vec!["endpoint", "alias"]);
        assert_eq!(u.param_count(), 2);
        assert!(!u.is_empty());

        let bare = ChannelUri::parse("aeron:ipc").unwrap();
        assert_eq!(bare.param_count(), 0);
        assert!(bare.is_empty());
        assert_eq!(bare.get_or("anything", "d"), "d");
    }

    #[test]
    fn for_each_visits_params_in_insertion_order() {
        let u = ChannelUri::parse("aeron:udp?endpoint=h:1|alias=a|term-length=1m").unwrap();
        let mut got = Vec::new();
        u.for_each(|k, v| got.push((k.to_string(), v.to_string())));
        assert_eq!(
            got,
            vec![
                ("endpoint".to_string(), "h:1".to_string()),
                ("alias".to_string(), "a".to_string()),
                ("term-length".to_string(), "1m".to_string()),
            ]
        );
    }

    #[test]
    fn channel_tag_with_entity_tag_returns_concat() {
        let u = ChannelUri::parse("aeron:udp?tags=10,99|alias=x").unwrap();
        assert_eq!(u.channel_tag_with_entity_tag(), Some("10,99".to_string()));
        let none = ChannelUri::parse("aeron:udp?alias=x").unwrap();
        assert_eq!(none.channel_tag_with_entity_tag(), None);
    }

    #[test]
    fn set_prefix_toggles_spy() {
        let mut u = ChannelUri::parse("aeron:udp?endpoint=h:1").unwrap();
        u.set_prefix(Some("aeron-spy")).unwrap();
        assert_eq!(u.to_string(), "aeron-spy:aeron:udp?endpoint=h:1");
        u.set_prefix(None).unwrap();
        assert_eq!(u.to_string(), "aeron:udp?endpoint=h:1");
        assert!(u.set_prefix(Some("bogus")).is_err());
    }

    #[test]
    fn set_media_validates_value() {
        let mut u = ChannelUri::parse("aeron:udp?endpoint=h:1").unwrap();
        u.set_media("ipc").unwrap();
        assert!(u.is_ipc());
        u.set_media("udp").unwrap();
        assert!(u.is_udp());
        assert!(u.set_media("garbage").is_err());
    }

    #[test]
    fn replace_port_with_wildcard_rewrites_port() {
        assert_eq!(
            replace_port_with_wildcard("host:1234"),
            Some("host:0".to_string())
        );
        assert_eq!(
            replace_port_with_wildcard("192.168.1.10:80"),
            Some("192.168.1.10:0".to_string())
        );
        // No port → None.
        assert_eq!(replace_port_with_wildcard("no-port"), None);
    }

    #[test]
    fn value_may_contain_equals_sign() {
        // SBE-style parameters occasionally embed `=` in values. Java
        // parses by splitting on the FIRST `=` only. We mirror that
        // (`split_once`).
        let u = ChannelUri::parse("aeron:udp?endpoint=h:1|sbe=a=b=c").unwrap();
        assert_eq!(u.get("sbe"), Some("a=b=c"));
    }
}
