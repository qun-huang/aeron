//! `RecordingPos` — per-recording position counter helpers, matching
//! `io.aeron.archive.status.RecordingPos`.
//!
//! The Aeron CnC counter buffer stores each recording's progress under a
//! counter typed `RECORDING_POSITION_TYPE_ID` (100). The label encoding
//! matches Java exactly:
//!
//! ```text
//!   "rec-pos: <recordingId> <sessionId> <streamId> <strippedChannel>"
//! ```
//!
//! Plus a 16-byte key containing recording id, session id, source identity
//! length, and source identity bytes.

/// Counter type id matching `AeronCounters.ARCHIVE_RECORDING_POSITION_TYPE_ID`.
pub const RECORDING_POSITION_TYPE_ID: i32 = 100;

/// Maximum length of the source-identity bytes embedded in the counter key.
pub const MAX_SOURCE_IDENTITY_LENGTH: usize = 240;

/// Build the human-readable label for a recording position counter.
pub fn counter_label(
    recording_id: i64,
    session_id: i32,
    stream_id: i32,
    stripped_channel: &str,
) -> String {
    // Java prefix is "rec-pos: ".
    format!(
        "rec-pos: {} {} {} {}",
        recording_id, session_id, stream_id, stripped_channel
    )
}

/// Decode a Rust-formatted counter label back into its components. Useful
/// for tests and tools that scan the counters file.
pub fn decode_counter_label(label: &str) -> Option<(i64, i32, i32, &str)> {
    let label = label.strip_prefix("rec-pos: ")?;
    let mut iter = label.splitn(4, ' ');
    let recording_id: i64 = iter.next()?.parse().ok()?;
    let session_id: i32 = iter.next()?.parse().ok()?;
    let stream_id: i32 = iter.next()?.parse().ok()?;
    let channel = iter.next()?;
    Some((recording_id, session_id, stream_id, channel))
}

/// Layout of the `keyBuffer` for `RecordingPos` counters. Mirrors the Java
/// constants in `RecordingPos`.
pub mod key {
    pub const RECORDING_ID_OFFSET: usize = 0;
    pub const SESSION_ID_OFFSET: usize = 8;
    pub const SOURCE_IDENTITY_LENGTH_OFFSET: usize = 12;
    pub const SOURCE_IDENTITY_OFFSET: usize = 16;
}

/// Build the key buffer payload for a `RecordingPos` counter.
pub fn encode_key(recording_id: i64, session_id: i32, source_identity: &str) -> Vec<u8> {
    let identity = source_identity
        .as_bytes()
        .get(..MAX_SOURCE_IDENTITY_LENGTH.min(source_identity.len()))
        .unwrap_or(source_identity.as_bytes());
    let mut buf = vec![0u8; key::SOURCE_IDENTITY_OFFSET + identity.len()];
    buf[key::RECORDING_ID_OFFSET..][..8].copy_from_slice(&recording_id.to_le_bytes());
    buf[key::SESSION_ID_OFFSET..][..4].copy_from_slice(&session_id.to_le_bytes());
    buf[key::SOURCE_IDENTITY_LENGTH_OFFSET..][..4]
        .copy_from_slice(&(identity.len() as i32).to_le_bytes());
    buf[key::SOURCE_IDENTITY_OFFSET..].copy_from_slice(identity);
    buf
}

/// Decode the key buffer of a `RecordingPos` counter.
pub fn decode_key(buf: &[u8]) -> Option<(i64, i32, String)> {
    if buf.len() < key::SOURCE_IDENTITY_OFFSET {
        return None;
    }
    let recording_id = i64::from_le_bytes(buf[..8].try_into().ok()?);
    let session_id = i32::from_le_bytes(buf[8..12].try_into().ok()?);
    let len = i32::from_le_bytes(buf[12..16].try_into().ok()?) as usize;
    if 16 + len > buf.len() {
        return None;
    }
    let identity = std::str::from_utf8(&buf[16..16 + len]).ok()?.to_string();
    Some((recording_id, session_id, identity))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn label_roundtrip() {
        let l = counter_label(7, 0xCAFE, 99, "aeron:udp?endpoint=h:8010");
        assert_eq!(l, "rec-pos: 7 51966 99 aeron:udp?endpoint=h:8010");
        let (r, s, st, ch) = decode_counter_label(&l).unwrap();
        assert_eq!(r, 7);
        assert_eq!(s, 0xCAFE);
        assert_eq!(st, 99);
        assert_eq!(ch, "aeron:udp?endpoint=h:8010");
    }

    #[test]
    fn key_buffer_roundtrip() {
        let key = encode_key(42, 0xDEAD, "127.0.0.1:5555");
        let (r, s, ident) = decode_key(&key).unwrap();
        assert_eq!(r, 42);
        assert_eq!(s, 0xDEAD);
        assert_eq!(ident, "127.0.0.1:5555");
    }

    #[test]
    fn type_id_matches_java() {
        assert_eq!(RECORDING_POSITION_TYPE_ID, 100);
    }
}
