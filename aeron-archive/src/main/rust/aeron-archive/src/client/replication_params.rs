//! `ReplicationParams` — options for `AeronArchive::replicate`.
//! Port of `io.aeron.archive.client.ReplicationParams`.

use crate::client::constants::NULL_POSITION;
use crate::error::NULL_VALUE;

/// Default null credentials matching Java's
/// `NullCredentialsSupplier.NULL_CREDENTIAL` (an empty byte array).
pub const NULL_CREDENTIALS: &[u8] = &[];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationParams {
    pub stop_position: i64,
    pub dst_recording_id: i64,
    pub live_destination: Option<String>,
    pub replication_channel: Option<String>,
    pub channel_tag_id: i64,
    pub subscription_tag_id: i64,
    pub file_io_max_length: i32,
    pub replication_session_id: i32,
    pub encoded_credentials: Vec<u8>,
    pub src_response_channel: Option<String>,
}

impl Default for ReplicationParams {
    fn default() -> Self {
        Self::new()
    }
}

impl ReplicationParams {
    pub fn new() -> Self {
        Self {
            stop_position: NULL_POSITION,
            dst_recording_id: NULL_VALUE,
            live_destination: None,
            replication_channel: None,
            channel_tag_id: NULL_VALUE,
            subscription_tag_id: NULL_VALUE,
            file_io_max_length: NULL_VALUE as i32,
            replication_session_id: NULL_VALUE as i32,
            encoded_credentials: NULL_CREDENTIALS.to_vec(),
            src_response_channel: None,
        }
    }

    pub fn reset(&mut self) -> &mut Self {
        *self = Self::new();
        self
    }

    pub fn stop_position(&mut self, p: i64) -> &mut Self {
        self.stop_position = p;
        self
    }

    pub fn dst_recording_id(&mut self, id: i64) -> &mut Self {
        self.dst_recording_id = id;
        self
    }

    pub fn live_destination<S: Into<String>>(&mut self, ch: S) -> &mut Self {
        self.live_destination = Some(ch.into());
        self
    }

    pub fn replication_channel<S: Into<String>>(&mut self, ch: S) -> &mut Self {
        self.replication_channel = Some(ch.into());
        self
    }

    pub fn channel_tag_id(&mut self, t: i64) -> &mut Self {
        self.channel_tag_id = t;
        self
    }

    pub fn subscription_tag_id(&mut self, t: i64) -> &mut Self {
        self.subscription_tag_id = t;
        self
    }

    pub fn file_io_max_length(&mut self, l: i32) -> &mut Self {
        self.file_io_max_length = l;
        self
    }

    pub fn replication_session_id(&mut self, id: i32) -> &mut Self {
        self.replication_session_id = id;
        self
    }

    pub fn encoded_credentials(&mut self, creds: Vec<u8>) -> &mut Self {
        self.encoded_credentials = creds;
        self
    }

    pub fn src_response_channel<S: Into<String>>(&mut self, ch: S) -> &mut Self {
        self.src_response_channel = Some(ch.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_java() {
        let p = ReplicationParams::new();
        assert_eq!(p.stop_position, NULL_POSITION);
        assert_eq!(p.dst_recording_id, NULL_VALUE);
        assert!(p.live_destination.is_none());
        assert_eq!(p.encoded_credentials, NULL_CREDENTIALS);
    }

    #[test]
    fn fluent_setters() {
        let mut p = ReplicationParams::new();
        p.stop_position(100)
            .dst_recording_id(7)
            .live_destination("aeron:udp?endpoint=h:9999")
            .channel_tag_id(99);
        assert_eq!(p.stop_position, 100);
        assert_eq!(p.dst_recording_id, 7);
        assert_eq!(p.channel_tag_id, 99);
        assert_eq!(
            p.live_destination.as_deref(),
            Some("aeron:udp?endpoint=h:9999")
        );
    }
}
