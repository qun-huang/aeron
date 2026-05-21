//! Replay control messages.

use crate::buffer::{read_var_ascii, write_var_ascii, DecodeResult, MutSlice, Slice};
use crate::header::{MessageHeaderDecoder, MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use crate::{SCHEMA_ID, SCHEMA_VERSION};

/// `ReplayRequest` (template id 6).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplayRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub position: i64,
    pub length: i64,
    pub replay_stream_id: i32,
    /// Since v7.
    pub file_io_max_length: i32,
    /// Since v10.
    pub replay_token: i64,
    pub replay_channel: String,
}

impl ReplayRequest {
    pub const TEMPLATE_ID: u16 = 6;
    /// 8 + 8 + 8 + 8 + 8 + 4 + 4 (file_io_max_length, since v7) + 8 (replay_token, since v10) = 56
    pub const BLOCK_LENGTH: u16 = 56;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.replay_channel.len()
    }

    pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize> {
        MessageHeaderEncoder::wrap(buf, 0).write(
            Self::BLOCK_LENGTH,
            Self::TEMPLATE_ID,
            SCHEMA_ID,
            SCHEMA_VERSION,
        )?;
        let mut s = MutSlice::new(buf);
        let body = MESSAGE_HEADER_LENGTH;
        s.put_i64(body, self.control_session_id)?;
        s.put_i64(body + 8, self.correlation_id)?;
        s.put_i64(body + 16, self.recording_id)?;
        s.put_i64(body + 24, self.position)?;
        s.put_i64(body + 32, self.length)?;
        s.put_i32(body + 40, self.replay_stream_id)?;
        s.put_i32(body + 44, self.file_io_max_length)?;
        s.put_i64(body + 48, self.replay_token)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.replay_channel)?;
        Ok(end)
    }

    pub fn decode(buf: Slice<'_>) -> DecodeResult<Self> {
        let h = MessageHeaderDecoder::wrap(buf, 0);
        Self::decode_body(buf, MESSAGE_HEADER_LENGTH, h.block_length(), h.version())
    }

    pub fn decode_body(
        buf: Slice<'_>,
        offset: usize,
        acting_block_length: u16,
        acting_version: u16,
    ) -> DecodeResult<Self> {
        let control_session_id = buf.get_i64(offset)?;
        let correlation_id = buf.get_i64(offset + 8)?;
        let recording_id = buf.get_i64(offset + 16)?;
        let position = buf.get_i64(offset + 24)?;
        let length = buf.get_i64(offset + 32)?;
        let replay_stream_id = buf.get_i32(offset + 40)?;
        let file_io_max_length = if acting_version >= 7 && acting_block_length >= 48 {
            buf.get_i32(offset + 44)?
        } else {
            0
        };
        let replay_token = if acting_version >= 10 && acting_block_length >= 56 {
            buf.get_i64(offset + 48)?
        } else {
            0
        };
        let limit = offset + acting_block_length as usize;
        let (replay_channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            recording_id,
            position,
            length,
            replay_stream_id,
            file_io_max_length,
            replay_token,
            replay_channel: replay_channel.to_string(),
        })
    }
}

/// `BoundedReplayRequest` (template id 18).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BoundedReplayRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub position: i64,
    pub length: i64,
    pub limit_counter_id: i32,
    pub replay_stream_id: i32,
    /// Since v7.
    pub file_io_max_length: i32,
    /// Since v10.
    pub replay_token: i64,
    pub replay_channel: String,
}

impl BoundedReplayRequest {
    pub const TEMPLATE_ID: u16 = 18;
    /// 8 + 8 + 8 + 8 + 8 + 4 + 4 + 4 (file_io_max_length v7) + 8 (replay_token v10) = 60.
    pub const BLOCK_LENGTH: u16 = 60;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.replay_channel.len()
    }

    pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize> {
        MessageHeaderEncoder::wrap(buf, 0).write(
            Self::BLOCK_LENGTH,
            Self::TEMPLATE_ID,
            SCHEMA_ID,
            SCHEMA_VERSION,
        )?;
        let mut s = MutSlice::new(buf);
        let body = MESSAGE_HEADER_LENGTH;
        s.put_i64(body, self.control_session_id)?;
        s.put_i64(body + 8, self.correlation_id)?;
        s.put_i64(body + 16, self.recording_id)?;
        s.put_i64(body + 24, self.position)?;
        s.put_i64(body + 32, self.length)?;
        s.put_i32(body + 40, self.limit_counter_id)?;
        s.put_i32(body + 44, self.replay_stream_id)?;
        s.put_i32(body + 48, self.file_io_max_length)?;
        s.put_i64(body + 52, self.replay_token)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.replay_channel)?;
        Ok(end)
    }

    pub fn decode(buf: Slice<'_>) -> DecodeResult<Self> {
        let h = MessageHeaderDecoder::wrap(buf, 0);
        Self::decode_body(buf, MESSAGE_HEADER_LENGTH, h.block_length(), h.version())
    }

    pub fn decode_body(
        buf: Slice<'_>,
        offset: usize,
        acting_block_length: u16,
        acting_version: u16,
    ) -> DecodeResult<Self> {
        let control_session_id = buf.get_i64(offset)?;
        let correlation_id = buf.get_i64(offset + 8)?;
        let recording_id = buf.get_i64(offset + 16)?;
        let position = buf.get_i64(offset + 24)?;
        let length = buf.get_i64(offset + 32)?;
        let limit_counter_id = buf.get_i32(offset + 40)?;
        let replay_stream_id = buf.get_i32(offset + 44)?;
        let file_io_max_length = if acting_version >= 7 && acting_block_length >= 52 {
            buf.get_i32(offset + 48)?
        } else {
            0
        };
        let replay_token = if acting_version >= 10 && acting_block_length >= 60 {
            buf.get_i64(offset + 52)?
        } else {
            0
        };
        let limit = offset + acting_block_length as usize;
        let (replay_channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            recording_id,
            position,
            length,
            limit_counter_id,
            replay_stream_id,
            file_io_max_length,
            replay_token,
            replay_channel: replay_channel.to_string(),
        })
    }
}

/// `StopReplayRequest` (template id 7).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StopReplayRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub replay_session_id: i64,
}

impl StopReplayRequest {
    pub const TEMPLATE_ID: u16 = 7;
    pub const BLOCK_LENGTH: u16 = 24;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize
    }

    pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize> {
        MessageHeaderEncoder::wrap(buf, 0).write(
            Self::BLOCK_LENGTH,
            Self::TEMPLATE_ID,
            SCHEMA_ID,
            SCHEMA_VERSION,
        )?;
        let mut s = MutSlice::new(buf);
        let body = MESSAGE_HEADER_LENGTH;
        s.put_i64(body, self.control_session_id)?;
        s.put_i64(body + 8, self.correlation_id)?;
        s.put_i64(body + 16, self.replay_session_id)?;
        Ok(body + Self::BLOCK_LENGTH as usize)
    }

    pub fn decode(buf: Slice<'_>) -> DecodeResult<Self> {
        Self::decode_body(
            buf,
            MESSAGE_HEADER_LENGTH,
            Self::BLOCK_LENGTH,
            SCHEMA_VERSION,
        )
    }

    pub fn decode_body(
        buf: Slice<'_>,
        offset: usize,
        _acting_block_length: u16,
        _acting_version: u16,
    ) -> DecodeResult<Self> {
        Ok(Self {
            control_session_id: buf.get_i64(offset)?,
            correlation_id: buf.get_i64(offset + 8)?,
            replay_session_id: buf.get_i64(offset + 16)?,
        })
    }
}

/// `StopAllReplaysRequest` (template id 19).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StopAllReplaysRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
}

impl StopAllReplaysRequest {
    pub const TEMPLATE_ID: u16 = 19;
    pub const BLOCK_LENGTH: u16 = 24;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize
    }

    pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize> {
        MessageHeaderEncoder::wrap(buf, 0).write(
            Self::BLOCK_LENGTH,
            Self::TEMPLATE_ID,
            SCHEMA_ID,
            SCHEMA_VERSION,
        )?;
        let mut s = MutSlice::new(buf);
        let body = MESSAGE_HEADER_LENGTH;
        s.put_i64(body, self.control_session_id)?;
        s.put_i64(body + 8, self.correlation_id)?;
        s.put_i64(body + 16, self.recording_id)?;
        Ok(body + Self::BLOCK_LENGTH as usize)
    }

    pub fn decode(buf: Slice<'_>) -> DecodeResult<Self> {
        Self::decode_body(
            buf,
            MESSAGE_HEADER_LENGTH,
            Self::BLOCK_LENGTH,
            SCHEMA_VERSION,
        )
    }

    pub fn decode_body(
        buf: Slice<'_>,
        offset: usize,
        _acting_block_length: u16,
        _acting_version: u16,
    ) -> DecodeResult<Self> {
        Ok(Self {
            control_session_id: buf.get_i64(offset)?,
            correlation_id: buf.get_i64(offset + 8)?,
            recording_id: buf.get_i64(offset + 16)?,
        })
    }
}

/// `ReplayTokenRequest` (template id 105, since v10) — defined alongside the
/// recording id-only requests in `recording.rs`. Re-exported here for
/// discoverability.
pub use super::recording::ReplayTokenRequest;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replay_request_roundtrip() {
        let m = ReplayRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            position: 4096,
            length: i64::MAX,
            replay_stream_id: 7,
            file_io_max_length: 65536,
            replay_token: 0xDEAD_BEEF,
            replay_channel: "aeron:udp?endpoint=h:9999".to_string(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(ReplayRequest::decode(Slice::new(&buf)).unwrap(), m);
    }

    #[test]
    fn replay_request_decodes_v6_blocklength() {
        // Simulate a v6 sender (block_length 40, no fileIoMaxLength, no replayToken).
        // Encode our v13 message but tell decoder to treat it as v6.
        let m = ReplayRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            position: 100,
            length: 200,
            replay_stream_id: 7,
            file_io_max_length: 0,
            replay_token: 0,
            replay_channel: "ch".to_string(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        // Re-decode with acting_block_length = 44 (v6) and version = 6 — the
        // file_io_max_length / replay_token must come back as 0.
        let decoded =
            ReplayRequest::decode_body(Slice::new(&buf), MESSAGE_HEADER_LENGTH, 44, 6).unwrap();
        assert_eq!(decoded.file_io_max_length, 0);
        assert_eq!(decoded.replay_token, 0);
        assert_eq!(decoded.recording_id, 3);
    }

    #[test]
    fn bounded_replay_roundtrip() {
        let m = BoundedReplayRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            position: 0,
            length: 1024,
            limit_counter_id: 5,
            replay_stream_id: 7,
            file_io_max_length: 4096,
            replay_token: 12345,
            replay_channel: "aeron:ipc".to_string(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(BoundedReplayRequest::decode(Slice::new(&buf)).unwrap(), m);
    }

    #[test]
    fn stop_replay_and_stop_all_replays() {
        let s = StopReplayRequest {
            control_session_id: 1,
            correlation_id: 2,
            replay_session_id: 99,
        };
        let mut buf = vec![0u8; s.encoded_length()];
        s.encode(&mut buf).unwrap();
        assert_eq!(StopReplayRequest::decode(Slice::new(&buf)).unwrap(), s);

        let a = StopAllReplaysRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
        };
        let mut buf = vec![0u8; a.encoded_length()];
        a.encode(&mut buf).unwrap();
        assert_eq!(StopAllReplaysRequest::decode(Slice::new(&buf)).unwrap(), a);
    }
}
