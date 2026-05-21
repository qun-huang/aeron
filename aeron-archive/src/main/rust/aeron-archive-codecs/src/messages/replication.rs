//! Replication control messages.

use crate::buffer::{
    read_var_ascii, read_var_data, write_var_ascii, write_var_data, DecodeResult, MutSlice, Slice,
};
use crate::header::{MessageHeaderDecoder, MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use crate::{SCHEMA_ID, SCHEMA_VERSION};

/// `ReplicateRequest` (template id 50).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplicateRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub src_recording_id: i64,
    pub dst_recording_id: i64,
    pub src_control_stream_id: i32,
    pub src_control_channel: String,
    pub live_destination: String,
}

impl ReplicateRequest {
    pub const TEMPLATE_ID: u16 = 50;
    pub const BLOCK_LENGTH: u16 = 36;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH
            + Self::BLOCK_LENGTH as usize
            + 4
            + self.src_control_channel.len()
            + 4
            + self.live_destination.len()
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
        s.put_i64(body + 16, self.src_recording_id)?;
        s.put_i64(body + 24, self.dst_recording_id)?;
        s.put_i32(body + 32, self.src_control_stream_id)?;
        let mut limit = body + Self::BLOCK_LENGTH as usize;
        limit = write_var_ascii(&mut s, limit, &self.src_control_channel)?;
        limit = write_var_ascii(&mut s, limit, &self.live_destination)?;
        Ok(limit)
    }

    pub fn decode(buf: Slice<'_>) -> DecodeResult<Self> {
        let h = MessageHeaderDecoder::wrap(buf, 0);
        Self::decode_body(buf, MESSAGE_HEADER_LENGTH, h.block_length(), h.version())
    }

    pub fn decode_body(
        buf: Slice<'_>,
        offset: usize,
        acting_block_length: u16,
        _acting_version: u16,
    ) -> DecodeResult<Self> {
        let control_session_id = buf.get_i64(offset)?;
        let correlation_id = buf.get_i64(offset + 8)?;
        let src_recording_id = buf.get_i64(offset + 16)?;
        let dst_recording_id = buf.get_i64(offset + 24)?;
        let src_control_stream_id = buf.get_i32(offset + 32)?;
        let mut limit = offset + acting_block_length as usize;
        let (src_control_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (live_destination, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            src_recording_id,
            dst_recording_id,
            src_control_stream_id,
            src_control_channel: src_control_channel.to_string(),
            live_destination: live_destination.to_string(),
        })
    }
}

/// `StopReplicationRequest` (template id 51).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StopReplicationRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub replication_id: i64,
}

impl StopReplicationRequest {
    pub const TEMPLATE_ID: u16 = 51;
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
        s.put_i64(body + 16, self.replication_id)?;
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
            replication_id: buf.get_i64(offset + 16)?,
        })
    }
}

/// `TaggedReplicateRequest` (template id 62).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TaggedReplicateRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub src_recording_id: i64,
    pub dst_recording_id: i64,
    pub channel_tag_id: i64,
    pub subscription_tag_id: i64,
    pub src_control_stream_id: i32,
    pub src_control_channel: String,
    pub live_destination: String,
}

impl TaggedReplicateRequest {
    pub const TEMPLATE_ID: u16 = 62;
    pub const BLOCK_LENGTH: u16 = 52;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH
            + Self::BLOCK_LENGTH as usize
            + 4
            + self.src_control_channel.len()
            + 4
            + self.live_destination.len()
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
        s.put_i64(body + 16, self.src_recording_id)?;
        s.put_i64(body + 24, self.dst_recording_id)?;
        s.put_i64(body + 32, self.channel_tag_id)?;
        s.put_i64(body + 40, self.subscription_tag_id)?;
        s.put_i32(body + 48, self.src_control_stream_id)?;
        let mut limit = body + Self::BLOCK_LENGTH as usize;
        limit = write_var_ascii(&mut s, limit, &self.src_control_channel)?;
        limit = write_var_ascii(&mut s, limit, &self.live_destination)?;
        Ok(limit)
    }

    pub fn decode(buf: Slice<'_>) -> DecodeResult<Self> {
        let h = MessageHeaderDecoder::wrap(buf, 0);
        Self::decode_body(buf, MESSAGE_HEADER_LENGTH, h.block_length(), h.version())
    }

    pub fn decode_body(
        buf: Slice<'_>,
        offset: usize,
        acting_block_length: u16,
        _acting_version: u16,
    ) -> DecodeResult<Self> {
        let control_session_id = buf.get_i64(offset)?;
        let correlation_id = buf.get_i64(offset + 8)?;
        let src_recording_id = buf.get_i64(offset + 16)?;
        let dst_recording_id = buf.get_i64(offset + 24)?;
        let channel_tag_id = buf.get_i64(offset + 32)?;
        let subscription_tag_id = buf.get_i64(offset + 40)?;
        let src_control_stream_id = buf.get_i32(offset + 48)?;
        let mut limit = offset + acting_block_length as usize;
        let (src_control_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (live_destination, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            src_recording_id,
            dst_recording_id,
            channel_tag_id,
            subscription_tag_id,
            src_control_stream_id,
            src_control_channel: src_control_channel.to_string(),
            live_destination: live_destination.to_string(),
        })
    }
}

/// `ReplicateRequest2` (template id 66, since v6).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReplicateRequest2 {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub src_recording_id: i64,
    pub dst_recording_id: i64,
    pub stop_position: i64,
    pub channel_tag_id: i64,
    pub subscription_tag_id: i64,
    pub src_control_stream_id: i32,
    /// Since v7.
    pub file_io_max_length: i32,
    /// Since v8.
    pub replication_session_id: i32,
    pub src_control_channel: String,
    pub live_destination: String,
    pub replication_channel: String,
    /// Since v8.
    pub encoded_credentials: Vec<u8>,
    /// Since v10.
    pub src_response_channel: String,
}

impl ReplicateRequest2 {
    pub const TEMPLATE_ID: u16 = 66;
    /// 8*7 + 4 + 4 (file_io_max_length, v7) + 4 (replication_session_id, v8) = 68.
    pub const BLOCK_LENGTH: u16 = 68;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH
            + Self::BLOCK_LENGTH as usize
            + 4
            + self.src_control_channel.len()
            + 4
            + self.live_destination.len()
            + 4
            + self.replication_channel.len()
            + 4
            + self.encoded_credentials.len()
            + 4
            + self.src_response_channel.len()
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
        s.put_i64(body + 16, self.src_recording_id)?;
        s.put_i64(body + 24, self.dst_recording_id)?;
        s.put_i64(body + 32, self.stop_position)?;
        s.put_i64(body + 40, self.channel_tag_id)?;
        s.put_i64(body + 48, self.subscription_tag_id)?;
        s.put_i32(body + 56, self.src_control_stream_id)?;
        s.put_i32(body + 60, self.file_io_max_length)?;
        s.put_i32(body + 64, self.replication_session_id)?;
        let mut limit = body + Self::BLOCK_LENGTH as usize;
        limit = write_var_ascii(&mut s, limit, &self.src_control_channel)?;
        limit = write_var_ascii(&mut s, limit, &self.live_destination)?;
        limit = write_var_ascii(&mut s, limit, &self.replication_channel)?;
        limit = write_var_data(&mut s, limit, &self.encoded_credentials)?;
        limit = write_var_ascii(&mut s, limit, &self.src_response_channel)?;
        Ok(limit)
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
        let src_recording_id = buf.get_i64(offset + 16)?;
        let dst_recording_id = buf.get_i64(offset + 24)?;
        let stop_position = buf.get_i64(offset + 32)?;
        let channel_tag_id = buf.get_i64(offset + 40)?;
        let subscription_tag_id = buf.get_i64(offset + 48)?;
        let src_control_stream_id = buf.get_i32(offset + 56)?;
        let file_io_max_length = if acting_version >= 7 && acting_block_length >= 64 {
            buf.get_i32(offset + 60)?
        } else {
            0
        };
        let replication_session_id = if acting_version >= 8 && acting_block_length >= 68 {
            buf.get_i32(offset + 64)?
        } else {
            0
        };
        let mut limit = offset + acting_block_length as usize;
        let (src_control_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (live_destination, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (replication_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let encoded_credentials = if acting_version >= 8 {
            let (v, next) = read_var_data(buf, limit)?;
            limit = next;
            v.to_vec()
        } else {
            Vec::new()
        };
        let src_response_channel = if acting_version >= 10 {
            let (v, _) = read_var_ascii(buf, limit)?;
            v.to_string()
        } else {
            String::new()
        };
        Ok(Self {
            control_session_id,
            correlation_id,
            src_recording_id,
            dst_recording_id,
            stop_position,
            channel_tag_id,
            subscription_tag_id,
            src_control_stream_id,
            file_io_max_length,
            replication_session_id,
            src_control_channel: src_control_channel.to_string(),
            live_destination: live_destination.to_string(),
            replication_channel: replication_channel.to_string(),
            encoded_credentials,
            src_response_channel,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replicate_roundtrip() {
        let m = ReplicateRequest {
            control_session_id: 1,
            correlation_id: 2,
            src_recording_id: 3,
            dst_recording_id: 4,
            src_control_stream_id: 7,
            src_control_channel: "aeron:udp?endpoint=src:8010".into(),
            live_destination: "aeron:udp?endpoint=live:8020".into(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(ReplicateRequest::decode(Slice::new(&buf)).unwrap(), m);
    }

    #[test]
    fn tagged_replicate_roundtrip() {
        let m = TaggedReplicateRequest {
            control_session_id: 1,
            correlation_id: 2,
            src_recording_id: 3,
            dst_recording_id: 4,
            channel_tag_id: 100,
            subscription_tag_id: 200,
            src_control_stream_id: 7,
            src_control_channel: "src".into(),
            live_destination: "live".into(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(TaggedReplicateRequest::decode(Slice::new(&buf)).unwrap(), m);
    }

    #[test]
    fn replicate2_with_v10_fields_roundtrip() {
        let m = ReplicateRequest2 {
            control_session_id: 1,
            correlation_id: 2,
            src_recording_id: 3,
            dst_recording_id: 4,
            stop_position: 100,
            channel_tag_id: 5,
            subscription_tag_id: 6,
            src_control_stream_id: 7,
            file_io_max_length: 4096,
            replication_session_id: 99,
            src_control_channel: "src".into(),
            live_destination: "live".into(),
            replication_channel: "rep".into(),
            encoded_credentials: vec![1, 2, 3],
            src_response_channel: "src-resp".into(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(ReplicateRequest2::decode(Slice::new(&buf)).unwrap(), m);
    }

    #[test]
    fn stop_replication_roundtrip() {
        let m = StopReplicationRequest {
            control_session_id: 1,
            correlation_id: 2,
            replication_id: 99,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(StopReplicationRequest::decode(Slice::new(&buf)).unwrap(), m);
    }
}
