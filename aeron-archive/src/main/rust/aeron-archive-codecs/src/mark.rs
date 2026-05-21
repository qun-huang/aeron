//! `MarkFileHeader` (template id 200) — schema 100, version 2.
//!
//! Layout per `aeron-archive-mark-codecs.xml`:
//! ```text
//!   0   version              i32
//!   8   activity_timestamp   i64   (offset 8, explicit)
//!  16   start_timestamp      i64
//!  24   pid                  i64
//!  32   control_stream_id    i32
//!  36   local_control_stream_id i32
//!  40   events_stream_id     i32
//!  44   header_length        i32   (length_t; nullValue = 0)
//!  48   error_buffer_length  i32   (length_t; nullValue = 0)
//!  56   archive_id           i64   (offset 56, since v2; nullValue = -1)
//!  ...
//!  block_length = 128
//!  + var-ascii control_channel
//!  + var-ascii local_control_channel
//!  + var-ascii events_channel
//!  + var-ascii aeron_directory
//! ```

use crate::buffer::{read_var_ascii, write_var_ascii, DecodeResult, MutSlice, Slice};
use crate::header::{MessageHeaderDecoder, MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use crate::{MARK_SCHEMA_ID, MARK_SCHEMA_VERSION};

/// Mark file header.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MarkFileHeader {
    pub version: i32,
    pub activity_timestamp: i64,
    pub start_timestamp: i64,
    pub pid: i64,
    pub control_stream_id: i32,
    pub local_control_stream_id: i32,
    pub events_stream_id: i32,
    /// Since v1; 0 means absent (treat as default in caller).
    pub header_length: i32,
    /// Since v1; 0 means absent.
    pub error_buffer_length: i32,
    /// Since v2; -1 means absent.
    pub archive_id: i64,
    pub control_channel: String,
    pub local_control_channel: String,
    pub events_channel: String,
    pub aeron_directory: String,
}

impl MarkFileHeader {
    pub const TEMPLATE_ID: u16 = 200;
    pub const BLOCK_LENGTH: u16 = 128;

    /// Field offsets within the body (matching the Java SBE-generated
    /// constants). The Java code writes/reads several of these directly via
    /// `UnsafeBuffer` for liveness signaling, so the offsets are part of the
    /// public contract.
    pub const VERSION_OFFSET: usize = 0;
    pub const ACTIVITY_TIMESTAMP_OFFSET: usize = 8;
    pub const START_TIMESTAMP_OFFSET: usize = 16;
    pub const PID_OFFSET: usize = 24;
    pub const CONTROL_STREAM_ID_OFFSET: usize = 32;
    pub const LOCAL_CONTROL_STREAM_ID_OFFSET: usize = 36;
    pub const EVENTS_STREAM_ID_OFFSET: usize = 40;
    pub const HEADER_LENGTH_OFFSET: usize = 44;
    pub const ERROR_BUFFER_LENGTH_OFFSET: usize = 48;
    pub const ARCHIVE_ID_OFFSET: usize = 56;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH
            + Self::BLOCK_LENGTH as usize
            + 4
            + self.control_channel.len()
            + 4
            + self.local_control_channel.len()
            + 4
            + self.events_channel.len()
            + 4
            + self.aeron_directory.len()
    }

    pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize> {
        MessageHeaderEncoder::wrap(buf, 0).write(
            Self::BLOCK_LENGTH,
            Self::TEMPLATE_ID,
            MARK_SCHEMA_ID,
            MARK_SCHEMA_VERSION,
        )?;
        let mut s = MutSlice::new(buf);
        let body = MESSAGE_HEADER_LENGTH;
        s.put_i32(body + Self::VERSION_OFFSET, self.version)?;
        s.put_i64(
            body + Self::ACTIVITY_TIMESTAMP_OFFSET,
            self.activity_timestamp,
        )?;
        s.put_i64(body + Self::START_TIMESTAMP_OFFSET, self.start_timestamp)?;
        s.put_i64(body + Self::PID_OFFSET, self.pid)?;
        s.put_i32(
            body + Self::CONTROL_STREAM_ID_OFFSET,
            self.control_stream_id,
        )?;
        s.put_i32(
            body + Self::LOCAL_CONTROL_STREAM_ID_OFFSET,
            self.local_control_stream_id,
        )?;
        s.put_i32(body + Self::EVENTS_STREAM_ID_OFFSET, self.events_stream_id)?;
        s.put_i32(body + Self::HEADER_LENGTH_OFFSET, self.header_length)?;
        s.put_i32(
            body + Self::ERROR_BUFFER_LENGTH_OFFSET,
            self.error_buffer_length,
        )?;
        s.put_i64(body + Self::ARCHIVE_ID_OFFSET, self.archive_id)?;
        let mut limit = body + Self::BLOCK_LENGTH as usize;
        limit = write_var_ascii(&mut s, limit, &self.control_channel)?;
        limit = write_var_ascii(&mut s, limit, &self.local_control_channel)?;
        limit = write_var_ascii(&mut s, limit, &self.events_channel)?;
        limit = write_var_ascii(&mut s, limit, &self.aeron_directory)?;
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
        let version = buf.get_i32(offset + Self::VERSION_OFFSET)?;
        let activity_timestamp = buf.get_i64(offset + Self::ACTIVITY_TIMESTAMP_OFFSET)?;
        let start_timestamp = buf.get_i64(offset + Self::START_TIMESTAMP_OFFSET)?;
        let pid = buf.get_i64(offset + Self::PID_OFFSET)?;
        let control_stream_id = buf.get_i32(offset + Self::CONTROL_STREAM_ID_OFFSET)?;
        let local_control_stream_id = buf.get_i32(offset + Self::LOCAL_CONTROL_STREAM_ID_OFFSET)?;
        let events_stream_id = buf.get_i32(offset + Self::EVENTS_STREAM_ID_OFFSET)?;
        let header_length = if acting_version >= 1 && acting_block_length >= 48 {
            buf.get_i32(offset + Self::HEADER_LENGTH_OFFSET)?
        } else {
            0
        };
        let error_buffer_length = if acting_version >= 1 && acting_block_length >= 52 {
            buf.get_i32(offset + Self::ERROR_BUFFER_LENGTH_OFFSET)?
        } else {
            0
        };
        let archive_id = if acting_version >= 2 && acting_block_length >= 64 {
            buf.get_i64(offset + Self::ARCHIVE_ID_OFFSET)?
        } else {
            -1
        };
        let mut limit = offset + acting_block_length as usize;
        let (control_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (local_control_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (events_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (aeron_directory, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            version,
            activity_timestamp,
            start_timestamp,
            pid,
            control_stream_id,
            local_control_stream_id,
            events_stream_id,
            header_length,
            error_buffer_length,
            archive_id,
            control_channel: control_channel.to_string(),
            local_control_channel: local_control_channel.to_string(),
            events_channel: events_channel.to_string(),
            aeron_directory: aeron_directory.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mark_file_header_roundtrip() {
        let h = MarkFileHeader {
            version: 0x0003_0100,
            activity_timestamp: 1_700_000_000_000,
            start_timestamp: 1_699_999_999_000,
            pid: 0xABCD,
            control_stream_id: 100,
            local_control_stream_id: 101,
            events_stream_id: 102,
            header_length: 8192,
            error_buffer_length: 1_048_576,
            archive_id: 0xFEED_FACE,
            control_channel: "aeron:udp?endpoint=localhost:8010".into(),
            local_control_channel: "aeron:ipc".into(),
            events_channel: "aeron:udp?endpoint=localhost:8030".into(),
            aeron_directory: "/dev/shm/aeron".into(),
        };
        let mut buf = vec![0u8; h.encoded_length()];
        h.encode(&mut buf).unwrap();
        let decoded = MarkFileHeader::decode(Slice::new(&buf)).unwrap();
        assert_eq!(decoded, h);
        // Spot-check explicit-offset fields.
        let body = &buf[MESSAGE_HEADER_LENGTH..];
        assert_eq!(
            i64::from_le_bytes(body[8..16].try_into().unwrap()),
            h.activity_timestamp
        );
        assert_eq!(
            i64::from_le_bytes(body[56..64].try_into().unwrap()),
            h.archive_id
        );
    }

    #[test]
    fn mark_file_header_v1_returns_default_archive_id() {
        let h = MarkFileHeader {
            version: 1,
            activity_timestamp: 0,
            start_timestamp: 0,
            pid: 0,
            control_stream_id: 0,
            local_control_stream_id: 0,
            events_stream_id: 0,
            header_length: 0,
            error_buffer_length: 0,
            archive_id: 0,
            control_channel: "".into(),
            local_control_channel: "".into(),
            events_channel: "".into(),
            aeron_directory: "".into(),
        };
        let mut buf = vec![0u8; h.encoded_length()];
        h.encode(&mut buf).unwrap();
        // Decode as v1 with the smaller v1 block length (56 bytes — pre archive_id).
        let decoded =
            MarkFileHeader::decode_body(Slice::new(&buf), MESSAGE_HEADER_LENGTH, 56, 1).unwrap();
        assert_eq!(decoded.archive_id, -1);
    }
}
