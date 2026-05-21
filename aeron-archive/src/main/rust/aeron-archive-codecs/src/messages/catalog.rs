//! Catalog file format messages.
//!
//! The catalog file lays these out in sequence:
//! ```text
//!   [CatalogHeader]                                — id 20, fixed 32 bytes
//!   [RecordingDescriptorHeader][RecordingDescriptor] — id 21 + id 22
//!   [RecordingDescriptorHeader][RecordingDescriptor]
//!   ...
//! ```
//! `RecordingSubscriptionDescriptor` (id 23) and `RecordingSignalEvent`
//! (id 24) are wire-only messages, not stored on disk; they are included
//! here because they share the catalog template-id range in the SBE schema.

use crate::buffer::{read_var_ascii, write_var_ascii, DecodeResult, MutSlice, Slice};
use crate::header::{MessageHeaderDecoder, MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use crate::messages::types::{RecordingSignal, RecordingState};
use crate::{SCHEMA_ID, SCHEMA_VERSION};

/// `CatalogHeader` (template id 20). Used as the very first record in the
/// catalog file. Block length is fixed at 32 bytes; field 5 (`reserved`,
/// int8) sits at offset 31, leaving offsets 24..31 as padding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CatalogHeader {
    pub version: i32,
    pub length: i32,
    pub next_recording_id: i64,
    pub alignment: i32,
    pub reserved: i8,
}

impl CatalogHeader {
    pub const TEMPLATE_ID: u16 = 20;
    pub const BLOCK_LENGTH: u16 = 32;

    /// Total on-disk size of the catalog header block. **Does NOT
    /// include an SBE message header.** Java's
    /// `CatalogHeaderEncoder.wrap(buffer, 0)` writes the body fields
    /// directly at offset 0 (no `wrapAndApplyHeader`). Earlier
    /// versions of this code wrote an 8-byte SBE message header
    /// before the body, which made Rust-produced catalogs unreadable
    /// by Java and vice versa.
    pub const ENCODED_LENGTH: usize = Self::BLOCK_LENGTH as usize;

    pub fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize> {
        let mut s = MutSlice::new(buf);
        // Body fields start at offset 0 — no SBE message header.
        s.put_i32(0, self.version)?;
        s.put_i32(4, self.length)?;
        s.put_i64(8, self.next_recording_id)?;
        s.put_i32(16, self.alignment)?;
        // 20..31 padding
        s.put_i8(31, self.reserved)?;
        Ok(Self::ENCODED_LENGTH)
    }

    pub fn decode(buf: Slice<'_>) -> DecodeResult<Self> {
        // Java writes the body at offset 0 with no SBE message header.
        Self::decode_body(buf, 0, Self::BLOCK_LENGTH, SCHEMA_VERSION)
    }

    pub fn decode_body(
        buf: Slice<'_>,
        offset: usize,
        _acting_block_length: u16,
        _acting_version: u16,
    ) -> DecodeResult<Self> {
        Ok(Self {
            version: buf.get_i32(offset)?,
            length: buf.get_i32(offset + 4)?,
            next_recording_id: buf.get_i64(offset + 8)?,
            alignment: buf.get_i32(offset + 16)?,
            reserved: buf.get_i8(offset + 31)?,
        })
    }
}

/// `RecordingDescriptorHeader` (template id 21). 32-byte block, written
/// directly before each `RecordingDescriptor` in the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RecordingDescriptorHeader {
    pub length: i32,
    pub state: RecordingState,
    pub checksum: i32,
    pub reserved: i8,
}

impl RecordingDescriptorHeader {
    pub const TEMPLATE_ID: u16 = 21;
    pub const BLOCK_LENGTH: u16 = 32;
    /// On-disk descriptor headers do **not** include the SBE message header —
    /// the block is written raw at the start of every descriptor frame
    /// (matching `Catalog.DESCRIPTOR_HEADER_LENGTH`).
    pub const ENCODED_LENGTH: usize = Self::BLOCK_LENGTH as usize;

    pub const LENGTH_OFFSET: usize = 0;
    pub const STATE_OFFSET: usize = 4;
    pub const CHECKSUM_OFFSET: usize = 8;
    pub const RESERVED_OFFSET: usize = 31;

    pub fn encoded_length(&self) -> usize {
        Self::ENCODED_LENGTH
    }

    /// Encode just the block (no SBE message header) at the buffer start.
    pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize> {
        let mut s = MutSlice::new(buf);
        s.put_i32(Self::LENGTH_OFFSET, self.length)?;
        s.put_i32(Self::STATE_OFFSET, self.state.value())?;
        s.put_i32(Self::CHECKSUM_OFFSET, self.checksum)?;
        // 12..31 padding
        s.put_i8(Self::RESERVED_OFFSET, self.reserved)?;
        Ok(Self::ENCODED_LENGTH)
    }

    pub fn decode(buf: Slice<'_>) -> DecodeResult<Self> {
        Self::decode_body(buf, 0, Self::BLOCK_LENGTH, SCHEMA_VERSION)
    }

    pub fn decode_body(
        buf: Slice<'_>,
        offset: usize,
        _acting_block_length: u16,
        _acting_version: u16,
    ) -> DecodeResult<Self> {
        Ok(Self {
            length: buf.get_i32(offset + Self::LENGTH_OFFSET)?,
            state: RecordingState::from(buf.get_i32(offset + Self::STATE_OFFSET)?),
            checksum: buf.get_i32(offset + Self::CHECKSUM_OFFSET)?,
            reserved: buf.get_i8(offset + Self::RESERVED_OFFSET)?,
        })
    }
}

/// `RecordingDescriptor` (template id 22). The body of a catalog entry, also
/// returned over the wire by `ListRecordings*`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecordingDescriptor {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub start_timestamp: i64,
    pub stop_timestamp: i64,
    pub start_position: i64,
    pub stop_position: i64,
    pub initial_term_id: i32,
    pub segment_file_length: i32,
    pub term_buffer_length: i32,
    pub mtu_length: i32,
    pub session_id: i32,
    pub stream_id: i32,
    pub stripped_channel: String,
    pub original_channel: String,
    pub source_identity: String,
}

impl RecordingDescriptor {
    pub const TEMPLATE_ID: u16 = 22;
    /// 7×i64 + 6×i32 = 56 + 24 = 80.
    pub const BLOCK_LENGTH: u16 = 80;

    /// Field offsets within the SBE block (from start of body, NOT message
    /// start). Made public because `Catalog` needs to read/write fields
    /// in-place on the mmap'd file without re-decoding the whole record.
    pub const CONTROL_SESSION_ID_OFFSET: usize = 0;
    pub const CORRELATION_ID_OFFSET: usize = 8;
    pub const RECORDING_ID_OFFSET: usize = 16;
    pub const START_TIMESTAMP_OFFSET: usize = 24;
    pub const STOP_TIMESTAMP_OFFSET: usize = 32;
    pub const START_POSITION_OFFSET: usize = 40;
    pub const STOP_POSITION_OFFSET: usize = 48;
    pub const INITIAL_TERM_ID_OFFSET: usize = 56;
    pub const SEGMENT_FILE_LENGTH_OFFSET: usize = 60;
    pub const TERM_BUFFER_LENGTH_OFFSET: usize = 64;
    pub const MTU_LENGTH_OFFSET: usize = 68;
    pub const SESSION_ID_OFFSET: usize = 72;
    pub const STREAM_ID_OFFSET: usize = 76;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH
            + Self::BLOCK_LENGTH as usize
            + 4
            + self.stripped_channel.len()
            + 4
            + self.original_channel.len()
            + 4
            + self.source_identity.len()
    }

    /// Encoded length of just the body (no SBE message header), used for
    /// catalog records.
    pub fn body_encoded_length(&self) -> usize {
        Self::BLOCK_LENGTH as usize
            + 4
            + self.stripped_channel.len()
            + 4
            + self.original_channel.len()
            + 4
            + self.source_identity.len()
    }

    pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize> {
        MessageHeaderEncoder::wrap(buf, 0).write(
            Self::BLOCK_LENGTH,
            Self::TEMPLATE_ID,
            SCHEMA_ID,
            SCHEMA_VERSION,
        )?;
        self.encode_body(buf, MESSAGE_HEADER_LENGTH)
            .map(|n| MESSAGE_HEADER_LENGTH + n)
    }

    /// Encode just the body (block + var-data) at `offset`, returning the
    /// number of bytes written.
    pub fn encode_body(&self, buf: &mut [u8], offset: usize) -> DecodeResult<usize> {
        let mut s = MutSlice::new(buf);
        s.put_i64(
            offset + Self::CONTROL_SESSION_ID_OFFSET,
            self.control_session_id,
        )?;
        s.put_i64(offset + Self::CORRELATION_ID_OFFSET, self.correlation_id)?;
        s.put_i64(offset + Self::RECORDING_ID_OFFSET, self.recording_id)?;
        s.put_i64(offset + Self::START_TIMESTAMP_OFFSET, self.start_timestamp)?;
        s.put_i64(offset + Self::STOP_TIMESTAMP_OFFSET, self.stop_timestamp)?;
        s.put_i64(offset + Self::START_POSITION_OFFSET, self.start_position)?;
        s.put_i64(offset + Self::STOP_POSITION_OFFSET, self.stop_position)?;
        s.put_i32(offset + Self::INITIAL_TERM_ID_OFFSET, self.initial_term_id)?;
        s.put_i32(
            offset + Self::SEGMENT_FILE_LENGTH_OFFSET,
            self.segment_file_length,
        )?;
        s.put_i32(
            offset + Self::TERM_BUFFER_LENGTH_OFFSET,
            self.term_buffer_length,
        )?;
        s.put_i32(offset + Self::MTU_LENGTH_OFFSET, self.mtu_length)?;
        s.put_i32(offset + Self::SESSION_ID_OFFSET, self.session_id)?;
        s.put_i32(offset + Self::STREAM_ID_OFFSET, self.stream_id)?;
        let mut limit = offset + Self::BLOCK_LENGTH as usize;
        limit = write_var_ascii(&mut s, limit, &self.stripped_channel)?;
        limit = write_var_ascii(&mut s, limit, &self.original_channel)?;
        limit = write_var_ascii(&mut s, limit, &self.source_identity)?;
        Ok(limit - offset)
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
        let control_session_id = buf.get_i64(offset + Self::CONTROL_SESSION_ID_OFFSET)?;
        let correlation_id = buf.get_i64(offset + Self::CORRELATION_ID_OFFSET)?;
        let recording_id = buf.get_i64(offset + Self::RECORDING_ID_OFFSET)?;
        let start_timestamp = buf.get_i64(offset + Self::START_TIMESTAMP_OFFSET)?;
        let stop_timestamp = buf.get_i64(offset + Self::STOP_TIMESTAMP_OFFSET)?;
        let start_position = buf.get_i64(offset + Self::START_POSITION_OFFSET)?;
        let stop_position = buf.get_i64(offset + Self::STOP_POSITION_OFFSET)?;
        let initial_term_id = buf.get_i32(offset + Self::INITIAL_TERM_ID_OFFSET)?;
        let segment_file_length = buf.get_i32(offset + Self::SEGMENT_FILE_LENGTH_OFFSET)?;
        let term_buffer_length = buf.get_i32(offset + Self::TERM_BUFFER_LENGTH_OFFSET)?;
        let mtu_length = buf.get_i32(offset + Self::MTU_LENGTH_OFFSET)?;
        let session_id = buf.get_i32(offset + Self::SESSION_ID_OFFSET)?;
        let stream_id = buf.get_i32(offset + Self::STREAM_ID_OFFSET)?;
        let mut limit = offset + acting_block_length as usize;
        let (stripped_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (original_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (source_identity, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            recording_id,
            start_timestamp,
            stop_timestamp,
            start_position,
            stop_position,
            initial_term_id,
            segment_file_length,
            term_buffer_length,
            mtu_length,
            session_id,
            stream_id,
            stripped_channel: stripped_channel.to_string(),
            original_channel: original_channel.to_string(),
            source_identity: source_identity.to_string(),
        })
    }
}

/// `RecordingSubscriptionDescriptor` (template id 23). Wire-only.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecordingSubscriptionDescriptor {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub subscription_id: i64,
    pub stream_id: i32,
    pub stripped_channel: String,
}

impl RecordingSubscriptionDescriptor {
    pub const TEMPLATE_ID: u16 = 23;
    pub const BLOCK_LENGTH: u16 = 28;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.stripped_channel.len()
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
        s.put_i64(body + 16, self.subscription_id)?;
        s.put_i32(body + 24, self.stream_id)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.stripped_channel)?;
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
        _acting_version: u16,
    ) -> DecodeResult<Self> {
        let control_session_id = buf.get_i64(offset)?;
        let correlation_id = buf.get_i64(offset + 8)?;
        let subscription_id = buf.get_i64(offset + 16)?;
        let stream_id = buf.get_i32(offset + 24)?;
        let limit = offset + acting_block_length as usize;
        let (stripped_channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            subscription_id,
            stream_id,
            stripped_channel: stripped_channel.to_string(),
        })
    }
}

/// `RecordingSignalEvent` (template id 24). Wire-only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RecordingSignalEvent {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub subscription_id: i64,
    pub position: i64,
    pub signal: RecordingSignal,
}

impl RecordingSignalEvent {
    pub const TEMPLATE_ID: u16 = 24;
    pub const BLOCK_LENGTH: u16 = 44;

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
        s.put_i64(body + 24, self.subscription_id)?;
        s.put_i64(body + 32, self.position)?;
        s.put_i32(body + 40, self.signal.value())?;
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
            subscription_id: buf.get_i64(offset + 24)?,
            position: buf.get_i64(offset + 32)?,
            signal: RecordingSignal::from(buf.get_i32(offset + 40)?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_header_layout() {
        // Java writes the CatalogHeader body directly at offset 0 with
        // no SBE message header. This test pins that layout.
        let h = CatalogHeader {
            version: 0x0003_0100, // 3.1.0
            length: 32,
            next_recording_id: 7,
            alignment: 64,
            reserved: -1,
        };
        let mut buf = vec![0u8; h.encoded_length()];
        h.encode(&mut buf).unwrap();
        assert_eq!(buf.len(), CatalogHeader::ENCODED_LENGTH);
        assert_eq!(CatalogHeader::decode(Slice::new(&buf)).unwrap(), h);
        // Field offsets — must match Java's CatalogHeaderEncoder.
        assert_eq!(&buf[0..4], &h.version.to_le_bytes());
        assert_eq!(&buf[4..8], &h.length.to_le_bytes());
        assert_eq!(&buf[8..16], &h.next_recording_id.to_le_bytes());
        assert_eq!(&buf[16..20], &h.alignment.to_le_bytes());
        assert_eq!(buf[31], 0xFF); // reserved at byte 31
    }

    #[test]
    fn recording_descriptor_header_layout() {
        let h = RecordingDescriptorHeader {
            length: 256,
            state: RecordingState::Valid,
            checksum: 0x1234_5678_u32 as i32,
            reserved: -1,
        };
        let mut buf = vec![0u8; RecordingDescriptorHeader::ENCODED_LENGTH];
        h.encode(&mut buf).unwrap();
        // Verify field offsets explicitly: layout matters for catalog file.
        assert_eq!(&buf[0..4], &h.length.to_le_bytes());
        assert_eq!(&buf[4..8], &h.state.value().to_le_bytes());
        assert_eq!(&buf[8..12], &h.checksum.to_le_bytes());
        assert_eq!(buf[31], 0xFF);
        assert_eq!(
            RecordingDescriptorHeader::decode(Slice::new(&buf)).unwrap(),
            h
        );
    }

    #[test]
    fn recording_descriptor_roundtrip_and_offsets() {
        let d = RecordingDescriptor {
            control_session_id: -1,
            correlation_id: 42,
            recording_id: 100,
            start_timestamp: 1_700_000_000_000,
            stop_timestamp: 1_700_000_001_000,
            start_position: 0,
            stop_position: 65536,
            initial_term_id: 7,
            segment_file_length: 16 * 1024 * 1024,
            term_buffer_length: 64 * 1024,
            mtu_length: 1408,
            session_id: 0xCAFE,
            stream_id: 99,
            stripped_channel: "aeron:udp?endpoint=h:8010".into(),
            original_channel: "aeron:udp?endpoint=h:8010|alias=archive".into(),
            source_identity: "172.16.0.1:50000".into(),
        };
        let mut buf = vec![0u8; d.encoded_length()];
        d.encode(&mut buf).unwrap();
        let decoded = RecordingDescriptor::decode(Slice::new(&buf)).unwrap();
        assert_eq!(decoded, d);

        // Check key offsets so future Catalog work can rely on them.
        let body = &buf[MESSAGE_HEADER_LENGTH..];
        assert_eq!(
            i64::from_le_bytes(body[16..24].try_into().unwrap()),
            d.recording_id
        );
        assert_eq!(
            i32::from_le_bytes(body[72..76].try_into().unwrap()),
            d.session_id
        );
    }

    #[test]
    fn recording_descriptor_body_only_form() {
        let d = RecordingDescriptor {
            recording_id: 1,
            stripped_channel: "ch".into(),
            original_channel: "orig".into(),
            source_identity: "src".into(),
            ..Default::default()
        };
        let body_len = d.body_encoded_length();
        let mut buf = vec![0u8; body_len];
        let n = d.encode_body(&mut buf, 0).unwrap();
        assert_eq!(n, body_len);
        let decoded = RecordingDescriptor::decode_body(
            Slice::new(&buf),
            0,
            RecordingDescriptor::BLOCK_LENGTH,
            SCHEMA_VERSION,
        )
        .unwrap();
        assert_eq!(decoded, d);
    }

    #[test]
    fn recording_signal_event_roundtrip() {
        let m = RecordingSignalEvent {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            subscription_id: 4,
            position: 5,
            signal: RecordingSignal::Sync,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(RecordingSignalEvent::decode(Slice::new(&buf)).unwrap(), m);
    }

    #[test]
    fn recording_subscription_descriptor_roundtrip() {
        let m = RecordingSubscriptionDescriptor {
            control_session_id: 1,
            correlation_id: 2,
            subscription_id: 3,
            stream_id: 7,
            stripped_channel: "aeron:udp".into(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(
            RecordingSubscriptionDescriptor::decode(Slice::new(&buf)).unwrap(),
            m
        );
    }
}
