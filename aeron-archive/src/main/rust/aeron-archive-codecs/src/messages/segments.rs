//! Segment maintenance messages — detach, delete, purge, attach, migrate.

use crate::buffer::{DecodeResult, MutSlice, Slice};
use crate::header::{MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use crate::{SCHEMA_ID, SCHEMA_VERSION};

/// `DetachSegmentsRequest` (template id 53).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DetachSegmentsRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub new_start_position: i64,
}

impl DetachSegmentsRequest {
    pub const TEMPLATE_ID: u16 = 53;
    pub const BLOCK_LENGTH: u16 = 32;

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
        s.put_i64(body + 24, self.new_start_position)?;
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
            new_start_position: buf.get_i64(offset + 24)?,
        })
    }
}

/// `PurgeSegmentsRequest` (template id 55).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PurgeSegmentsRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub new_start_position: i64,
}

impl PurgeSegmentsRequest {
    pub const TEMPLATE_ID: u16 = 55;
    pub const BLOCK_LENGTH: u16 = 32;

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
        s.put_i64(body + 24, self.new_start_position)?;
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
            new_start_position: buf.get_i64(offset + 24)?,
        })
    }
}

/// `MigrateSegmentsRequest` (template id 57).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MigrateSegmentsRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub src_recording_id: i64,
    pub dst_recording_id: i64,
}

impl MigrateSegmentsRequest {
    pub const TEMPLATE_ID: u16 = 57;
    pub const BLOCK_LENGTH: u16 = 32;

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
        s.put_i64(body + 16, self.src_recording_id)?;
        s.put_i64(body + 24, self.dst_recording_id)?;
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
            src_recording_id: buf.get_i64(offset + 16)?,
            dst_recording_id: buf.get_i64(offset + 24)?,
        })
    }
}

// `DeleteDetachedSegmentsRequest` (id 54) and `AttachSegmentsRequest` (id 56)
// are id-only requests defined in `recording.rs`. Re-exported for
// discoverability.
pub use super::recording::{AttachSegmentsRequest, DeleteDetachedSegmentsRequest};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detach_purge_migrate_roundtrip() {
        let m = DetachSegmentsRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            new_start_position: 4096,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(DetachSegmentsRequest::decode(Slice::new(&buf)).unwrap(), m);

        let m = PurgeSegmentsRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            new_start_position: 4096,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(PurgeSegmentsRequest::decode(Slice::new(&buf)).unwrap(), m);

        let m = MigrateSegmentsRequest {
            control_session_id: 1,
            correlation_id: 2,
            src_recording_id: 100,
            dst_recording_id: 200,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(MigrateSegmentsRequest::decode(Slice::new(&buf)).unwrap(), m);
    }
}
