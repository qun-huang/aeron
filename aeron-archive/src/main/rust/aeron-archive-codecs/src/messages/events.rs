//! Recording progress events stream messages.

use crate::buffer::{read_var_ascii, write_var_ascii, DecodeResult, MutSlice, Slice};
use crate::header::{MessageHeaderDecoder, MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use crate::{SCHEMA_ID, SCHEMA_VERSION};

/// `RecordingStarted` (template id 101).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecordingStarted {
    pub recording_id: i64,
    pub start_position: i64,
    pub session_id: i32,
    pub stream_id: i32,
    pub channel: String,
    pub source_identity: String,
}

impl RecordingStarted {
    pub const TEMPLATE_ID: u16 = 101;
    pub const BLOCK_LENGTH: u16 = 24;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH
            + Self::BLOCK_LENGTH as usize
            + 4
            + self.channel.len()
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
        let mut s = MutSlice::new(buf);
        let body = MESSAGE_HEADER_LENGTH;
        s.put_i64(body, self.recording_id)?;
        s.put_i64(body + 8, self.start_position)?;
        s.put_i32(body + 16, self.session_id)?;
        s.put_i32(body + 20, self.stream_id)?;
        let mut limit = body + Self::BLOCK_LENGTH as usize;
        limit = write_var_ascii(&mut s, limit, &self.channel)?;
        limit = write_var_ascii(&mut s, limit, &self.source_identity)?;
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
        let recording_id = buf.get_i64(offset)?;
        let start_position = buf.get_i64(offset + 8)?;
        let session_id = buf.get_i32(offset + 16)?;
        let stream_id = buf.get_i32(offset + 20)?;
        let mut limit = offset + acting_block_length as usize;
        let (channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (source_identity, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            recording_id,
            start_position,
            session_id,
            stream_id,
            channel: channel.to_string(),
            source_identity: source_identity.to_string(),
        })
    }
}

/// `RecordingProgress` (template id 102).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RecordingProgress {
    pub recording_id: i64,
    pub start_position: i64,
    pub position: i64,
}

impl RecordingProgress {
    pub const TEMPLATE_ID: u16 = 102;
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
        s.put_i64(body, self.recording_id)?;
        s.put_i64(body + 8, self.start_position)?;
        s.put_i64(body + 16, self.position)?;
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
            recording_id: buf.get_i64(offset)?,
            start_position: buf.get_i64(offset + 8)?,
            position: buf.get_i64(offset + 16)?,
        })
    }
}

/// `RecordingStopped` (template id 103).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RecordingStopped {
    pub recording_id: i64,
    pub start_position: i64,
    pub stop_position: i64,
}

impl RecordingStopped {
    pub const TEMPLATE_ID: u16 = 103;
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
        s.put_i64(body, self.recording_id)?;
        s.put_i64(body + 8, self.start_position)?;
        s.put_i64(body + 16, self.stop_position)?;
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
            recording_id: buf.get_i64(offset)?,
            start_position: buf.get_i64(offset + 8)?,
            stop_position: buf.get_i64(offset + 16)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recording_started_roundtrip() {
        let m = RecordingStarted {
            recording_id: 1,
            start_position: 0,
            session_id: 0xCAFE,
            stream_id: 7,
            channel: "ch".into(),
            source_identity: "src".into(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(RecordingStarted::decode(Slice::new(&buf)).unwrap(), m);
    }

    #[test]
    fn recording_progress_and_stopped_roundtrip() {
        let p = RecordingProgress {
            recording_id: 1,
            start_position: 0,
            position: 1024,
        };
        let mut buf = vec![0u8; p.encoded_length()];
        p.encode(&mut buf).unwrap();
        assert_eq!(RecordingProgress::decode(Slice::new(&buf)).unwrap(), p);

        let s = RecordingStopped {
            recording_id: 1,
            start_position: 0,
            stop_position: 4096,
        };
        let mut buf = vec![0u8; s.encoded_length()];
        s.encode(&mut buf).unwrap();
        assert_eq!(RecordingStopped::decode(Slice::new(&buf)).unwrap(), s);
    }
}
