//! Recording control messages — start, stop, extend, list, query, truncate,
//! position, and channel update.

use crate::buffer::{read_var_ascii, write_var_ascii, DecodeResult, MutSlice, Slice};
use crate::header::{MessageHeaderDecoder, MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use crate::messages::types::{BooleanType, SourceLocation};
use crate::{SCHEMA_ID, SCHEMA_VERSION};

/// `StartRecordingRequest` (template id 4).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StartRecordingRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub stream_id: i32,
    pub source_location: SourceLocation,
    pub channel: String,
}

impl StartRecordingRequest {
    pub const TEMPLATE_ID: u16 = 4;
    pub const BLOCK_LENGTH: u16 = 24;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        s.put_i32(body + 16, self.stream_id)?;
        s.put_i32(body + 20, self.source_location.value())?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let stream_id = buf.get_i32(offset + 16)?;
        let source_location = SourceLocation::from(buf.get_i32(offset + 20)?);
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            stream_id,
            source_location,
            channel: channel.to_string(),
        })
    }
}

/// `StopRecordingRequest` (template id 5).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StopRecordingRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub stream_id: i32,
    pub channel: String,
}

impl StopRecordingRequest {
    pub const TEMPLATE_ID: u16 = 5;
    pub const BLOCK_LENGTH: u16 = 20;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        s.put_i32(body + 16, self.stream_id)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let stream_id = buf.get_i32(offset + 16)?;
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            stream_id,
            channel: channel.to_string(),
        })
    }
}

/// Body shared by all "id-only" requests: control_session_id, correlation_id,
/// recording_id (or similar 24-byte block).
macro_rules! id_request {
    ($name:ident, $tid:expr, $field:ident) => {
        #[derive(Debug, Clone, PartialEq, Eq, Default)]
        pub struct $name {
            pub control_session_id: i64,
            pub correlation_id: i64,
            pub $field: i64,
        }

        impl $name {
            pub const TEMPLATE_ID: u16 = $tid;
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
                s.put_i64(body + 16, self.$field)?;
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
                    $field: buf.get_i64(offset + 16)?,
                })
            }
        }
    };
}

id_request!(ListRecordingRequest, 10, recording_id);
id_request!(RecordingPositionRequest, 12, recording_id);
id_request!(StopRecordingSubscriptionRequest, 14, subscription_id);
id_request!(StopPositionRequest, 15, recording_id);
id_request!(StartPositionRequest, 52, recording_id);
id_request!(DeleteDetachedSegmentsRequest, 54, recording_id);
id_request!(AttachSegmentsRequest, 56, recording_id);
id_request!(StopRecordingByIdentityRequest, 65, recording_id);
id_request!(MaxRecordedPositionRequest, 67, recording_id);
id_request!(PurgeRecordingRequest, 104, recording_id);
id_request!(ReplayTokenRequest, 105, recording_id);

/// `ListRecordingsRequest` (template id 8).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ListRecordingsRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub from_recording_id: i64,
    pub record_count: i32,
}

impl ListRecordingsRequest {
    pub const TEMPLATE_ID: u16 = 8;
    pub const BLOCK_LENGTH: u16 = 28;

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
        s.put_i64(body + 16, self.from_recording_id)?;
        s.put_i32(body + 24, self.record_count)?;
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
            from_recording_id: buf.get_i64(offset + 16)?,
            record_count: buf.get_i32(offset + 24)?,
        })
    }
}

/// `ListRecordingsForUriRequest` (template id 9).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ListRecordingsForUriRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub from_recording_id: i64,
    pub record_count: i32,
    pub stream_id: i32,
    pub channel: String,
}

impl ListRecordingsForUriRequest {
    pub const TEMPLATE_ID: u16 = 9;
    pub const BLOCK_LENGTH: u16 = 32;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        s.put_i64(body + 16, self.from_recording_id)?;
        s.put_i32(body + 24, self.record_count)?;
        s.put_i32(body + 28, self.stream_id)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let from_recording_id = buf.get_i64(offset + 16)?;
        let record_count = buf.get_i32(offset + 24)?;
        let stream_id = buf.get_i32(offset + 28)?;
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            from_recording_id,
            record_count,
            stream_id,
            channel: channel.to_string(),
        })
    }
}

/// `ExtendRecordingRequest` (template id 11).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExtendRecordingRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub stream_id: i32,
    pub source_location: SourceLocation,
    pub channel: String,
}

impl ExtendRecordingRequest {
    pub const TEMPLATE_ID: u16 = 11;
    pub const BLOCK_LENGTH: u16 = 32;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        s.put_i32(body + 24, self.stream_id)?;
        s.put_i32(body + 28, self.source_location.value())?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let recording_id = buf.get_i64(offset + 16)?;
        let stream_id = buf.get_i32(offset + 24)?;
        let source_location = SourceLocation::from(buf.get_i32(offset + 28)?);
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            recording_id,
            stream_id,
            source_location,
            channel: channel.to_string(),
        })
    }
}

/// `TruncateRecordingRequest` (template id 13).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TruncateRecordingRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub position: i64,
}

impl TruncateRecordingRequest {
    pub const TEMPLATE_ID: u16 = 13;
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
        s.put_i64(body + 24, self.position)?;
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
            position: buf.get_i64(offset + 24)?,
        })
    }
}

/// `FindLastMatchingRecordingRequest` (template id 16).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct FindLastMatchingRecordingRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub min_recording_id: i64,
    pub session_id: i32,
    pub stream_id: i32,
    pub channel: String,
}

impl FindLastMatchingRecordingRequest {
    pub const TEMPLATE_ID: u16 = 16;
    pub const BLOCK_LENGTH: u16 = 32;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        s.put_i64(body + 16, self.min_recording_id)?;
        s.put_i32(body + 24, self.session_id)?;
        s.put_i32(body + 28, self.stream_id)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let min_recording_id = buf.get_i64(offset + 16)?;
        let session_id = buf.get_i32(offset + 24)?;
        let stream_id = buf.get_i32(offset + 28)?;
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            min_recording_id,
            session_id,
            stream_id,
            channel: channel.to_string(),
        })
    }
}

/// `ListRecordingSubscriptionsRequest` (template id 17).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ListRecordingSubscriptionsRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub pseudo_index: i32,
    pub subscription_count: i32,
    pub apply_stream_id: BooleanType,
    pub stream_id: i32,
    pub channel: String,
}

impl ListRecordingSubscriptionsRequest {
    pub const TEMPLATE_ID: u16 = 17;
    pub const BLOCK_LENGTH: u16 = 36;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        s.put_i32(body + 16, self.pseudo_index)?;
        s.put_i32(body + 20, self.subscription_count)?;
        s.put_i32(body + 24, self.apply_stream_id.value())?;
        s.put_i32(body + 28, self.stream_id)?;
        // 32..36 is reserved padding to match Java SBE block layout
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let pseudo_index = buf.get_i32(offset + 16)?;
        let subscription_count = buf.get_i32(offset + 20)?;
        let apply_stream_id = BooleanType::from(buf.get_i32(offset + 24)?);
        let stream_id = buf.get_i32(offset + 28)?;
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            pseudo_index,
            subscription_count,
            apply_stream_id,
            stream_id,
            channel: channel.to_string(),
        })
    }
}

/// `StartRecordingRequest2` (template id 63).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StartRecordingRequest2 {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub stream_id: i32,
    pub source_location: SourceLocation,
    pub auto_stop: BooleanType,
    pub channel: String,
}

impl StartRecordingRequest2 {
    pub const TEMPLATE_ID: u16 = 63;
    pub const BLOCK_LENGTH: u16 = 28;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        s.put_i32(body + 16, self.stream_id)?;
        s.put_i32(body + 20, self.source_location.value())?;
        s.put_i32(body + 24, self.auto_stop.value())?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let stream_id = buf.get_i32(offset + 16)?;
        let source_location = SourceLocation::from(buf.get_i32(offset + 20)?);
        let auto_stop = BooleanType::from(buf.get_i32(offset + 24)?);
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            stream_id,
            source_location,
            auto_stop,
            channel: channel.to_string(),
        })
    }
}

/// `ExtendRecordingRequest2` (template id 64).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExtendRecordingRequest2 {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub stream_id: i32,
    pub source_location: SourceLocation,
    pub auto_stop: BooleanType,
    pub channel: String,
}

impl ExtendRecordingRequest2 {
    pub const TEMPLATE_ID: u16 = 64;
    pub const BLOCK_LENGTH: u16 = 36;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        s.put_i32(body + 24, self.stream_id)?;
        s.put_i32(body + 28, self.source_location.value())?;
        s.put_i32(body + 32, self.auto_stop.value())?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let recording_id = buf.get_i64(offset + 16)?;
        let stream_id = buf.get_i32(offset + 24)?;
        let source_location = SourceLocation::from(buf.get_i32(offset + 28)?);
        let auto_stop = BooleanType::from(buf.get_i32(offset + 32)?);
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            recording_id,
            stream_id,
            source_location,
            auto_stop,
            channel: channel.to_string(),
        })
    }
}

/// `UpdateChannelRequest` (template id 107, since v13).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct UpdateChannelRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub recording_id: i64,
    pub channel: String,
}

impl UpdateChannelRequest {
    pub const TEMPLATE_ID: u16 = 107;
    pub const BLOCK_LENGTH: u16 = 24;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.channel.len()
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
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.channel)?;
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
        let recording_id = buf.get_i64(offset + 16)?;
        let limit = offset + acting_block_length as usize;
        let (channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            recording_id,
            channel: channel.to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rt<M, F>(msg: &M, encoded_length: usize, encode: F, decode: impl Fn(Slice<'_>) -> M)
    where
        M: PartialEq + std::fmt::Debug,
        F: Fn(&M, &mut [u8]) -> DecodeResult<usize>,
    {
        let mut buf = vec![0u8; encoded_length];
        let n = encode(msg, &mut buf).unwrap();
        assert_eq!(n, encoded_length);
        let decoded = decode(Slice::new(&buf));
        assert_eq!(&decoded, msg);
    }

    #[test]
    fn start_recording_roundtrip() {
        let msg = StartRecordingRequest {
            control_session_id: 1,
            correlation_id: 2,
            stream_id: 7,
            source_location: SourceLocation::Remote,
            channel: "aeron:udp?endpoint=h:1234".to_string(),
        };
        rt(
            &msg,
            msg.encoded_length(),
            |m, b| m.encode(b),
            |b| StartRecordingRequest::decode(b).unwrap(),
        );
    }

    #[test]
    fn list_recordings_for_uri_roundtrip() {
        let msg = ListRecordingsForUriRequest {
            control_session_id: 1,
            correlation_id: 2,
            from_recording_id: 100,
            record_count: 50,
            stream_id: 7,
            channel: "ch".to_string(),
        };
        rt(
            &msg,
            msg.encoded_length(),
            |m, b| m.encode(b),
            |b| ListRecordingsForUriRequest::decode(b).unwrap(),
        );
    }

    #[test]
    fn extend_recording_2_roundtrip() {
        let msg = ExtendRecordingRequest2 {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 99,
            stream_id: 7,
            source_location: SourceLocation::Local,
            auto_stop: BooleanType::True,
            channel: "aeron:ipc".to_string(),
        };
        rt(
            &msg,
            msg.encoded_length(),
            |m, b| m.encode(b),
            |b| ExtendRecordingRequest2::decode(b).unwrap(),
        );
    }

    #[test]
    fn id_request_roundtrip() {
        let m = ListRecordingRequest {
            control_session_id: 5,
            correlation_id: 6,
            recording_id: 7,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(ListRecordingRequest::decode(Slice::new(&buf)).unwrap(), m);

        let m = MaxRecordedPositionRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(
            MaxRecordedPositionRequest::decode(Slice::new(&buf)).unwrap(),
            m
        );
    }

    #[test]
    fn truncate_and_find_last_match() {
        let m = TruncateRecordingRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            position: 4096,
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(
            TruncateRecordingRequest::decode(Slice::new(&buf)).unwrap(),
            m
        );

        let m = FindLastMatchingRecordingRequest {
            control_session_id: 1,
            correlation_id: 2,
            min_recording_id: 0,
            session_id: 0xCAFE,
            stream_id: 7,
            channel: "x".to_string(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(
            FindLastMatchingRecordingRequest::decode(Slice::new(&buf)).unwrap(),
            m
        );
    }

    #[test]
    fn list_recording_subscriptions_roundtrip() {
        let m = ListRecordingSubscriptionsRequest {
            control_session_id: 1,
            correlation_id: 2,
            pseudo_index: 0,
            subscription_count: 10,
            apply_stream_id: BooleanType::True,
            stream_id: 99,
            channel: "aeron:udp".to_string(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(
            ListRecordingSubscriptionsRequest::decode(Slice::new(&buf)).unwrap(),
            m
        );
    }

    #[test]
    fn update_channel_roundtrip() {
        let m = UpdateChannelRequest {
            control_session_id: 1,
            correlation_id: 2,
            recording_id: 3,
            channel: "ch".into(),
        };
        let mut buf = vec![0u8; m.encoded_length()];
        m.encode(&mut buf).unwrap();
        assert_eq!(UpdateChannelRequest::decode(Slice::new(&buf)).unwrap(), m);
    }
}
