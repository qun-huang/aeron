//! Control session lifecycle messages.

use crate::buffer::{
    read_var_ascii, read_var_data, write_var_ascii, write_var_data, DecodeError, DecodeResult,
    MutSlice, Slice,
};
use crate::header::{MessageHeaderDecoder, MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};
use crate::messages::types::ControlResponseCode;
use crate::{SCHEMA_ID, SCHEMA_VERSION};

/// `ControlResponse` (template id 1).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ControlResponse {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub relevant_id: i64,
    pub code: ControlResponseCode,
    /// `version_t` (since v4). 0 means absent on the wire.
    pub version: i32,
    pub error_message: String,
}

impl ControlResponse {
    pub const TEMPLATE_ID: u16 = 1;
    pub const BLOCK_LENGTH: u16 = 32;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.error_message.len()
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
        s.put_i64(body + 16, self.relevant_id)?;
        s.put_i32(body + 24, self.code.value())?;
        s.put_i32(body + 28, self.version)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.error_message)?;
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
        let relevant_id = buf.get_i64(offset + 16)?;
        let code = ControlResponseCode::from(buf.get_i32(offset + 24)?);
        let version = if acting_version >= 4 && acting_block_length >= 32 {
            buf.get_i32(offset + 28)?
        } else {
            0
        };
        let limit = offset + acting_block_length as usize;
        let (error_message, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            relevant_id,
            code,
            version,
            error_message: error_message.to_string(),
        })
    }
}

/// `ConnectRequest` (template id 2).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConnectRequest {
    pub correlation_id: i64,
    pub response_stream_id: i32,
    /// `version_t` (since v2). 0 means absent.
    pub version: i32,
    pub response_channel: String,
}

impl ConnectRequest {
    pub const TEMPLATE_ID: u16 = 2;
    pub const BLOCK_LENGTH: u16 = 16;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.response_channel.len()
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
        s.put_i64(body, self.correlation_id)?;
        s.put_i32(body + 8, self.response_stream_id)?;
        s.put_i32(body + 12, self.version)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_ascii(&mut s, limit, &self.response_channel)?;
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
        let correlation_id = buf.get_i64(offset)?;
        let response_stream_id = buf.get_i32(offset + 8)?;
        let version = if acting_version >= 2 && acting_block_length >= 16 {
            buf.get_i32(offset + 12)?
        } else {
            0
        };
        let limit = offset + acting_block_length as usize;
        let (response_channel, _) = read_var_ascii(buf, limit)?;
        Ok(Self {
            correlation_id,
            response_stream_id,
            version,
            response_channel: response_channel.to_string(),
        })
    }
}

/// `CloseSessionRequest` (template id 3).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CloseSessionRequest {
    pub control_session_id: i64,
}

impl CloseSessionRequest {
    pub const TEMPLATE_ID: u16 = 3;
    pub const BLOCK_LENGTH: u16 = 8;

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
        s.put_i64(MESSAGE_HEADER_LENGTH, self.control_session_id)?;
        Ok(MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize)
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
        })
    }
}

/// `AuthConnectRequest` (template id 58).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthConnectRequest {
    pub correlation_id: i64,
    pub response_stream_id: i32,
    pub version: i32,
    pub response_channel: String,
    pub encoded_credentials: Vec<u8>,
    /// Since v12.
    pub client_info: String,
}

impl AuthConnectRequest {
    pub const TEMPLATE_ID: u16 = 58;
    pub const BLOCK_LENGTH: u16 = 16;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH
            + Self::BLOCK_LENGTH as usize
            + 4
            + self.response_channel.len()
            + 4
            + self.encoded_credentials.len()
            + 4
            + self.client_info.len()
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
        s.put_i64(body, self.correlation_id)?;
        s.put_i32(body + 8, self.response_stream_id)?;
        s.put_i32(body + 12, self.version)?;
        let mut limit = body + Self::BLOCK_LENGTH as usize;
        limit = write_var_ascii(&mut s, limit, &self.response_channel)?;
        limit = write_var_data(&mut s, limit, &self.encoded_credentials)?;
        limit = write_var_ascii(&mut s, limit, &self.client_info)?;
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
        let correlation_id = buf.get_i64(offset)?;
        let response_stream_id = buf.get_i32(offset + 8)?;
        let version = buf.get_i32(offset + 12)?;
        let mut limit = offset + acting_block_length as usize;
        let (response_channel, next) = read_var_ascii(buf, limit)?;
        limit = next;
        let (encoded_credentials, next) = read_var_data(buf, limit)?;
        limit = next;
        let client_info = if acting_version >= 12 {
            let (s, _) = read_var_ascii(buf, limit)?;
            s.to_string()
        } else {
            String::new()
        };
        Ok(Self {
            correlation_id,
            response_stream_id,
            version,
            response_channel: response_channel.to_string(),
            encoded_credentials: encoded_credentials.to_vec(),
            client_info,
        })
    }
}

/// `Challenge` (template id 59).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Challenge {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub version: i32,
    pub encoded_challenge: Vec<u8>,
}

impl Challenge {
    pub const TEMPLATE_ID: u16 = 59;
    pub const BLOCK_LENGTH: u16 = 20;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.encoded_challenge.len()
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
        s.put_i32(body + 16, self.version)?;
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_data(&mut s, limit, &self.encoded_challenge)?;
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
        let version = buf.get_i32(offset + 16)?;
        let limit = offset + acting_block_length as usize;
        let (encoded_challenge, _) = read_var_data(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            version,
            encoded_challenge: encoded_challenge.to_vec(),
        })
    }
}

/// `ChallengeResponse` (template id 60).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ChallengeResponse {
    pub control_session_id: i64,
    pub correlation_id: i64,
    pub encoded_credentials: Vec<u8>,
}

impl ChallengeResponse {
    pub const TEMPLATE_ID: u16 = 60;
    pub const BLOCK_LENGTH: u16 = 16;

    pub fn encoded_length(&self) -> usize {
        MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize + 4 + self.encoded_credentials.len()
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
        let limit = body + Self::BLOCK_LENGTH as usize;
        let end = write_var_data(&mut s, limit, &self.encoded_credentials)?;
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
        let limit = offset + acting_block_length as usize;
        let (encoded_credentials, _) = read_var_data(buf, limit)?;
        Ok(Self {
            control_session_id,
            correlation_id,
            encoded_credentials: encoded_credentials.to_vec(),
        })
    }
}

/// `KeepAliveRequest` (template id 61).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct KeepAliveRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
}

impl KeepAliveRequest {
    pub const TEMPLATE_ID: u16 = 61;
    pub const BLOCK_LENGTH: u16 = 16;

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
        s.put_i64(MESSAGE_HEADER_LENGTH, self.control_session_id)?;
        s.put_i64(MESSAGE_HEADER_LENGTH + 8, self.correlation_id)?;
        Ok(MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize)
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
        })
    }
}

/// `Ping` (template id 106, since v11).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Ping {
    pub control_session_id: i64,
}

impl Ping {
    pub const TEMPLATE_ID: u16 = 106;
    pub const BLOCK_LENGTH: u16 = 8;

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
        s.put_i64(MESSAGE_HEADER_LENGTH, self.control_session_id)?;
        Ok(MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize)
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
        })
    }
}

/// `ArchiveIdRequest` (template id 68, since v9).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ArchiveIdRequest {
    pub control_session_id: i64,
    pub correlation_id: i64,
}

impl ArchiveIdRequest {
    pub const TEMPLATE_ID: u16 = 68;
    pub const BLOCK_LENGTH: u16 = 16;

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
        s.put_i64(MESSAGE_HEADER_LENGTH, self.control_session_id)?;
        s.put_i64(MESSAGE_HEADER_LENGTH + 8, self.correlation_id)?;
        Ok(MESSAGE_HEADER_LENGTH + Self::BLOCK_LENGTH as usize)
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
        })
    }
}

#[allow(dead_code)]
fn _unused(_e: DecodeError) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_response_roundtrip() {
        let msg = ControlResponse {
            control_session_id: 42,
            correlation_id: 100,
            relevant_id: 7,
            code: ControlResponseCode::Error,
            version: 0x010203,
            error_message: "boom".to_string(),
        };
        let mut buf = vec![0u8; msg.encoded_length()];
        let n = msg.encode(&mut buf).unwrap();
        assert_eq!(n, msg.encoded_length());
        let decoded = ControlResponse::decode(Slice::new(&buf)).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn connect_request_roundtrip() {
        let msg = ConnectRequest {
            correlation_id: -1,
            response_stream_id: 99,
            version: 0x0d0000,
            response_channel: "aeron:udp?endpoint=localhost:8010".to_string(),
        };
        let mut buf = vec![0u8; msg.encoded_length()];
        msg.encode(&mut buf).unwrap();
        assert_eq!(ConnectRequest::decode(Slice::new(&buf)).unwrap(), msg);
    }

    #[test]
    fn auth_connect_with_client_info() {
        let msg = AuthConnectRequest {
            correlation_id: 1,
            response_stream_id: 2,
            version: 0x0d0000,
            response_channel: "aeron:ipc".to_string(),
            encoded_credentials: vec![1, 2, 3, 4],
            client_info: "rusteron".to_string(),
        };
        let mut buf = vec![0u8; msg.encoded_length()];
        msg.encode(&mut buf).unwrap();
        let decoded = AuthConnectRequest::decode(Slice::new(&buf)).unwrap();
        assert_eq!(decoded, msg);
    }

    #[test]
    fn challenge_response_roundtrip() {
        let msg = ChallengeResponse {
            control_session_id: 7,
            correlation_id: 8,
            encoded_credentials: vec![10, 20, 30],
        };
        let mut buf = vec![0u8; msg.encoded_length()];
        msg.encode(&mut buf).unwrap();
        assert_eq!(ChallengeResponse::decode(Slice::new(&buf)).unwrap(), msg);
    }

    #[test]
    fn keepalive_close_archiveid_ping_roundtrip() {
        for (cs, cor) in [(1i64, 2i64), (-1, -1), (i64::MAX, i64::MIN)] {
            let m = KeepAliveRequest {
                control_session_id: cs,
                correlation_id: cor,
            };
            let mut buf = vec![0u8; m.encoded_length()];
            m.encode(&mut buf).unwrap();
            assert_eq!(KeepAliveRequest::decode(Slice::new(&buf)).unwrap(), m);
        }

        let close = CloseSessionRequest {
            control_session_id: 99,
        };
        let mut buf = vec![0u8; close.encoded_length()];
        close.encode(&mut buf).unwrap();
        assert_eq!(
            CloseSessionRequest::decode(Slice::new(&buf)).unwrap(),
            close
        );

        let aid = ArchiveIdRequest {
            control_session_id: 55,
            correlation_id: 66,
        };
        let mut buf = vec![0u8; aid.encoded_length()];
        aid.encode(&mut buf).unwrap();
        assert_eq!(ArchiveIdRequest::decode(Slice::new(&buf)).unwrap(), aid);

        let p = Ping {
            control_session_id: 5,
        };
        let mut buf = vec![0u8; p.encoded_length()];
        p.encode(&mut buf).unwrap();
        assert_eq!(Ping::decode(Slice::new(&buf)).unwrap(), p);
    }
}
