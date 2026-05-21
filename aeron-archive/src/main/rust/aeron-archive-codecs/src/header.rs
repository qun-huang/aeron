//! SBE common message header (`messageHeader` composite).

use crate::buffer::{DecodeResult, MutSlice, Slice};

/// Block length of the SBE message header in bytes.
pub const MESSAGE_HEADER_LENGTH: usize = 8;

/// Decoder for the SBE message header.
#[derive(Clone, Copy)]
pub struct MessageHeaderDecoder<'a> {
    buf: Slice<'a>,
    offset: usize,
}

impl<'a> MessageHeaderDecoder<'a> {
    #[inline]
    pub fn wrap(buf: Slice<'a>, offset: usize) -> Self {
        Self { buf, offset }
    }

    #[inline]
    pub fn block_length(&self) -> u16 {
        self.buf.get_u16(self.offset).unwrap_or(0)
    }

    #[inline]
    pub fn template_id(&self) -> u16 {
        self.buf.get_u16(self.offset + 2).unwrap_or(0)
    }

    #[inline]
    pub fn schema_id(&self) -> u16 {
        self.buf.get_u16(self.offset + 4).unwrap_or(0)
    }

    #[inline]
    pub fn version(&self) -> u16 {
        self.buf.get_u16(self.offset + 6).unwrap_or(0)
    }
}

/// Encoder for the SBE message header.
pub struct MessageHeaderEncoder<'a> {
    buf: &'a mut [u8],
    offset: usize,
}

impl<'a> MessageHeaderEncoder<'a> {
    #[inline]
    pub fn wrap(buf: &'a mut [u8], offset: usize) -> Self {
        Self { buf, offset }
    }

    #[inline]
    pub fn block_length(&mut self, value: u16) -> DecodeResult<&mut Self> {
        let mut s = MutSlice::new(self.buf);
        s.put_u16(self.offset, value)?;
        Ok(self)
    }

    #[inline]
    pub fn template_id(&mut self, value: u16) -> DecodeResult<&mut Self> {
        let mut s = MutSlice::new(self.buf);
        s.put_u16(self.offset + 2, value)?;
        Ok(self)
    }

    #[inline]
    pub fn schema_id(&mut self, value: u16) -> DecodeResult<&mut Self> {
        let mut s = MutSlice::new(self.buf);
        s.put_u16(self.offset + 4, value)?;
        Ok(self)
    }

    #[inline]
    pub fn version(&mut self, value: u16) -> DecodeResult<&mut Self> {
        let mut s = MutSlice::new(self.buf);
        s.put_u16(self.offset + 6, value)?;
        Ok(self)
    }

    #[inline]
    pub fn write(
        &mut self,
        block_length: u16,
        template_id: u16,
        schema_id: u16,
        version: u16,
    ) -> DecodeResult<()> {
        self.block_length(block_length)?;
        self.template_id(template_id)?;
        self.schema_id(schema_id)?;
        self.version(version)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_roundtrip() {
        let mut storage = [0u8; MESSAGE_HEADER_LENGTH];
        MessageHeaderEncoder::wrap(&mut storage, 0)
            .write(40, 22, 101, 13)
            .unwrap();
        let dec = MessageHeaderDecoder::wrap(Slice::new(&storage), 0);
        assert_eq!(dec.block_length(), 40);
        assert_eq!(dec.template_id(), 22);
        assert_eq!(dec.schema_id(), 101);
        assert_eq!(dec.version(), 13);
    }
}
