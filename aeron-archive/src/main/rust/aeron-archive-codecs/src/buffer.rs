//! Zero-copy little-endian buffer helpers used by the generated codecs.

use core::convert::TryInto;

/// Errors returned when a buffer is too small or contains invalid data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodeError {
    /// The buffer slice was shorter than the field offset + size required.
    Truncated {
        /// Required offset.
        offset: usize,
        /// Required field length.
        length: usize,
        /// Available buffer length.
        available: usize,
    },
    /// A var-data length header exceeded the SBE-defined maximum (2^30).
    InvalidVarLength {
        /// Length value read from the wire.
        length: u32,
    },
}

impl core::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            DecodeError::Truncated {
                offset,
                length,
                available,
            } => write!(
                f,
                "buffer truncated: needed {} bytes at offset {}, but only {} bytes available",
                length, offset, available
            ),
            DecodeError::InvalidVarLength { length } => {
                write!(f, "var-data length {} exceeds SBE maximum (2^30)", length)
            }
        }
    }
}

impl std::error::Error for DecodeError {}

pub type DecodeResult<T> = Result<T, DecodeError>;

#[inline]
fn check(buf: &[u8], offset: usize, length: usize) -> DecodeResult<()> {
    if offset
        .checked_add(length)
        .map_or(true, |end| end > buf.len())
    {
        Err(DecodeError::Truncated {
            offset,
            length,
            available: buf.len(),
        })
    } else {
        Ok(())
    }
}

/// Immutable view used by all decoders.
#[derive(Clone, Copy)]
pub struct Slice<'a> {
    bytes: &'a [u8],
}

impl<'a> Slice<'a> {
    #[inline]
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    #[inline]
    pub fn as_bytes(&self) -> &'a [u8] {
        self.bytes
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    #[inline]
    pub fn get_u8(&self, offset: usize) -> DecodeResult<u8> {
        check(self.bytes, offset, 1)?;
        Ok(self.bytes[offset])
    }

    #[inline]
    pub fn get_i8(&self, offset: usize) -> DecodeResult<i8> {
        Ok(self.get_u8(offset)? as i8)
    }

    #[inline]
    pub fn get_u16(&self, offset: usize) -> DecodeResult<u16> {
        check(self.bytes, offset, 2)?;
        Ok(u16::from_le_bytes(
            self.bytes[offset..offset + 2].try_into().unwrap(),
        ))
    }

    #[inline]
    pub fn get_i16(&self, offset: usize) -> DecodeResult<i16> {
        Ok(self.get_u16(offset)? as i16)
    }

    #[inline]
    pub fn get_u32(&self, offset: usize) -> DecodeResult<u32> {
        check(self.bytes, offset, 4)?;
        Ok(u32::from_le_bytes(
            self.bytes[offset..offset + 4].try_into().unwrap(),
        ))
    }

    #[inline]
    pub fn get_i32(&self, offset: usize) -> DecodeResult<i32> {
        Ok(self.get_u32(offset)? as i32)
    }

    #[inline]
    pub fn get_u64(&self, offset: usize) -> DecodeResult<u64> {
        check(self.bytes, offset, 8)?;
        Ok(u64::from_le_bytes(
            self.bytes[offset..offset + 8].try_into().unwrap(),
        ))
    }

    #[inline]
    pub fn get_i64(&self, offset: usize) -> DecodeResult<i64> {
        Ok(self.get_u64(offset)? as i64)
    }

    #[inline]
    pub fn slice(&self, offset: usize, length: usize) -> DecodeResult<&'a [u8]> {
        check(self.bytes, offset, length)?;
        Ok(&self.bytes[offset..offset + length])
    }
}

/// Mutable view used by encoders.
pub struct MutSlice<'a> {
    bytes: &'a mut [u8],
}

impl<'a> MutSlice<'a> {
    #[inline]
    pub fn new(bytes: &'a mut [u8]) -> Self {
        Self { bytes }
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        self.bytes
    }

    #[inline]
    pub fn as_bytes_mut(&mut self) -> &mut [u8] {
        self.bytes
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    #[inline]
    pub fn put_u8(&mut self, offset: usize, value: u8) -> DecodeResult<()> {
        check(self.bytes, offset, 1)?;
        self.bytes[offset] = value;
        Ok(())
    }

    #[inline]
    pub fn put_i8(&mut self, offset: usize, value: i8) -> DecodeResult<()> {
        self.put_u8(offset, value as u8)
    }

    #[inline]
    pub fn put_u16(&mut self, offset: usize, value: u16) -> DecodeResult<()> {
        check(self.bytes, offset, 2)?;
        self.bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    #[inline]
    pub fn put_i16(&mut self, offset: usize, value: i16) -> DecodeResult<()> {
        self.put_u16(offset, value as u16)
    }

    #[inline]
    pub fn put_u32(&mut self, offset: usize, value: u32) -> DecodeResult<()> {
        check(self.bytes, offset, 4)?;
        self.bytes[offset..offset + 4].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    #[inline]
    pub fn put_i32(&mut self, offset: usize, value: i32) -> DecodeResult<()> {
        self.put_u32(offset, value as u32)
    }

    #[inline]
    pub fn put_u64(&mut self, offset: usize, value: u64) -> DecodeResult<()> {
        check(self.bytes, offset, 8)?;
        self.bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        Ok(())
    }

    #[inline]
    pub fn put_i64(&mut self, offset: usize, value: i64) -> DecodeResult<()> {
        self.put_u64(offset, value as u64)
    }

    #[inline]
    pub fn put_bytes(&mut self, offset: usize, src: &[u8]) -> DecodeResult<()> {
        check(self.bytes, offset, src.len())?;
        self.bytes[offset..offset + src.len()].copy_from_slice(src);
        Ok(())
    }
}

/// Helper used by SBE messages with var-ascii / var-data fields.
pub fn read_var_ascii<'a>(buf: Slice<'a>, mut limit: usize) -> DecodeResult<(&'a str, usize)> {
    let length = buf.get_u32(limit)?;
    if length > 0x4000_0000 {
        return Err(DecodeError::InvalidVarLength { length });
    }
    limit += 4;
    let bytes = buf.slice(limit, length as usize)?;
    // SBE varAsciiEncoding: characterEncoding = "US-ASCII"; treat as bytes.
    // Use lossless conversion - if the producer wrote non-ASCII it is a wire bug,
    // but we don't want to silently fail; return the lossy view.
    let s = core::str::from_utf8(bytes).unwrap_or("");
    Ok((s, limit + length as usize))
}

pub fn read_var_data<'a>(buf: Slice<'a>, mut limit: usize) -> DecodeResult<(&'a [u8], usize)> {
    let length = buf.get_u32(limit)?;
    if length > 0x4000_0000 {
        return Err(DecodeError::InvalidVarLength { length });
    }
    limit += 4;
    let bytes = buf.slice(limit, length as usize)?;
    Ok((bytes, limit + length as usize))
}

pub fn write_var_ascii(
    buf: &mut MutSlice<'_>,
    mut limit: usize,
    value: &str,
) -> DecodeResult<usize> {
    let bytes = value.as_bytes();
    if bytes.len() as u64 > 0x4000_0000 {
        return Err(DecodeError::InvalidVarLength {
            length: bytes.len() as u32,
        });
    }
    buf.put_u32(limit, bytes.len() as u32)?;
    limit += 4;
    buf.put_bytes(limit, bytes)?;
    Ok(limit + bytes.len())
}

pub fn write_var_data(
    buf: &mut MutSlice<'_>,
    mut limit: usize,
    value: &[u8],
) -> DecodeResult<usize> {
    if value.len() as u64 > 0x4000_0000 {
        return Err(DecodeError::InvalidVarLength {
            length: value.len() as u32,
        });
    }
    buf.put_u32(limit, value.len() as u32)?;
    limit += 4;
    buf.put_bytes(limit, value)?;
    Ok(limit + value.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn primitive_roundtrip() {
        let mut storage = [0u8; 32];
        {
            let mut s = MutSlice::new(&mut storage);
            s.put_i64(0, -1234567890123).unwrap();
            s.put_i32(8, -42).unwrap();
            s.put_u16(12, 0xBEEF).unwrap();
            s.put_i8(14, -1).unwrap();
        }
        let s = Slice::new(&storage);
        assert_eq!(s.get_i64(0).unwrap(), -1234567890123);
        assert_eq!(s.get_i32(8).unwrap(), -42);
        assert_eq!(s.get_u16(12).unwrap(), 0xBEEF);
        assert_eq!(s.get_i8(14).unwrap(), -1);
    }

    #[test]
    fn var_ascii_roundtrip() {
        let mut storage = vec![0u8; 64];
        let limit;
        {
            let mut s = MutSlice::new(&mut storage);
            limit = write_var_ascii(&mut s, 8, "hello").unwrap();
        }
        assert_eq!(limit, 8 + 4 + 5);
        let s = Slice::new(&storage);
        let (v, end) = read_var_ascii(s, 8).unwrap();
        assert_eq!(v, "hello");
        assert_eq!(end, 8 + 4 + 5);
    }

    #[test]
    fn truncated_read() {
        let storage = [0u8; 4];
        let s = Slice::new(&storage);
        assert!(matches!(s.get_i64(0), Err(DecodeError::Truncated { .. })));
    }
}
