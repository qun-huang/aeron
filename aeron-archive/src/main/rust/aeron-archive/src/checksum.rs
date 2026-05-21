//! Checksum implementations matching `io.aeron.archive.checksum.Checksum`.
//!
//! Matches `org.agrona.checksum.{Crc32, Crc32c}` byte-for-byte. Backed by
//! `crc32fast` (CRC-32 IEEE) and `crc32c` crates.
//!
//! Note: agrona's `Crc32` uses the standard IEEE polynomial 0xEDB88320, which
//! is what `crc32fast` produces. agrona's `Crc32c` uses Castagnoli (0x82F63B78),
//! which is what the `crc32c` crate produces.

/// A checksum function operates on a byte slice and returns a 32-bit value
/// (ints rather than uints because Java stores them as `int`).
pub trait Checksum: Send + Sync {
    fn compute(&self, bytes: &[u8]) -> i32;
    fn name(&self) -> &'static str;
}

/// CRC-32 IEEE.
pub struct Crc32;

impl Checksum for Crc32 {
    fn compute(&self, bytes: &[u8]) -> i32 {
        let mut h = crc32fast::Hasher::new();
        h.update(bytes);
        h.finalize() as i32
    }

    fn name(&self) -> &'static str {
        "CRC-32"
    }
}

/// CRC-32C (Castagnoli).
pub struct Crc32c;

impl Checksum for Crc32c {
    fn compute(&self, bytes: &[u8]) -> i32 {
        crc32c::crc32c(bytes) as i32
    }

    fn name(&self) -> &'static str {
        "CRC-32C"
    }
}

/// Factory matching `Checksums.newInstance(String)` from Java.
pub fn from_name(name: &str) -> Option<Box<dyn Checksum>> {
    match name {
        "CRC-32" | "io.aeron.archive.checksum.Crc32" | "org.agrona.checksum.Crc32" => {
            Some(Box::new(Crc32))
        }
        "CRC-32C" | "io.aeron.archive.checksum.Crc32c" | "org.agrona.checksum.Crc32c" => {
            Some(Box::new(Crc32c))
        }
        _ => None,
    }
}

pub fn crc32() -> Box<dyn Checksum> {
    Box::new(Crc32)
}

pub fn crc32c() -> Box<dyn Checksum> {
    Box::new(Crc32c)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Golden vector: CRC-32 IEEE of "123456789".
    /// Expected 0xCBF43926, but stored as `i32` so it wraps to a negative value.
    #[test]
    fn crc32_golden() {
        let c = Crc32;
        assert_eq!(c.compute(b"123456789") as u32, 0xCBF43926);
        assert_eq!(c.compute(b"") as u32, 0);
    }

    /// Golden vector: CRC-32C (Castagnoli) of "123456789" = 0xE3069283.
    #[test]
    fn crc32c_golden() {
        let c = Crc32c;
        assert_eq!(c.compute(b"123456789") as u32, 0xE3069283);
        assert_eq!(c.compute(b"") as u32, 0);
    }

    #[test]
    fn factory_aliases() {
        assert!(from_name("CRC-32").is_some());
        assert!(from_name("io.aeron.archive.checksum.Crc32").is_some());
        assert!(from_name("CRC-32C").is_some());
        assert!(from_name("org.agrona.checksum.Crc32c").is_some());
        assert!(from_name("unknown").is_none());
    }

    #[test]
    fn names_match_java() {
        assert_eq!(crc32().name(), "CRC-32");
        assert_eq!(crc32c().name(), "CRC-32C");
    }
}
