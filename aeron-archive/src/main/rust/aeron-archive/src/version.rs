//! Aeron `SemanticVersion` packing/unpacking, matching
//! `org.agrona.SemanticVersion`.

/// Compose a major.minor.patch triple into a single `i32` encoded as
/// `(major << 16) | (minor << 8) | patch`. Each component must fit in the
/// allotted range.
#[inline]
pub const fn compose(major: u8, minor: u8, patch: u8) -> i32 {
    ((major as i32) << 16) | ((minor as i32) << 8) | (patch as i32)
}

#[inline]
pub const fn major(v: i32) -> u8 {
    ((v >> 16) & 0xFF) as u8
}

#[inline]
pub const fn minor(v: i32) -> u8 {
    ((v >> 8) & 0xFF) as u8
}

#[inline]
pub const fn patch(v: i32) -> u8 {
    (v & 0xFF) as u8
}

pub fn to_string(v: i32) -> String {
    format!("{}.{}.{}", major(v), minor(v), patch(v))
}

/// Major version of the on-disk archive format, matching
/// `ArchiveMarkFile.MAJOR_VERSION`.
pub const MAJOR_VERSION: u8 = 3;
/// Minor version, matching `ArchiveMarkFile.MINOR_VERSION`.
pub const MINOR_VERSION: u8 = 1;
/// Patch version, matching `ArchiveMarkFile.PATCH_VERSION`.
pub const PATCH_VERSION: u8 = 0;

/// Combined semantic version stored on disk.
pub const SEMANTIC_VERSION: i32 = compose(MAJOR_VERSION, MINOR_VERSION, PATCH_VERSION);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compose_decompose() {
        let v = compose(3, 1, 7);
        assert_eq!(major(v), 3);
        assert_eq!(minor(v), 1);
        assert_eq!(patch(v), 7);
        assert_eq!(to_string(v), "3.1.7");
    }

    #[test]
    fn current_version() {
        assert_eq!(major(SEMANTIC_VERSION), 3);
        assert_eq!(minor(SEMANTIC_VERSION), 1);
        assert_eq!(patch(SEMANTIC_VERSION), 0);
    }
}
