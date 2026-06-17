//! Segment file constants and helpers shared between the recording writer
//! and the replay reader.
//!
//! The on-disk layout is fixed by Aeron's wire format:
//! - data header is 32 bytes,
//! - frames are 32-byte aligned,
//! - segment files are sparse files of fixed length on a multiple-of-term
//!   boundary,
//! - segment file naming is `{recordingId}-{segmentBasePosition}.rec`.

/// Aeron `DataHeaderFlyweight.HEADER_LENGTH`.
pub const HEADER_LENGTH: usize = 32;
/// Aeron `FrameDescriptor.FRAME_ALIGNMENT`.
pub const FRAME_ALIGNMENT: usize = 32;
/// Aeron `FrameDescriptor.PADDING_FRAME_TYPE`.
pub const PADDING_FRAME_TYPE: i16 = 0;

/// Offset of the `frame length` field within an Aeron data frame header.
pub const FRAME_LENGTH_OFFSET: usize = 0;
/// Offset of the `type` field within an Aeron data frame header.
pub const FRAME_TYPE_OFFSET: usize = 6;
/// Offset of the `session id` field — used by the checksum
/// write-in-place path. Matches Aeron's `DataHeaderFlyweight`:
/// `frame_length(0..4) version(4) flags(5) type(6..8) term_offset(8..12)
/// session_id(12..16) ...`.
pub const FRAME_SESSION_ID_OFFSET: usize = 12;

#[inline]
pub fn align(value: usize, alignment: usize) -> usize {
    (value + alignment - 1) & !(alignment - 1)
}

/// Read an Aeron frame's `length` field at the given offset within `buf`.
///
/// Returns `0` if the slice is too short to contain a header field —
/// callers should treat that as end-of-data. The pre-bounds-checked
/// path is the hot one (recording writer / replay drainer); the
/// safety guard exists so a malformed or truncated buffer (corrupt
/// segment, partial read) returns a benign "no frame" instead of
/// panicking via slice OOB.
#[inline]
pub fn frame_length(buf: &[u8], frame_offset: usize) -> i32 {
    let end = frame_offset
        .saturating_add(FRAME_LENGTH_OFFSET)
        .saturating_add(4);
    if end > buf.len() {
        return 0;
    }
    let bytes: [u8; 4] = match buf[frame_offset + FRAME_LENGTH_OFFSET..end].try_into() {
        Ok(b) => b,
        Err(_) => return 0,
    };
    i32::from_le_bytes(bytes)
}

/// Read an Aeron frame's `type` field at the given offset within `buf`.
/// Returns `PADDING_FRAME_TYPE` (0) if the slice is too short — callers
/// already treat padding as a stop signal.
#[inline]
pub fn frame_type(buf: &[u8], frame_offset: usize) -> i16 {
    let end = frame_offset
        .saturating_add(FRAME_TYPE_OFFSET)
        .saturating_add(2);
    if end > buf.len() {
        return PADDING_FRAME_TYPE;
    }
    let bytes: [u8; 2] = match buf[frame_offset + FRAME_TYPE_OFFSET..end].try_into() {
        Ok(b) => b,
        Err(_) => return PADDING_FRAME_TYPE,
    };
    i16::from_le_bytes(bytes)
}

/// Write an Aeron frame's `session id` field. Used to in-place store a
/// per-fragment checksum. Silently no-ops if the buffer is too short
/// (caller's bounds tracking will see the frame as ending early).
#[inline]
pub fn set_frame_session_id(buf: &mut [u8], frame_offset: usize, session_id: i32) {
    let end = frame_offset
        .saturating_add(FRAME_SESSION_ID_OFFSET)
        .saturating_add(4);
    if end > buf.len() {
        return;
    }
    buf[frame_offset + FRAME_SESSION_ID_OFFSET..end].copy_from_slice(&session_id.to_le_bytes());
}

/// Compute the segment-file base position for a given stream position.
/// Mirrors `AeronArchive.segmentFileBasePosition`.
#[inline]
pub fn segment_file_base_position(
    start_position: i64,
    position: i64,
    term_buffer_length: i32,
    segment_file_length: i32,
) -> i64 {
    let term_mask = (term_buffer_length - 1) as i64;
    let start_term_base = start_position - (start_position & term_mask);
    let length_from_base = position - start_term_base;
    let segment_mask = (segment_file_length - 1) as i64;
    let segments = length_from_base - (length_from_base & segment_mask);
    start_term_base + segments
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_helpers() {
        let mut buf = vec![0u8; 64];
        buf[0..4].copy_from_slice(&100i32.to_le_bytes());
        buf[6..8].copy_from_slice(&PADDING_FRAME_TYPE.to_le_bytes());
        assert_eq!(frame_length(&buf, 0), 100);
        assert_eq!(frame_type(&buf, 0), PADDING_FRAME_TYPE);
        set_frame_session_id(&mut buf, 0, 0xCAFE);
        let session_id = i32::from_le_bytes(buf[12..16].try_into().unwrap());
        assert_eq!(session_id, 0xCAFE);
    }

    #[test]
    fn segment_base_position_matches_java() {
        // From Java tests: term_length=64K, segment_length=128K
        let term = 64 * 1024;
        let seg = 128 * 1024;
        // start = 0, position = 0 → 0
        assert_eq!(segment_file_base_position(0, 0, term, seg), 0);
        // start = 0, position = 64K → 0 (still in first segment)
        assert_eq!(segment_file_base_position(0, term as i64, term, seg), 0);
        // start = 0, position = 128K → 128K (boundary)
        assert_eq!(
            segment_file_base_position(0, seg as i64, term, seg),
            seg as i64
        );
        // start = 0, position = 200K → 128K
        assert_eq!(
            segment_file_base_position(0, 200 * 1024, term, seg),
            seg as i64
        );
        // start = 70K (mid-term), position = 70K → start_term_base = 64K
        assert_eq!(
            segment_file_base_position(70 * 1024, 70 * 1024, term, seg),
            64 * 1024
        );
    }

    #[test]
    fn segment_base_position_non_zero_start_spans_segments() {
        // term=64K, segment=128K (2 terms per segment). Start mid-way
        // through the second term of the recording.
        let term = 64 * 1024;
        let seg = 128 * 1024;
        let start = 64 * 1024 + 1000; // start_term_base = 64K
                                      // Same term as start → base is the start's term base (64K).
        assert_eq!(
            segment_file_base_position(start, start, term, seg),
            64 * 1024
        );
        // Advance one full segment from the start term base.
        assert_eq!(
            segment_file_base_position(start, 64 * 1024 + seg as i64, term, seg),
            64 * 1024 + seg as i64
        );
        // Advance three segments.
        let p = 64 * 1024 + 3 * seg as i64 + 17 * 1024;
        assert_eq!(
            segment_file_base_position(start, p, term, seg),
            64 * 1024 + 3 * seg as i64
        );
    }

    #[test]
    fn segment_base_position_near_i64_max_no_overflow() {
        // Positions near i64::MAX must not overflow the arithmetic.
        let term = 1 << 20; // 1 MiB
        let seg = 1 << 24; // 16 MiB
                           // Largest segment-aligned position below i64::MAX.
        let seg_mask = (seg - 1) as i64;
        let aligned = i64::MAX - (i64::MAX & seg_mask) - seg as i64;
        // start at 0 → base position is `aligned` for any position in
        // [aligned, aligned+seg).
        assert_eq!(segment_file_base_position(0, aligned, term, seg), aligned);
        assert_eq!(
            segment_file_base_position(0, aligned + 123, term, seg),
            aligned
        );
        // result is always <= position and segment-aligned.
        let base = segment_file_base_position(0, aligned + 123, term, seg);
        assert!(base <= aligned + 123);
        assert_eq!(base & seg_mask, 0);
    }

    #[test]
    fn align_helpers() {
        assert_eq!(align(0, 32), 0);
        assert_eq!(align(1, 32), 32);
        assert_eq!(align(32, 32), 32);
        assert_eq!(align(33, 32), 64);
    }
}
