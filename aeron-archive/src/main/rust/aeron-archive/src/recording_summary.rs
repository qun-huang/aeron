//! `RecordingSummary` — fixed-length summary of a recording descriptor.
//! Matches `io.aeron.archive.RecordingSummary`.

use crate::error::NULL_VALUE;

/// Summary of the fixed-length fields from a `RecordingDescriptor`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordingSummary {
    pub recording_id: i64,
    pub start_position: i64,
    /// `NULL_VALUE` if the recording is still active.
    pub stop_position: i64,
    pub initial_term_id: i32,
    pub segment_file_length: i32,
    pub term_buffer_length: i32,
    pub mtu_length: i32,
    pub session_id: i32,
    pub stream_id: i32,
}

impl Default for RecordingSummary {
    fn default() -> Self {
        Self {
            recording_id: NULL_VALUE,
            start_position: NULL_VALUE,
            stop_position: NULL_VALUE,
            initial_term_id: 0,
            segment_file_length: 0,
            term_buffer_length: 0,
            mtu_length: 0,
            session_id: 0,
            stream_id: 0,
        }
    }
}

impl RecordingSummary {
    pub fn new() -> Self {
        Self::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_null_values() {
        let s = RecordingSummary::new();
        assert_eq!(s.recording_id, NULL_VALUE);
        assert_eq!(s.stop_position, NULL_VALUE);
    }
}
