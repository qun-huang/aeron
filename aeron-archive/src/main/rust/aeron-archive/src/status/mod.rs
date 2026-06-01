//! Status counter helpers — port of `io.aeron.archive.status.RecordingPos`
//! and the archive system counters from `io.aeron.archive.ArchiveCounters`.

pub mod archive_counters;
pub mod recording_pos;

pub use recording_pos::{counter_label, decode_counter_label, RECORDING_POSITION_TYPE_ID};
