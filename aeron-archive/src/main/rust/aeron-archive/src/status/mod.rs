//! Status counter helpers — port of `io.aeron.archive.status.RecordingPos`.

pub mod recording_pos;

pub use recording_pos::{counter_label, decode_counter_label, RECORDING_POSITION_TYPE_ID};
