//! Constants matching `io.aeron.archive.client.AeronArchive`.

use crate::error::NULL_VALUE;

/// Null position sentinel.
pub const NULL_POSITION: i64 = NULL_VALUE;
/// Null timestamp sentinel.
pub const NULL_TIMESTAMP: i64 = NULL_VALUE;
/// Null length sentinel.
pub const NULL_LENGTH: i64 = NULL_VALUE;

/// Replay length value for "replay everything and follow live".
pub const REPLAY_ALL_AND_FOLLOW: i64 = -1;
/// Replay length value for "replay up to current limit and stop".
pub const REPLAY_ALL_AND_STOP: i64 = -2;
