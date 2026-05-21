//! `ArchiveError` — Rust counterpart of Java's `io.aeron.archive.client.ArchiveException`.
//!
//! Error codes match the Java constants exactly so they can be carried over
//! the wire in `ControlResponse.relevantId` without translation.

use thiserror::Error;

/// Sentinel value representing `Aeron.NULL_VALUE`.
pub const NULL_VALUE: i64 = -1;

/// Numeric error codes as defined in `ArchiveException`. `pub` so callers
/// can match on them (e.g. when they receive a control response).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    Generic = 0,
    ActiveListing = 1,
    ActiveRecording = 2,
    ActiveSubscription = 3,
    UnknownSubscription = 4,
    UnknownRecording = 5,
    UnknownReplay = 6,
    MaxReplays = 7,
    MaxRecordings = 8,
    InvalidExtension = 9,
    AuthenticationRejected = 10,
    StorageSpace = 11,
    UnknownReplication = 12,
    UnauthorisedAction = 13,
    ReplicationConnectionFailure = 14,
    EmptyRecording = 15,
    InvalidPosition = 16,
}

impl ErrorCode {
    pub fn from_int(value: i32) -> Self {
        match value {
            0 => Self::Generic,
            1 => Self::ActiveListing,
            2 => Self::ActiveRecording,
            3 => Self::ActiveSubscription,
            4 => Self::UnknownSubscription,
            5 => Self::UnknownRecording,
            6 => Self::UnknownReplay,
            7 => Self::MaxReplays,
            8 => Self::MaxRecordings,
            9 => Self::InvalidExtension,
            10 => Self::AuthenticationRejected,
            11 => Self::StorageSpace,
            12 => Self::UnknownReplication,
            13 => Self::UnauthorisedAction,
            14 => Self::ReplicationConnectionFailure,
            15 => Self::EmptyRecording,
            16 => Self::InvalidPosition,
            _ => Self::Generic,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Generic => "GENERIC",
            Self::ActiveListing => "ACTIVE_LISTING",
            Self::ActiveRecording => "ACTIVE_RECORDING",
            Self::ActiveSubscription => "ACTIVE_SUBSCRIPTION",
            Self::UnknownSubscription => "UNKNOWN_SUBSCRIPTION",
            Self::UnknownRecording => "UNKNOWN_RECORDING",
            Self::UnknownReplay => "UNKNOWN_REPLAY",
            Self::MaxReplays => "MAX_REPLAYS",
            Self::MaxRecordings => "MAX_RECORDINGS",
            Self::InvalidExtension => "INVALID_EXTENSION",
            Self::AuthenticationRejected => "AUTHENTICATION_REJECTED",
            Self::StorageSpace => "STORAGE_SPACE",
            Self::UnknownReplication => "UNKNOWN_REPLICATION",
            Self::UnauthorisedAction => "UNAUTHORISED_ACTION",
            Self::ReplicationConnectionFailure => "REPLICATION_CONNECTION_FAILURE",
            Self::EmptyRecording => "EMPTY_RECORDING",
            Self::InvalidPosition => "INVALID_POSITION",
        }
    }
}

/// All errors produced by `aeron-archive`. Maps onto Java's
/// `ArchiveException` and friends.
#[derive(Debug, Error)]
pub enum ArchiveError {
    #[error("{message}")]
    Archive {
        message: String,
        code: ErrorCode,
        correlation_id: i64,
    },

    #[error("incompatible catalog file version {actual} (archive software is {expected})")]
    IncompatibleVersion { expected: String, actual: String },

    #[error("invalid catalog capacity provided: expected value >= {min}, got {got}")]
    InvalidCatalogCapacity { min: i64, got: i64 },

    #[error("recordingId {recording_id} is less than or equal to the last recordingId {last}")]
    NonMonotonicRecordingId { recording_id: i64, last: i64 },

    #[error("invalid recordingId or offset; cannot be negative ({name}={value})")]
    NegativeValue { name: &'static str, value: i64 },

    #[error("invalid filename format: {name}")]
    InvalidFilenameFormat { name: String },

    #[error("no position encoded in the segment file: {name}")]
    NoPositionInFilename { name: String },

    #[error("negative position encoded in the file name: {name}")]
    NegativePositionInFilename { name: String },

    #[error("catalog is full, max capacity reached: {capacity}")]
    CatalogFull { capacity: i64 },

    #[error(
        "recording is too big: total recording length is {needed} bytes, available space is {available} bytes"
    )]
    RecordingTooBig { needed: i64, available: i64 },

    #[error("decoding error: {0}")]
    Decode(String),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("ascii parse error: invalid digit in {input:?}")]
    InvalidAsciiNumber { input: String },
}

impl ArchiveError {
    pub fn generic<S: Into<String>>(msg: S) -> Self {
        Self::Archive {
            message: msg.into(),
            code: ErrorCode::Generic,
            correlation_id: NULL_VALUE,
        }
    }

    pub fn unknown_recording(recording_id: i64) -> Self {
        Self::Archive {
            message: format!("unknown recording id: {}", recording_id),
            code: ErrorCode::UnknownRecording,
            correlation_id: NULL_VALUE,
        }
    }

    pub fn coded<S: Into<String>>(msg: S, code: ErrorCode) -> Self {
        Self::Archive {
            message: msg.into(),
            code,
            correlation_id: NULL_VALUE,
        }
    }

    pub fn coded_with_correlation<S: Into<String>>(
        msg: S,
        code: ErrorCode,
        correlation_id: i64,
    ) -> Self {
        Self::Archive {
            message: msg.into(),
            code,
            correlation_id,
        }
    }
}

impl From<aeron_archive_codecs::buffer::DecodeError> for ArchiveError {
    fn from(value: aeron_archive_codecs::buffer::DecodeError) -> Self {
        Self::Decode(value.to_string())
    }
}

pub type ArchiveResult<T> = Result<T, ArchiveError>;

/// Parse a positive `i64` from an ASCII byte slice (matching
/// `org.agrona.AsciiEncoding.parseLongAscii`). Used by segment file name
/// parsing.
pub fn parse_long_ascii(name: &str, offset: usize, length: usize) -> ArchiveResult<i64> {
    if offset + length > name.len() {
        return Err(ArchiveError::InvalidAsciiNumber {
            input: name.to_string(),
        });
    }
    let slice = &name[offset..offset + length];
    slice
        .parse::<i64>()
        .map_err(|_| ArchiveError::InvalidAsciiNumber {
            input: slice.to_string(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_code_roundtrip() {
        for v in 0..=16 {
            let c = ErrorCode::from_int(v);
            assert!(!c.as_str().is_empty());
        }
        assert_eq!(ErrorCode::from_int(99), ErrorCode::Generic);
    }

    #[test]
    fn parse_long_ascii_works() {
        assert_eq!(parse_long_ascii("123", 0, 3).unwrap(), 123);
        assert_eq!(parse_long_ascii("100-456.rec", 4, 3).unwrap(), 456);
        assert!(parse_long_ascii("notanum", 0, 7).is_err());
    }
}
