//! Shared SBE enums used across the archive control protocol.
//!
//! Encoded as `int32` on the wire. Unknown values round-trip as
//! `Self::Unknown(value)` to keep forward-compatibility.

/// `ControlResponseCode` — generic response code in `ControlResponse`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ControlResponseCode {
    #[default]
    Ok,
    Error,
    RecordingUnknown,
    SubscriptionUnknown,
    Unknown(i32),
}

impl ControlResponseCode {
    pub fn value(self) -> i32 {
        match self {
            Self::Ok => 0,
            Self::Error => 1,
            Self::RecordingUnknown => 2,
            Self::SubscriptionUnknown => 3,
            Self::Unknown(v) => v,
        }
    }
}

impl From<i32> for ControlResponseCode {
    fn from(v: i32) -> Self {
        match v {
            0 => Self::Ok,
            1 => Self::Error,
            2 => Self::RecordingUnknown,
            3 => Self::SubscriptionUnknown,
            v => Self::Unknown(v),
        }
    }
}

/// `SourceLocation` — recording source location.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SourceLocation {
    #[default]
    Local,
    Remote,
    Unknown(i32),
}

impl SourceLocation {
    pub fn value(self) -> i32 {
        match self {
            Self::Local => 0,
            Self::Remote => 1,
            Self::Unknown(v) => v,
        }
    }
}

impl From<i32> for SourceLocation {
    fn from(v: i32) -> Self {
        match v {
            0 => Self::Local,
            1 => Self::Remote,
            v => Self::Unknown(v),
        }
    }
}

/// `BooleanType` — language-independent boolean.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BooleanType {
    #[default]
    False,
    True,
    Unknown(i32),
}

impl BooleanType {
    pub fn value(self) -> i32 {
        match self {
            Self::False => 0,
            Self::True => 1,
            Self::Unknown(v) => v,
        }
    }
}

impl From<i32> for BooleanType {
    fn from(v: i32) -> Self {
        match v {
            0 => Self::False,
            1 => Self::True,
            v => Self::Unknown(v),
        }
    }
}

impl From<bool> for BooleanType {
    fn from(b: bool) -> Self {
        if b {
            Self::True
        } else {
            Self::False
        }
    }
}

/// `RecordingSignal` — signal of operations affecting a recording.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RecordingSignal {
    #[default]
    Start,
    Stop,
    Extend,
    Replicate,
    Merge,
    Sync,
    Delete,
    ReplicateEnd,
    Unknown(i32),
}

impl RecordingSignal {
    pub fn value(self) -> i32 {
        match self {
            Self::Start => 0,
            Self::Stop => 1,
            Self::Extend => 2,
            Self::Replicate => 3,
            Self::Merge => 4,
            Self::Sync => 5,
            Self::Delete => 6,
            Self::ReplicateEnd => 7,
            Self::Unknown(v) => v,
        }
    }
}

impl From<i32> for RecordingSignal {
    fn from(v: i32) -> Self {
        match v {
            0 => Self::Start,
            1 => Self::Stop,
            2 => Self::Extend,
            3 => Self::Replicate,
            4 => Self::Merge,
            5 => Self::Sync,
            6 => Self::Delete,
            7 => Self::ReplicateEnd,
            v => Self::Unknown(v),
        }
    }
}

/// `RecordingState` — recording state in the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RecordingState {
    Invalid,
    #[default]
    Valid,
    /// Added in schema version 10.
    Deleted,
    Unknown(i32),
}

impl RecordingState {
    pub fn value(self) -> i32 {
        match self {
            Self::Invalid => 0,
            Self::Valid => 1,
            Self::Deleted => 2,
            Self::Unknown(v) => v,
        }
    }
}

impl From<i32> for RecordingState {
    fn from(v: i32) -> Self {
        match v {
            0 => Self::Invalid,
            1 => Self::Valid,
            2 => Self::Deleted,
            v => Self::Unknown(v),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_roundtrip() {
        for v in [0, 1, 2, 3, 99] {
            assert_eq!(ControlResponseCode::from(v).value(), v);
        }
        for v in 0..=7 {
            assert_eq!(RecordingSignal::from(v).value(), v);
        }
        assert_eq!(BooleanType::from(true).value(), 1);
        assert_eq!(BooleanType::from(false).value(), 0);
        assert_eq!(SourceLocation::from(1).value(), 1);
        for v in 0..=2 {
            assert_eq!(RecordingState::from(v).value(), v);
        }
        assert!(matches!(
            ControlResponseCode::from(99),
            ControlResponseCode::Unknown(99)
        ));
    }
}
