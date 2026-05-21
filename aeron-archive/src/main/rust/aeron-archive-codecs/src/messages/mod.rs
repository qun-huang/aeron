//! All SBE messages for the archive control protocol (schema 101, version 13).
//!
//! Each message exposes the same shape:
//!
//! ```text
//! impl Message {
//!     pub const TEMPLATE_ID: u16;
//!     pub const BLOCK_LENGTH: u16;
//!
//!     pub fn encoded_length(&self) -> usize;
//!     pub fn encode(&self, buf: &mut [u8]) -> DecodeResult<usize>;
//!     pub fn decode(buf: Slice<'_>) -> DecodeResult<Self>;
//!     pub fn decode_body(
//!         buf: Slice<'_>,
//!         offset: usize,
//!         acting_block_length: u16,
//!         acting_version: u16,
//!     ) -> DecodeResult<Self>;
//! }
//! ```
//!
//! `encode` writes the SBE message header followed by the fixed block followed
//! by var-data fields. `decode` is its inverse, validating
//! `schema_id == SCHEMA_ID` and `template_id == TEMPLATE_ID`. `decode_body`
//! skips header validation and is used by dispatchers that have already read
//! the header.

pub mod catalog;
pub mod control;
pub mod events;
pub mod recording;
pub mod replay;
pub mod replication;
pub mod segments;
pub mod types;

pub use catalog::{
    CatalogHeader, RecordingDescriptor, RecordingDescriptorHeader, RecordingSignalEvent,
    RecordingSubscriptionDescriptor,
};
pub use control::{
    ArchiveIdRequest, AuthConnectRequest, Challenge, ChallengeResponse, CloseSessionRequest,
    ConnectRequest, ControlResponse, KeepAliveRequest, Ping,
};
pub use events::{RecordingProgress, RecordingStarted, RecordingStopped};
pub use recording::{
    ExtendRecordingRequest, ExtendRecordingRequest2, FindLastMatchingRecordingRequest,
    ListRecordingRequest, ListRecordingSubscriptionsRequest, ListRecordingsForUriRequest,
    ListRecordingsRequest, MaxRecordedPositionRequest, PurgeRecordingRequest,
    RecordingPositionRequest, StartPositionRequest, StartRecordingRequest, StartRecordingRequest2,
    StopPositionRequest, StopRecordingByIdentityRequest, StopRecordingRequest,
    StopRecordingSubscriptionRequest, TruncateRecordingRequest, UpdateChannelRequest,
};
pub use replay::{
    BoundedReplayRequest, ReplayRequest, ReplayTokenRequest, StopAllReplaysRequest,
    StopReplayRequest,
};
pub use replication::{
    ReplicateRequest, ReplicateRequest2, StopReplicationRequest, TaggedReplicateRequest,
};
pub use segments::{
    AttachSegmentsRequest, DeleteDetachedSegmentsRequest, DetachSegmentsRequest,
    MigrateSegmentsRequest, PurgeSegmentsRequest,
};
pub use types::{
    BooleanType, ControlResponseCode, RecordingSignal, RecordingState, SourceLocation,
};

use crate::buffer::{DecodeError, DecodeResult, Slice};
use crate::header::{MessageHeaderDecoder, MESSAGE_HEADER_LENGTH};

/// Validate that `buf` begins with the SBE header for `(SCHEMA_ID, template_id)`
/// and return `(acting_block_length, acting_version, body_offset)`.
pub fn validate_header(
    buf: Slice<'_>,
    expected_schema_id: u16,
    expected_template_id: u16,
) -> DecodeResult<(u16, u16, usize)> {
    let header = MessageHeaderDecoder::wrap(buf, 0);
    if header.schema_id() != expected_schema_id {
        return Err(DecodeError::Truncated {
            offset: 4,
            length: 2,
            available: header.schema_id() as usize,
        });
    }
    if header.template_id() != expected_template_id {
        return Err(DecodeError::Truncated {
            offset: 2,
            length: 2,
            available: header.template_id() as usize,
        });
    }
    Ok((
        header.block_length(),
        header.version(),
        MESSAGE_HEADER_LENGTH,
    ))
}
