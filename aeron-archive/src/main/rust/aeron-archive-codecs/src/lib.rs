//! SBE codecs for the Aeron archive control protocol and mark file.
//!
//! Hand-ported from `aeron-archive/src/main/resources/archive/aeron-archive-codecs.xml`
//! (schemaId 101, version 13) and `aeron-archive-mark-codecs.xml`
//! (schemaId 100, version 2). Layouts are guaranteed binary-compatible with the
//! Java implementation produced by `uk.co.real_logic.sbe.SbeTool`.
//!
//! The SBE binary format is little-endian for every primitive.

#![deny(rust_2018_idioms, unused_must_use)]
// SBE messages have many fields by design; the `too_many_arguments`
// warning isn't useful here.
#![allow(clippy::too_many_arguments)]

pub mod buffer;
pub mod header;
pub mod mark;
pub mod messages;

pub use messages::*;

pub use buffer::{DecodeError, DecodeResult, MutSlice, Slice};
pub use header::{MessageHeaderDecoder, MessageHeaderEncoder, MESSAGE_HEADER_LENGTH};

/// Schema id of the archive control protocol.
pub const SCHEMA_ID: u16 = 101;
/// Schema version of the archive control protocol.
pub const SCHEMA_VERSION: u16 = 13;

/// Schema id of the archive mark file.
pub const MARK_SCHEMA_ID: u16 = 100;
/// Schema version of the archive mark file.
pub const MARK_SCHEMA_VERSION: u16 = 2;
