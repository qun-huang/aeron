//! Rust port of the Aeron archive — work in progress.
//!
//! See `AERON_ARCHIVE_RUST_PORT_PLAN.md` at the repository root for the full
//! plan, phasing, and test parity matrix.
//!
//! Currently implemented:
//! - **P0**: SBE codec scaffolding via the `aeron-archive-codecs` crate
//!   (50 control-protocol messages + mark-file header).
//! - **P1**: catalog + checksum + recording summary
//!   - `version` — `SemanticVersion` packing (matches `org.agrona.SemanticVersion`).
//!   - `error` — `ArchiveError` / `ErrorCode` (matches Java's `ArchiveException`).
//!   - `checksum` — CRC-32 IEEE and CRC-32C Castagnoli.
//!   - `recording_summary` — `RecordingSummary` POD.
//!   - `catalog::index` — `CatalogIndex`.
//!   - `catalog` — `Catalog` (mmap-backed), wire/disk format compatible with Java.
//!
//! Not yet implemented (tracked in the plan):
//! - mark file (`ArchiveMarkFile`)
//! - migrations
//! - client/* (P3)
//! - server/* (P5–P7)
//! - C ABI shim (P8)

#![deny(rust_2018_idioms)]
// Several modules wrap many-field SBE messages and FFI functions where
// the alternative (struct-of-arguments) just shifts the noise around.
#![allow(clippy::too_many_arguments)]
// FFI module-level safety contract documented in `ffi.rs` module docs.
#![allow(clippy::missing_safety_doc)]
// Test fixtures populate config via `let mut c = Default::default(); c.x = …;`
// which clippy flags as field_reassign_with_default. Style preference, not a
// real defect.
#![allow(clippy::field_reassign_with_default)]

pub use aeron_archive_codecs as codecs;

pub mod archive_tool;
pub mod catalog;
pub mod checksum;
pub mod client;
pub mod context;
pub mod error;
pub mod ffi;
pub mod idle;
pub mod mark_file;
pub mod migration;
pub mod recording_reader;
pub mod recording_summary;
pub mod recording_writer;
pub mod segment;
pub mod server;
pub mod status;
pub mod transport;
pub mod uri;
pub mod version;

pub use context::{ArchiveContext, ArchiveThreadingMode};

pub use catalog::{Catalog, CatalogIndex};
pub use checksum::Checksum;
pub use error::{ArchiveError, ArchiveResult, ErrorCode, NULL_VALUE};
pub use mark_file::ArchiveMarkFile;
pub use recording_summary::RecordingSummary;
pub use version::SEMANTIC_VERSION;
