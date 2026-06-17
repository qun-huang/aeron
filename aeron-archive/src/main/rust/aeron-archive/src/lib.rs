//! Rust port of the Aeron archive.
//!
//! Feature-complete against the audited P0/P1/P2 issue list (see
//! `aeron-open-issues.md`): wire/disk formats are byte-for-byte
//! compatible with the Java archive, and the server has been driven
//! end-to-end by the canonical Java `ArchiveTool`, a Java
//! `AeronArchive` client, and a real Java cluster
//! (`ConsensusModule` + `ClusteredServiceContainer`). Hardening work
//! that remains before a true production sign-off (at-scale soak,
//! wire-decoder fuzzing, wiring the C/C++ gtest suites, re-enabling CI)
//! is tracked in `STATUS.md`. See `AERON_ARCHIVE_RUST_PORT_PLAN.md` for
//! the full plan and test-parity matrix.
//!
//! Subsystems:
//! - `codecs` (re-export of `aeron-archive-codecs`) — SBE control
//!   protocol + mark-file header.
//! - `version` / `error` — `SemanticVersion`, `ArchiveError` /
//!   `ErrorCode` (matches Java's `ArchiveException` codes 0–16).
//! - `checksum` — CRC-32 IEEE and CRC-32C Castagnoli.
//! - `catalog` / `recording_summary` — mmap-backed catalog,
//!   wire/disk-format compatible with Java.
//! - `mark_file` — `ArchiveMarkFile` (read by the Java mark-file reader
//!   and `aeron-archive-tool`).
//! - `recording_writer` / `recording_reader` / `segment` — the
//!   record/replay data plane.
//! - `uri` — `ChannelUri` parser (parity with `io.aeron.ChannelUri`).
//! - `status` — CnC status counters (`RecordingPos` + the archive
//!   system/timing counters `aeron-stat` reads).
//! - `client` — `AeronArchive` facade, `ArchiveProxy`, pollers,
//!   `CredentialsSupplier`.
//! - `server` — the archive runtime: conductor, recorder, replayer,
//!   replication FSM, authenticator/authorisation, control-session
//!   adapter.
//! - `transport` — `rusteron-client`-backed publication/subscription
//!   adapters (feature `rusteron-transport`).
//! - `ffi` — C ABI shim.
//! - `migration` — catalog version migrations.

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
