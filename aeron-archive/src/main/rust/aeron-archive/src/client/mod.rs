//! Port of `io.aeron.archive.client.*`.
//!
//! The client module is split into:
//! - parameter structs (`replay_params`, `replication_params`),
//! - encoders that produce control protocol bytes (`archive_proxy`),
//! - decoders that consume control protocol bytes (`control_response_poller`,
//!   `recording_*_poller`),
//! - a transport abstraction (`transport`) that lets the proxy/pollers run
//!   over either a `rusteron-client` Publication or a test fixture.
//!
//! The high-level `AeronArchive` facade (which orchestrates connect /
//! request-response / heartbeat) is intentionally not in this commit — see
//! `AERON_ARCHIVE_RUST_PORT_PLAN.md` §5 P3 for sequencing.

pub mod aeron_archive;
pub mod archive_proxy;
pub mod constants;
pub mod control_response_poller;
pub mod credentials_supplier;
pub mod recording_descriptor_poller;
pub mod recording_events_poller;
pub mod recording_signal_poller;
pub mod recording_subscription_descriptor_poller;
pub mod replay_merge;
pub mod replay_params;
pub mod replication_params;
pub mod transport;

pub use aeron_archive::{AeronArchive, AeronArchiveContext};
pub use archive_proxy::ArchiveProxy;
pub use constants::*;
pub use control_response_poller::{ControlResponseEvent, ControlResponsePoller};
pub use credentials_supplier::{
    CredentialsSupplier, NullCredentialsSupplier, StaticCredentialsSupplier,
};
pub use recording_descriptor_poller::RecordingDescriptorPoller;
pub use recording_events_poller::{RecordingEvent, RecordingEventsPoller};
pub use recording_signal_poller::RecordingSignalPoller;
pub use recording_subscription_descriptor_poller::RecordingSubscriptionDescriptorPoller;
pub use replay_merge::{ReplayMerge, ReplayMergeAction, ReplayMergeState};
pub use replay_params::ReplayParams;
pub use replication_params::ReplicationParams;
pub use transport::{ControlPublication, FragmentSource, OfferResult};
