//! Server-side port of `io.aeron.archive.*` (excluding the client subpackage).
//!
//! The archive server is built on top of three abstractions defined here:
//! - [`session::Session`] — a stepwise FSM driven by `do_work()`.
//! - [`session::SessionWorker`] — runs a list of `Session` instances on a
//!   single thread, calling `do_work` each duty cycle.
//! - [`image::ImageBlockSource`] — a polled, block-oriented byte source. In
//!   production this wraps an Aeron `Image::block_poll`; tests use the
//!   in-memory fakes in this module.
//!
//! The state machines in `recording_session` and `replay_session` mirror the
//! Java state machines verbatim — `INIT → RECORDING → INACTIVE → STOPPED`
//! for recording, and `INIT → REPLAY → INACTIVE` for replay — but their
//! transport interactions go through traits so they can be unit-tested
//! without an Aeron driver.

pub mod archive_conductor;
pub mod auth_registry;
pub mod authentication;
pub mod authorisation;
pub mod control_response_proxy;
pub mod control_session;
pub mod control_session_adapter;
pub mod counter;
pub mod delete_segments_session;
pub mod image;
pub mod list_recording_subscriptions_session;
pub mod list_recordings_session;
pub mod publication;
pub mod recording_events_proxy;
pub mod recording_session;
pub mod replay_session;
pub mod replication_session;
pub mod server_runtime;
pub mod session;
pub mod update_channel_session;

pub use archive_conductor::ArchiveConductor;
pub use auth_registry::{has_authenticator, instantiate_authenticator, register_authenticator};
pub use authentication::{
    AuthDecision, Authenticator as ServerAuthenticator,
    NullAuthenticator as ServerNullAuthenticator, SampleAuthenticator,
};
pub use authorisation::{AllowAll, AuthorisationService, DenyAll};
pub use control_response_proxy::ControlResponseProxy;
pub use control_session::{
    AuthResult, Authenticator, ControlSession, ControlSessionState, NullAuthenticator,
};
pub use control_session_adapter::{ControlRequest, ControlSessionAdapter};
pub use counter::Counter;
pub use delete_segments_session::{delete_detached_segments, DeleteSegmentsSession};
pub use image::{BlockHandlerFn, ImageBlockSource, MockImage};
pub use list_recording_subscriptions_session::{
    ListRecordingSubscriptionsSession, RecordingSubscription,
};
pub use list_recordings_session::{
    ListRecordingByIdSession, ListRecordingsForUriSession, ListRecordingsSession, OneShotRunner,
};
pub use publication::{
    DispatchRecordingEventsPublication, MockPublication, RecordingEventsPublication,
};
pub use recording_events_proxy::RecordingEventsProxy;
pub use recording_session::{RecordingSession, RecordingSessionState};
pub use replay_session::{CaptureSink, ReplaySession, ReplaySessionState};
pub use replication_session::{ReplicationAction, ReplicationSession, ReplicationSessionState};
pub use session::{Session, SessionWorker};
pub use update_channel_session::update_channel;
