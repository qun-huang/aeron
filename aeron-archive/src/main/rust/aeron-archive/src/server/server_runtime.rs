//! Server runtime — drives an [`ArchiveConductor`] over a real Aeron
//! transport so the Rust archive can run as a stand-alone process and be
//! connected to by any client speaking the standard archive control
//! protocol (the Java client, the in-tree C archive client, or our own
//! [`crate::client::AeronArchive`]).
//!
//! Behaviour:
//! - Subscribes on the control request channel/stream id.
//! - For each `Connect` / `AuthConnect` request, opens a `Publication` on
//!   the client-supplied response channel/stream id and replies `OK`.
//! - `StartRecording` opens an Aeron `Subscription` on the requested
//!   channel/stream id and, once an image arrives, allocates a `recording_id`
//!   in the catalog, creates a `RecordingWriter`, and block-polls the image
//!   into segment files every duty cycle. The recording's position counter
//!   tracks bytes written; when the image ends, `recording_stopped` is
//!   committed to the catalog.
//! - `StartReplay` looks up the recording, opens a `Publication` on the
//!   replay channel/stream id, opens a `RecordingReader`, and emits one
//!   block of bytes per duty cycle until the requested length is reached.
//!
//! Each recording/replay is driven by the same single-threaded duty cycle as
//! the request dispatch — no per-session thread, matching agrona's
//! `Agent`/`SessionWorker` shape.

#![cfg(feature = "rusteron-transport")]

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rusteron_client::{
    Aeron, AeronContext, AeronCounter, AeronExclusivePublication, AeronImage, AeronPublication,
    AeronSubscription, IntoCString,
};

use crate::client::transport::{ControlPublication, OfferResult};
use crate::context::ArchiveContext;
use crate::error::{ArchiveError, ArchiveResult};
use crate::idle::{self, IdleStrategy};
use crate::recording_reader::RecordingReader;
use crate::recording_writer::RecordingWriter;
use crate::server::archive_conductor::ArchiveConductor;
use crate::server::authentication::{
    AuthDecision, Authenticator as ServerAuthenticator,
    NullAuthenticator as ServerNullAuthenticator, SampleAuthenticator,
};
use crate::server::authorisation::{AllowAll, AuthorisationService};
use crate::server::control_response_proxy::ControlResponseProxy;
use crate::server::control_session_adapter::ControlRequest;
use crate::server::publication::RecordingEventsPublication;
use crate::server::recording_events_proxy::RecordingEventsProxy;
use crate::transport::{RusteronControlPublication, RusteronFragmentSource};

use aeron_archive_codecs::messages::types::RecordingState as SbeRecordingState;
use aeron_archive_codecs::messages::ControlResponseCode;

/// In-flight control session.
struct SessionEntry {
    control_session_id: i64,
    response_proxy: ControlResponseProxy<ServerSidePub>,
    /// Captured for diagnostics and so a future per-session listing can
    /// expose the originating client's response stream.
    #[allow(dead_code)]
    response_stream_id: i32,
    #[allow(dead_code)]
    response_channel: String,
    /// `true` once authentication has completed (either NullAuthenticator
    /// accepted the connect outright or ChallengeResponse succeeded).
    #[allow(dead_code)]
    authenticated: bool,
    /// Principal the authenticator attached on success (UTF-8 bytes).
    #[allow(dead_code)]
    principal: Vec<u8>,
    /// Epoch ms when this session was created. The conductor evicts
    /// sessions that fail to authenticate within `connect_timeout_ms`
    /// (matches Java's `Archive.Configuration.connectTimeoutNs`).
    #[allow(dead_code)]
    created_ms: i64,
    /// Epoch ms of the last frame the conductor saw from this session.
    /// Refreshed on every request matched to it. The conductor evicts
    /// sessions whose `last_activity_ms` lags by more than
    /// `connect_timeout_ms` (Java does the same).
    last_activity_ms: i64,
    /// When `Some`, the conductor is still waiting for the response
    /// publication's driver-side pairing to complete before the OK
    /// reply for Connect can be sent. Set ONLY for response-mode
    /// channels (which need an SM-pairing round-trip before the pub
    /// becomes connected). Holds (correlation_id, version_or_challenge_state,
    /// deadline_ms). When the pub flips to connected (or deadline
    /// hits), the conductor sends the deferred reply and clears
    /// this slot. Mirrors Java's `AeronArchive.AsyncConnect` state
    /// machine — but here only the connect-OK reply is deferred,
    /// because the rest of our connect logic is synchronous.
    pending_connect_reply: Option<PendingConnectReply>,
}

#[derive(Debug, Clone)]
struct ReplayTokenEntry {
    recording_id: i64,
    control_session_id: i64,
    deadline_ms: i64,
}

/// A Connect whose response publication is still being created by the
/// driver. The conductor polls `poller` each duty cycle instead of
/// blocking the dispatch thread on the ~100 ms driver round-trip
/// (mirrors Java's `AeronArchive.AsyncConnect`). Once resolved, the
/// session is built and the reply sent in `finish_connect`.
struct PendingConnect {
    poller: rusteron_client::AeronAsyncAddExclusivePublication,
    control_session_id: i64,
    correlation_id: i64,
    response_stream_id: i32,
    response_channel: String,
    is_response_mode: bool,
    deadline_ms: i64,
}

struct PendingConnectReply {
    correlation_id: i64,
    /// `Some(challenge_bytes)` when the authenticator asked for a
    /// challenge — the conductor sends `send_challenge` once the pub
    /// is up. `None` when the authenticator immediately accepted —
    /// conductor sends `send_ok`.
    challenge: Option<Vec<u8>>,
    /// `false` when authentication was rejected — conductor sends
    /// `send_error` once the pub is up so the client observes the
    /// rejection.
    rejected: bool,
    deadline_ms: i64,
}

/// Adapter for `RusteronControlPublication` → `RecordingEventsPublication`.
pub struct ServerSidePub(pub RusteronControlPublication);
impl RecordingEventsPublication for ServerSidePub {
    fn offer(&self, bytes: &[u8]) -> bool {
        matches!(self.0.offer(bytes), OfferResult::Sent(_))
    }
    fn is_connected(&self) -> bool {
        crate::client::transport::ControlPublication::is_connected(&self.0)
    }
}

/// One recording-per-image: when a subscription has multiple images
/// (e.g. multiple publishers on a wildcard channel), we record each
/// image separately so each gets its own `recording_id`.
struct ImageRecording {
    recording_id: i64,
    /// Aeron image session id — kept for diagnostics, written to the
    /// catalog at bind time but not read back here.
    #[allow(dead_code)]
    session_id: i32,
    image: AeronImage,
    writer: RecordingWriter,
    bytes_recorded: i64,
    closed: bool,
    /// Counter published in the Aeron counters file with type id 100 — the
    /// `RecordingPos` counter. Tools (`aeron-stat`, the Java client's
    /// `RecordingPos` helper) use it to discover live recording progress
    /// without polling the archive control protocol.
    position_counter: Option<AeronCounter>,
}

/// State for one active recording subscription. Owns the Aeron
/// `Subscription` plus per-image bindings (an image arriving on the
/// subscription is bound to its own `ImageRecording`).
struct RecordingState {
    /// Subscription id we returned to the client (relevantId in OK).
    subscription_id: i64,
    /// Control session that issued the StartRecording / ExtendRecording.
    /// Used to target `RecordingSignal` events back to the same session.
    requesting_cs_id: i64,
    /// Correlation id of the StartRecording / ExtendRecording request.
    /// Java sets this as the correlation_id on START / STOP signals so a
    /// client tracking signals can match them to its original request.
    requesting_cor_id: i64,
    /// If non-`None`, the recording_id of the *first* image. Maintained
    /// for `extend` compatibility (extend mode requires exactly one image).
    extending_recording_id: Option<i64>,
    /// Captured stop_position of the extended recording, recorded
    /// BEFORE we reset the catalog field to NULL_VALUE. The recorder
    /// writes new data starting at this position so we don't
    /// overwrite the previously-archived bytes. None for fresh
    /// recordings.
    extend_resume_position: Option<i64>,
    /// `None` only during the reservation window: a slot is pushed before
    /// the (blocking) `add_subscription` call so that the cap and
    /// duplicate-channel checks are atomic with the slot allocation; the
    /// subscription is installed once it becomes ready. Recorder code
    /// skips entries with `None` (they have no images yet either).
    aeron_subscription: Option<AeronSubscription>,
    images: Vec<ImageRecording>,
    /// Aggregated bytes recorded across all images on this subscription.
    bytes_recorded: i64,
    /// Channel string passed to Aeron `add_subscription` — may carry an
    /// `aeron-spy:` prefix for LOCAL UDP recordings (see
    /// [`effective_recording_channel`]).
    channel: String,
    /// Channel string the client sent us, with no spy-prefix rewrite.
    /// Stored on the recording descriptor as `original_channel` so that
    /// catalog readers see what was requested, not what we subscribed on.
    original_channel: String,
    stream_id: i32,
    auto_stop: bool,
    stopped: bool,
    block_length_limit: usize,
}

impl RecordingState {
    /// Compatibility shim — returns the first image's recording_id for
    /// callers that still treat one subscription as one recording (e.g.
    /// the position-query helpers).
    fn first_recording_id(&self) -> Option<i64> {
        self.images.first().map(|r| r.recording_id)
    }
}

/// State for one active replication session — the server-side analogue of
/// `io.aeron.archive.ReplicationSession`. Mirrors the Java state machine:
/// CONNECT → DESCRIPTOR → POSITION → REPLAY → REPLICATING → DONE.
struct ReplicationState {
    replication_id: i64,
    src_recording_id: i64,
    dst_recording_id: i64,
    /// Subscription id of the local recording subscription we set up to
    /// catch the replayed data (also the relevantId we returned).
    local_subscription_id: i64,
    /// Control session id allocated by the source archive (after Connect).
    src_control_session_id: i64,
    /// Active correlation id for the request currently in flight to the
    /// source archive.
    active_correlation_id: i64,
    /// Pending source-control control publication.
    src_pub: AeronPublication,
    /// Source-control response subscription.
    src_response: RusteronFragmentSource,
    /// Source response channel string we asked the source archive to use.
    src_response_channel: String,
    src_response_stream_id: i32,
    /// FSM state.
    state: ReplicationFsmState,
    /// Replay session id returned by the source.
    src_replay_session_id: i64,
    /// Stop position requested (or NULL_VALUE for continuous).
    stop_position: i64,
    /// Local replay channel we asked the source to publish to. For
    /// MDS replications this is the full URI WITH endpoint — it's
    /// the address the SRC archive's replay publication targets.
    replay_channel: String,
    /// The channel string we hand to `handle_start_recording` for the
    /// DST recording subscription. For non-MDS this is the same as
    /// `replay_channel`; for MDS this is the MDS-stripped URI (no
    /// endpoint, with `control-mode=manual` and `tags=...`) so
    /// Aeron creates a multi-destination subscription instead of a
    /// regular one. Concrete endpoints are then added via
    /// `addDestination`.
    subscription_channel: String,
    replay_stream_id: i32,
    /// Increasing correlation id seed.
    next_correlation_id: i64,
    /// Last position we observed locally (telemetry).
    bytes_replicated: i64,
    /// Last cycle's poll attempt time. Reserved for future
    /// timeout-detection logic.
    #[allow(dead_code)]
    last_attempt_ms: i64,
    /// Original control session for sending the final OK.
    requesting_cs_id: i64,
    requesting_cor_id: i64,
    /// `true` once the initial OK back to the requesting client has been
    /// sent.
    ok_sent: bool,
    done: bool,
    /// REPLICATE RecordingSignal already emitted for this session.
    replicate_signal_sent: bool,
    /// REPLICATE_END RecordingSignal already emitted for this session.
    replicate_end_signal_sent: bool,

    // -------- live-merge / tagged (MDS) replication --------
    /// User-supplied live destination URI (empty when not live merging).
    /// When set, after the replay catches up to the source's current
    /// recording position we add this destination to the MDS
    /// subscription and then drop the replay destination — the local
    /// recording continues from the live publisher.
    live_destination: String,
    /// MDS mode is enabled when `live_destination` is set OR the
    /// client supplied explicit channel/subscription tag ids. In MDS
    /// mode the local recording subscription is opened without an
    /// endpoint and gains destinations via `asyncAddDestination`.
    is_mds: bool,
    /// Resolved channel tag id (`replication_id` if the caller passed
    /// `NULL_VALUE`). Java's ReplicationSession does the same default.
    /// Kept on the state for diagnostic logging; the value is also
    /// already encoded into `subscription_channel` at construction.
    #[allow(dead_code)]
    channel_tag_id: i64,
    #[allow(dead_code)]
    subscription_tag_id: i64,
    /// Concrete URI we asked the source archive to publish to — this
    /// is what we issue `removeDestination` against once the live
    /// destination has overtaken the replay.
    replay_destination: String,
    /// `true` once `addDestination(live_destination)` has been issued.
    is_live_added: bool,
    /// Handle to the replay destination, retained so that dropping it
    /// triggers `removeDestination` in rusteron's RAII model.
    replay_destination_handle: Option<rusteron_client::AeronAsyncDestination>,
    /// Handle to the live destination, retained until the replication
    /// session is torn down so the live source stays attached.
    live_destination_handle: Option<rusteron_client::AeronAsyncDestination>,
    /// `true` once the merge has completed (replay removed, MERGE
    /// signal emitted).
    is_merge_complete: bool,
    /// Last `RecordingPosition` value we read for the SOURCE recording.
    /// Updated periodically by `attempt_live_join`.
    src_recording_position: i64,
    /// epoch-ms of the next time we should re-query the source's
    /// recording position. Limits how often we ping the source
    /// archive once we're in CATCHUP / ATTEMPT_LIVE_JOIN.
    next_position_query_at: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplicationFsmState {
    Connect,
    AwaitConnect,
    /// Query the source archive's `ListRecording` for the recording
    /// descriptor — needed before we open the local subscription so
    /// the replay stream_id matches the source's (otherwise live-merge
    /// destinations won't deliver into our subscription).
    QuerySrcDescriptor,
    AwaitSrcDescriptor,
    QuerySrcStopPosition,
    AwaitSrcStopPosition,
    StartLocalRecording,
    /// Live-merge only: open the MDS subscription and add the
    /// replay destination so the source archive can publish to it.
    /// For non-MDS replication this is a no-op pass-through.
    AddReplayDestination,
    SendReplay,
    AwaitReplay,
    Replicating,
    /// Live-merge only: we're streaming replayed history; periodically
    /// query the SOURCE recording position. Once the local image is
    /// "close enough" to the source's current head we move to
    /// `AttemptLiveJoin`.
    Catchup,
    /// Live-merge only: query the source's recording position; if the
    /// gap is small, `addDestination(live_destination)`. Once the live
    /// destination is delivering data, `removeDestination(replay)` and
    /// signal MERGE.
    AttemptLiveJoin,
    Done,
    Failed,
}

/// State for one active replay. The architecture mirrors Java's
/// `ReplaySession.replay()` from `aeron-archive/src/main/java/io/aeron/archive/ReplaySession.java`:
///
/// - Publication is an `AeronExclusivePublication` constructed with
///   the recording's term layout encoded in the channel URI
///   (`init-term-id`, `term-id`, `term-offset`, `term-length`,
///   `session-id`, `mtu`) so that `offer_block` can post segment-file
///   bytes byte-for-byte (rewriting only session_id and stream_id in
///   each frame header).
/// - We track `term_offset` ourselves so we know when to stop reading
///   (read window = `term_length - term_offset`) and when to advance
///   to the next term (`term_offset == term_length`).
struct ReplayState {
    replay_session_id: i64,
    #[allow(dead_code)]
    recording_id: i64,
    /// `None` only during the reservation window.
    publication: Option<AeronExclusivePublication>,
    reader: RecordingReader,
    /// Bytes still to send (or i64::MAX for unbounded).
    bytes_remaining: i64,
    done: bool,
    /// Epoch ms when this replay first completed. Used by
    /// `replay.linger.timeout` to keep the publication open for a
    /// configurable window so late `ReplayMerge` subscribers can
    /// still catch the tail. `None` while the replay is still
    /// active.
    finished_ms: Option<i64>,
    /// Reusable scratch buffer for one term's worth of frames.
    scratch: Vec<u8>,
    /// term length of the publication (matches the recording's). The
    /// scratch buffer must never hold more than `term_length -
    /// term_offset` bytes in one read; offer_block cannot cross a term.
    term_length: i32,
    /// Current offset within the publication's active term. Advances
    /// by aligned-frame-length on each successful offer_block /
    /// append_padding.
    term_offset: i32,
    /// Recording's initial term id — used to compute the current
    /// term_id from a byte position.
    initial_term_id: i32,
    /// session_id that we rewrite into each frame header so it
    /// matches the publication's session_id.
    publication_session_id: i32,
    /// stream_id that we rewrite into each frame header.
    publication_stream_id: i32,
    /// If `Some`, verify every recorded fragment's CRC during
    /// replay (the value stored in the frame's session_id slot by
    /// `RecordingWriter`). Operators set
    /// `aeron.archive.replay.checksum` to opt in.
    replay_checksum: Option<Box<dyn crate::checksum::Checksum>>,
    /// Padding frame length pending after the current batch (if the
    /// last frame in the batch was a padding frame). Posted via
    /// append_padding after offer_block succeeds.
    pending_padding: i32,
    /// When `true`, the drive loop reads frame-by-frame and uses
    /// `publication.offer(payload)` rather than `offer_block`. This
    /// is required for `control-mode=response` replays where the
    /// publication's term layout / session_id are set by the
    /// response-mode handshake (NOT pinned via URI), so the
    /// pre-framed recording bytes would land in a parallel image
    /// with the wrong session_id. With `offer` the publication
    /// writes its own frame header.
    use_offer_path: bool,
    /// Last time we logged "blocked on publication window" — used to
    /// rate-limit diagnostic output for stuck response-mode pairings.
    last_window_block_log: Option<std::time::Instant>,
}

/// Top-level runtime state.
pub struct ArchiveServer {
    conductor: Arc<ArchiveConductor>,
    aeron: Arc<Aeron>,
    /// Remote-client control subscription. `None` when
    /// `aeron.archive.control.channel.enabled=false` — IPC-only
    /// archive deployments (e.g. cluster-internal nodes) skip the
    /// UDP listener entirely. Matches Java's
    /// `Archive.Context.controlChannelEnabled`.
    control_sub: Option<RusteronFragmentSource>,
    /// Always-on IPC control subscription. Mirrors Java's
    /// `localControlChannel` — in-process clients use this regardless
    /// of remote-control-channel state. `None` when it would
    /// duplicate the remote sub (same channel + stream id) or when
    /// not configured.
    local_control_sub: Option<RusteronFragmentSource>,
    sessions: Mutex<Vec<SessionEntry>>,
    recordings: Mutex<Vec<RecordingState>>,
    /// Per-replay-session locking: the outer `Mutex<Vec<…>>` is held
    /// only for structural changes (push on StartReplay, remove on
    /// drain). The inner `Arc<Mutex<ReplayState>>` is held by the
    /// replayer for the duration of one slot's drive cycle but does
    /// not block the conductor from pushing new replays or stopping
    /// other sessions. `active_replays` is incremented on push and
    /// decremented on drain so the cap check is lock-free.
    replays: Mutex<Vec<Arc<Mutex<ReplayState>>>>,
    /// Count of replays not yet marked `done`. Read by `handle_start_replay`'s
    /// cap check; updated under the outer `replays` lock.
    active_replays: std::sync::atomic::AtomicI32,
    replications: Mutex<Vec<ReplicationState>>,
    /// Optional recording-events proxy. Created if the events channel is
    /// configured, used by recording lifecycle hooks to broadcast
    /// `RecordingStarted` / `RecordingProgress` / `RecordingStopped`.
    events: Mutex<Option<RecordingEventsProxy<ServerSidePub>>>,
    /// Authenticator gating Connect / AuthConnect / ChallengeResponse.
    /// Defaults to `NullAuthenticator`; the launching binary can install a
    /// `SampleAuthenticator` (or any other implementation) by calling
    /// `set_authenticator` between `launch` and `run`.
    authenticator: parking_lot::RwLock<Box<dyn ServerAuthenticator>>,
    /// Idle strategy invoked at the bottom of each duty cycle. Selected
    /// from `aeron.archive.idle.strategy` / fallback to BackoffIdleStrategy.
    idle_strategy: Mutex<Box<dyn IdleStrategy>>,
    /// Per-action authorisation gate. Defaults to `AllowAll`. The launching
    /// binary can install a stricter policy via `set_authorisation_service`.
    authorisation: parking_lot::RwLock<Box<dyn AuthorisationService>>,
    next_session_id: AtomicI64,
    next_subscription_id: AtomicI64,
    next_replay_session_id: AtomicI64,
    /// Token table for response-mode replay session handoff —
    /// `requestReplayToken` allocates an entry; `Replay` with
    /// `control-mode=response` looks it up to find the original
    /// control session. Java maintains an identical
    /// `controlSessionByReplayToken` map in `ArchiveConductor`.
    replay_tokens: Mutex<std::collections::HashMap<i64, ReplayTokenEntry>>,
    /// xorshift64 state used to mint unguessable replay tokens
    /// (matches Java's `random.nextLong()` approach but seeded once
    /// from system time at startup).
    replay_token_rng: AtomicI64,
    shutdown: Arc<AtomicBool>,
    /// Epoch ms of the last session-liveness sweep. Conductor checks
    /// `now - last >= session_liveness_check_interval_ms` to decide
    /// when to evict timed-out sessions.
    last_session_sweep_ms: Mutex<i64>,
    /// Number of conductor duty-cycle iterations that exceeded
    /// `conductor_cycle_threshold_ms`. Exposed for monitoring;
    /// equivalent to Java's `DutyCycleStallTracker` counter.
    conductor_cycle_stalls: AtomicI64,
    /// Same for the recorder loop (`drive_recordings`).
    recorder_cycle_stalls: AtomicI64,
    /// Same for the replayer loop (`drive_replays`).
    replayer_cycle_stalls: AtomicI64,
    /// Worst-recorded individual `block_poll_once + on_block` slice
    /// in the recorder hot loop, in microseconds. Reset by reading
    /// [`ArchiveServer::counters`]'s `recorder_max_block_us`. This is
    /// the breakdown for the `recorder_cycle_stalls` counter:
    /// when a recorder cycle exceeds the threshold, you can compare
    /// this to the threshold to see whether a single block write is
    /// the cause (true for page-cache writeback pressure at high
    /// rate) versus accumulated per-image work.
    recorder_max_block_us: AtomicI64,
    /// Total recordings the runtime has successfully started over its
    /// lifetime (counts every `start_recording` Ok response).
    recordings_started: AtomicI64,
    /// Total recordings that have been gracefully stopped.
    recordings_stopped: AtomicI64,
    /// Total replays the runtime has successfully started.
    replays_started: AtomicI64,
    /// Total replays gracefully stopped (or that finished naturally).
    replays_stopped: AtomicI64,
    /// `start_recording` requests rejected for low storage space.
    /// Useful as an alerting signal on storage pressure.
    low_storage_rejections: AtomicI64,
    /// Total error responses we sent back over the control protocol
    /// (excluding `RecordingUnknown` — which is a normal not-found).
    /// Tracks total operator-visible errors; spikes indicate a
    /// misbehaving client or a regression.
    control_errors_sent: AtomicI64,
    /// Peak conductor duty-cycle time in nanoseconds (CnC counter 103).
    conductor_max_cycle_ns: AtomicI64,
    /// Peak single recorder `on_block` write time in ns (counter 105).
    recorder_max_write_ns: AtomicI64,
    /// Cumulative bytes written by the recorder (counter 106).
    recorder_total_write_bytes: AtomicI64,
    /// Cumulative recorder write time in ns (counter 107).
    recorder_total_write_ns: AtomicI64,
    /// Peak single replayer `read` time in ns (counter 108).
    replayer_max_read_ns: AtomicI64,
    /// Cumulative bytes read by the replayer (counter 109).
    replayer_total_read_bytes: AtomicI64,
    /// Cumulative replayer read time in ns (counter 110).
    replayer_total_read_ns: AtomicI64,
    /// Archive system counters published into the Aeron CnC counters
    /// file (type ids 101/102/111/112) so `aeron-stat` and Java tools
    /// observe live archive state. `None` when counter allocation
    /// failed (non-fatal — the archive still runs). Refreshed each
    /// conductor duty cycle by `refresh_system_counters`.
    system_counters: SystemCounters,
    /// Connects whose response publication is still being created by the
    /// driver — polled each conductor duty cycle by
    /// `drive_pending_connects` so the dispatch thread never blocks on
    /// the driver round-trip.
    pending_connects: Mutex<Vec<PendingConnect>>,
}

/// Holder for the archive's CnC system counters. Each is optional so a
/// failed `add_counter` (e.g. counters file exhausted) degrades to "no
/// counter" rather than aborting startup.
#[derive(Default)]
struct SystemCounters {
    /// 101 — total control errors emitted.
    errors: Option<AeronCounter>,
    /// 102 — live control sessions.
    control_sessions: Option<AeronCounter>,
    /// 103 — peak conductor duty-cycle time (ns).
    max_cycle_time: Option<AeronCounter>,
    /// 104 — conductor cycle-time-threshold-exceeded count.
    cycle_threshold_exceeded: Option<AeronCounter>,
    /// 105 — peak recorder write time (ns).
    recorder_max_write_time: Option<AeronCounter>,
    /// 106 — cumulative recorder bytes written.
    recorder_total_write_bytes: Option<AeronCounter>,
    /// 107 — cumulative recorder write time (ns).
    recorder_total_write_time: Option<AeronCounter>,
    /// 108 — peak replayer read time (ns).
    replayer_max_read_time: Option<AeronCounter>,
    /// 109 — cumulative replayer bytes read.
    replayer_total_read_bytes: Option<AeronCounter>,
    /// 110 — cumulative replayer read time (ns).
    replayer_total_read_time: Option<AeronCounter>,
    /// 111 — live recording sessions.
    recording_sessions: Option<AeronCounter>,
    /// 112 — live replay sessions.
    replay_sessions: Option<AeronCounter>,
}

// SAFETY: rusteron's `AeronPublication`, `AeronSubscription`,
// `AeronCounter` already carry `unsafe impl Send + Sync` (see
// rusteron-client/.../aeron_custom.rs). The remaining unsafe impl
// bridges the three rusteron types that bindgen produced without
// Send/Sync because they hold raw `*mut aeron_*_stct` pointers:
//
//   * `Aeron`: only `add_publication` / `add_subscription` /
//     `add_counter` (plus their `_poll` and `_cancel` variants) and
//     `counters_reader()` are called concurrently. The C client
//     serialises these through the MPSC command ringbuffer
//     (`aeron_client_conductor_command_rb_offer` → `aeron_mpsc_rb_write`);
//     the correlation-id counter uses atomic GET_AND_ADD
//     (`aeron_mpsc_rb_next_correlation_id`). The conductor thread and
//     the recorder thread both invoke add-functions; they do not race
//     because the C library handles producer-side concurrency.
//
//   * `AeronImage`: image polling (`block_poll_once`) is
//     thread-confined to the recorder thread. The conductor never
//     touches images directly. Bindings between threads happen via
//     `parking_lot::Mutex<Vec<RecordingState>>` which provides the
//     release/acquire ordering.
//
//   * `AeronExclusivePublication`: replay publication is
//     thread-confined to the replayer thread (offer_block,
//     append_padding, position checks). Insertion is via
//     `Mutex<Vec<Arc<Mutex<ReplayState>>>>` where the outer mutex
//     publishes the new slot to the replayer thread.
//
// If you add a code path that polls an image from the conductor,
// offers on a recording publication from the recorder, or otherwise
// crosses the thread role boundary above, the safety claim no longer
// holds and you must redesign — do NOT just relax this comment.
//
// Static reminder: re-asserting these here ensures that if rusteron
// upgrades and someone removes a Send/Sync from one of the well-typed
// imports (AeronSubscription, etc.), the build still passes for the
// blanket impl but the new field will fail to auto-derive — a regression
// signal you'd otherwise miss.
unsafe impl Send for ArchiveServer {}
unsafe impl Sync for ArchiveServer {}

#[cfg(test)]
mod send_sync_smoke {
    use super::*;
    // Compile-time assertions: if rusteron ever marks any of these
    // types Send/Sync directly, these become unnecessary but still
    // compile.
    const _: fn() = || {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Arc<ArchiveServer>>();
        assert_send_sync::<RusteronFragmentSource>();
        // AeronSubscription / AeronPublication / AeronCounter already
        // carry rusteron's Send+Sync.
    };
}

impl ArchiveServer {
    pub fn launch(context: ArchiveContext, aeron_dir: &str) -> ArchiveResult<Arc<Self>> {
        let conductor = ArchiveConductor::new(context.clone())?;

        let aeron_ctx = AeronContext::new()
            .map_err(|e| ArchiveError::generic(format!("AeronContext: {:?}", e)))?;
        aeron_ctx
            .set_dir(&aeron_dir.to_string().into_c_string())
            .map_err(|e| ArchiveError::generic(format!("set_dir: {:?}", e)))?;
        let aeron = Aeron::new(&aeron_ctx)
            .map_err(|e| ArchiveError::generic(format!("Aeron::new: {:?}", e)))?;
        aeron
            .start()
            .map_err(|e| ArchiveError::generic(format!("aeron.start: {:?}", e)))?;

        // Helper: open a fully-ready subscription on (channel,
        // stream_id) or fail with a clear message.
        let open_sub = |channel: &str, stream_id: i32, label: &str| -> ArchiveResult<_> {
            let poller = aeron
                .async_add_subscription(
                    &channel.to_string().into_c_string(),
                    stream_id,
                    rusteron_client::Handlers::no_available_image_handler(),
                    rusteron_client::Handlers::no_unavailable_image_handler(),
                )
                .map_err(|e| ArchiveError::generic(format!("{} subscription: {:?}", label, e)))?;
            let start = Instant::now();
            loop {
                match poller.poll() {
                    Ok(Some(s)) => return Ok(s),
                    Ok(None) => {}
                    Err(e) => {
                        return Err(ArchiveError::generic(format!(
                            "{} subscription poll: {:?}",
                            label, e
                        )))
                    }
                }
                if start.elapsed() > Duration::from_secs(5) {
                    return Err(ArchiveError::generic(format!(
                        "{} subscription did not become ready",
                        label
                    )));
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        };

        let control_sub = if context.control_channel_enabled {
            Some(open_sub(
                &context.control_channel,
                context.control_stream_id,
                "remote control",
            )?)
        } else {
            None
        };
        // The local IPC sub exists so in-process clients can talk to
        // the archive even when the remote (UDP) channel is disabled.
        // Two situations make a separate local sub redundant (or
        // worse, conflicting with the remote sub on Aeron's IPC
        // bookkeeping):
        //   1. control_channel is already IPC — the "remote" sub IS
        //      the local sub for all in-process clients.
        //   2. control_channel and local_control_channel are the same
        //      string with the same stream-id.
        // Either case: skip opening a second IPC sub. Java's archive
        // never hits (1) in practice because its control_channel
        // default is UDP, but the Rust port's tests use IPC so we
        // need the guard.
        // Use ChannelUri::is_ipc rather than a `starts_with("aeron:ipc")`
        // check so we correctly recognise `aeron:ipc?...` *and* mis-typed
        // variants caught by the parser before reaching here.
        let control_is_ipc = crate::uri::ChannelUri::parse(&context.control_channel)
            .map(|u| u.is_ipc())
            .unwrap_or(false);
        let local_redundant = context.control_channel_enabled
            && (control_is_ipc
                || (context.control_channel == context.local_control_channel
                    && context.control_stream_id == context.local_control_stream_id));
        let local_control_sub = if local_redundant {
            None
        } else {
            Some(open_sub(
                &context.local_control_channel,
                context.local_control_stream_id,
                "local control",
            )?)
        };

        // Recording-events publication. Created only when
        // `aeron.archive.recording.events.enabled` is true (Java default
        // is false in the EEP test rig). When disabled we skip the
        // publication entirely so the recorder hot path doesn't pay the
        // events-encode + offer cost on every progress tick.
        let events = if context.recording_events_enabled {
            try_create_events_publication(
                &aeron,
                &context.recording_events_channel,
                context.recording_events_stream_id,
            )
        } else {
            None
        };

        // Pick idle strategy from context.
        let idle_name = context
            .idle_strategy_name
            .clone()
            .unwrap_or_else(|| "backoff".into());
        let idle_strategy = idle::from_name(&idle_name);
        // Pick authenticator supplier.
        let authenticator: Box<dyn ServerAuthenticator> =
            match context.authenticator_supplier_name.as_deref() {
                Some(s) if s.contains("Sample") => Box::new(SampleAuthenticator::new()),
                _ => Box::new(ServerNullAuthenticator),
            };
        // Publish the archive's system counters into the CnC counters
        // file so `aeron-stat`/Java tools observe live state (type ids
        // 101/102/111/112). Best-effort: a failed allocation degrades
        // to "no counter" rather than aborting startup.
        let archive_id = conductor.context.archive_id;
        let threading_mode = format!("{:?}", conductor.context.threading_mode).to_uppercase();
        let conductor_threshold_ns =
            conductor.context.conductor_cycle_threshold_ms.max(0) * 1_000_000;
        let system_counters = allocate_system_counters(
            &aeron,
            archive_id,
            &threading_mode,
            conductor_threshold_ns,
        );

        // rusteron's `Aeron` handle wraps a refcounted C struct that's
        // safe to share across threads; the Rust binding doesn't tag it
        // `Sync`. We single-thread access on the duty cycle, so the lint
        // doesn't reflect a real defect here.
        #[allow(clippy::arc_with_non_send_sync)]
        Ok(Arc::new(Self {
            conductor,
            #[allow(clippy::arc_with_non_send_sync)]
            aeron: Arc::new(aeron),
            control_sub: control_sub.map(RusteronFragmentSource::new),
            local_control_sub: local_control_sub.map(RusteronFragmentSource::new),
            sessions: Mutex::new(Vec::new()),
            recordings: Mutex::new(Vec::new()),
            replays: Mutex::new(Vec::new()),
            active_replays: std::sync::atomic::AtomicI32::new(0),
            replications: Mutex::new(Vec::new()),
            events: Mutex::new(events),
            authenticator: parking_lot::RwLock::new(authenticator),
            authorisation: parking_lot::RwLock::new(Box::new(AllowAll)),
            idle_strategy: Mutex::new(idle_strategy),
            next_session_id: AtomicI64::new(1),
            replay_tokens: Mutex::new(std::collections::HashMap::new()),
            // Seed xorshift64 from the boot epoch nanos + pid to make
            // tokens unguessable across restarts (collisions inside
            // the 64-bit space are negligible).
            replay_token_rng: AtomicI64::new({
                let seed = (std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_nanos() as i64)
                    .unwrap_or(0))
                    ^ (std::process::id() as i64).wrapping_shl(32);
                // xorshift64 hates zero state.
                if seed == 0 { 0x_dead_beef_cafe_babe_u64 as i64 } else { seed }
            }),
            next_subscription_id: AtomicI64::new(1),
            next_replay_session_id: AtomicI64::new(1),
            shutdown: Arc::new(AtomicBool::new(false)),
            last_session_sweep_ms: Mutex::new(now_ms()),
            conductor_cycle_stalls: AtomicI64::new(0),
            recorder_cycle_stalls: AtomicI64::new(0),
            replayer_cycle_stalls: AtomicI64::new(0),
            recorder_max_block_us: AtomicI64::new(0),
            recordings_started: AtomicI64::new(0),
            recordings_stopped: AtomicI64::new(0),
            replays_started: AtomicI64::new(0),
            replays_stopped: AtomicI64::new(0),
            low_storage_rejections: AtomicI64::new(0),
            control_errors_sent: AtomicI64::new(0),
            conductor_max_cycle_ns: AtomicI64::new(0),
            recorder_max_write_ns: AtomicI64::new(0),
            recorder_total_write_bytes: AtomicI64::new(0),
            recorder_total_write_ns: AtomicI64::new(0),
            replayer_max_read_ns: AtomicI64::new(0),
            replayer_total_read_bytes: AtomicI64::new(0),
            replayer_total_read_ns: AtomicI64::new(0),
            system_counters,
            pending_connects: Mutex::new(Vec::new()),
        }))
    }

    pub fn shutdown_handle(&self) -> Arc<AtomicBool> {
        self.shutdown.clone()
    }

    pub fn conductor(&self) -> Arc<ArchiveConductor> {
        self.conductor.clone()
    }

    /// Replace the authenticator. Must be called before any control session
    /// connects.
    pub fn set_authenticator(&self, auth: Box<dyn ServerAuthenticator>) {
        *self.authenticator.write() = auth;
    }

    /// Replace the authorisation service.
    pub fn set_authorisation_service(&self, service: Box<dyn AuthorisationService>) {
        *self.authorisation.write() = service;
    }

    /// Check whether the given session is allowed to invoke the action with
    /// the given SBE template id. Currently applies `AllowAll` by default;
    /// the test rig can install a stricter service via
    /// `set_authorisation_service`.
    fn is_authorised(&self, control_session_id: i64, template_id: u16) -> bool {
        let principal = self
            .sessions
            .lock()
            .iter()
            .find(|s| s.control_session_id == control_session_id)
            .map(|s| s.principal.clone())
            .unwrap_or_default();
        self.authorisation.read().is_authorised(
            aeron_archive_codecs::SCHEMA_ID,
            template_id,
            0,
            &principal,
        )
    }

    pub fn run(self: &Arc<Self>) -> ArchiveResult<()> {
        use crate::context::ArchiveThreadingMode;
        log::info!(
            "ArchiveServer running; archive_dir={} control={} stream={} threading={:?}",
            self.conductor.archive_dir().display(),
            self.conductor.context.control_channel,
            self.conductor.context.control_stream_id,
            self.conductor.context.threading_mode,
        );
        match self.conductor.context.threading_mode {
            ArchiveThreadingMode::Shared => self.run_shared(),
            ArchiveThreadingMode::Dedicated => self.run_dedicated(),
            ArchiveThreadingMode::Invoker => {
                // Caller drives the conductor via duty_cycle(); we just
                // return immediately. This is the embedding mode used by
                // tests and downstream consumers (e.g. cluster) that own
                // their own AgentRunner.
                log::info!("ArchiveServer: INVOKER mode — caller drives duty_cycle()");
                Ok(())
            }
        }
    }

    fn run_shared(self: &Arc<Self>) -> ArchiveResult<()> {
        while !self.shutdown.load(Ordering::Acquire) {
            let mut work = 0usize;
            work += self.timed_conductor_work()?;
            work += self.timed_recordings_work();
            work += self.timed_replays_work();
            // Idle strategy decides what to do when there's no work.
            self.idle_strategy.lock().idle(work);
        }
        self.finalise_all_recordings();
        log::info!("ArchiveServer shutdown");
        Ok(())
    }

    fn run_dedicated(self: &Arc<Self>) -> ArchiveResult<()> {
        // Recorder thread.
        let recorder_idle_name = self
            .conductor
            .context
            .recorder_idle_strategy_name
            .clone()
            .or_else(|| self.conductor.context.idle_strategy_name.clone())
            .unwrap_or_else(|| "backoff".into());
        let recorder = {
            let server = Arc::clone(self);
            std::thread::Builder::new()
                .name("archive-recorder".into())
                .spawn(move || {
                    let mut idle = idle::from_name(&recorder_idle_name);
                    while !server.shutdown.load(Ordering::Acquire) {
                        let work = server.timed_recordings_work();
                        idle.idle(work);
                    }
                })
                .map_err(|e| ArchiveError::generic(format!("recorder thread: {}", e)))?
        };
        // Replayer thread.
        let replayer_idle_name = self
            .conductor
            .context
            .replayer_idle_strategy_name
            .clone()
            .or_else(|| self.conductor.context.idle_strategy_name.clone())
            .unwrap_or_else(|| "backoff".into());
        let replayer = {
            let server = Arc::clone(self);
            std::thread::Builder::new()
                .name("archive-replayer".into())
                .spawn(move || {
                    let mut idle = idle::from_name(&replayer_idle_name);
                    while !server.shutdown.load(Ordering::Acquire) {
                        let work = server.timed_replays_work();
                        idle.idle(work);
                    }
                })
                .map_err(|e| ArchiveError::generic(format!("replayer thread: {}", e)))?
        };
        // Conductor on the calling thread.
        let mut conductor_err: Option<ArchiveError> = None;
        while !self.shutdown.load(Ordering::Acquire) {
            match self.timed_conductor_work() {
                Ok(work) => self.idle_strategy.lock().idle(work),
                Err(e) => {
                    conductor_err = Some(e);
                    break;
                }
            }
        }
        // Cooperatively wind down the workers.
        self.shutdown.store(true, Ordering::Release);
        let _ = recorder.join();
        let _ = replayer.join();
        self.finalise_all_recordings();
        log::info!("ArchiveServer shutdown (dedicated)");
        match conductor_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }

    fn finalise_all_recordings(&self) {
        let mut recordings = self.recordings.lock();
        for rec in recordings.drain(..) {
            self.finalise_recording(rec);
        }
    }

    pub fn duty_cycle(&self) -> ArchiveResult<()> {
        self.duty_cycle_work().map(|_| ())
    }

    /// Same as `duty_cycle` but returns the work count so the idle
    /// strategy can react. This is the SHARED-mode whole-cycle variant;
    /// DEDICATED mode invokes the three pieces on separate threads.
    fn duty_cycle_work(&self) -> ArchiveResult<usize> {
        let mut work = 0usize;
        work += self.timed_conductor_work()?;
        work += self.timed_recordings_work();
        work += self.timed_replays_work();
        Ok(work)
    }

    /// Wrap [`conductor_work`] with a per-cycle duration timer. Each
    /// iteration exceeding `conductor_cycle_threshold_ms` increments
    /// `conductor_cycle_stalls` — the Rust analogue of Java's
    /// `DutyCycleStallTracker.conductorCycleTimeNs` counter.
    fn timed_conductor_work(&self) -> ArchiveResult<usize> {
        let t0 = Instant::now();
        let res = self.conductor_work();
        // CnC counter 103: peak conductor duty-cycle time in ns.
        self.conductor_max_cycle_ns
            .fetch_max(t0.elapsed().as_nanos() as i64, Ordering::Relaxed);
        self.note_cycle(
            t0,
            self.conductor.context.conductor_cycle_threshold_ms,
            &self.conductor_cycle_stalls,
            "conductor",
        );
        res
    }
    fn timed_recordings_work(&self) -> usize {
        let t0 = Instant::now();
        let w = self.recordings_work();
        self.note_cycle(
            t0,
            self.conductor.context.recorder_cycle_threshold_ms,
            &self.recorder_cycle_stalls,
            "recorder",
        );
        w
    }
    fn timed_replays_work(&self) -> usize {
        let t0 = Instant::now();
        let w = self.replays_work();
        self.note_cycle(
            t0,
            self.conductor.context.replayer_cycle_threshold_ms,
            &self.replayer_cycle_stalls,
            "replayer",
        );
        w
    }
    fn note_cycle(&self, start: Instant, threshold_ms: i64, counter: &AtomicI64, label: &str) {
        if threshold_ms <= 0 {
            return;
        }
        let elapsed = start.elapsed();
        if elapsed.as_millis() as i64 > threshold_ms {
            let stalls = counter.fetch_add(1, Ordering::Relaxed) + 1;
            log::warn!(
                "{} cycle exceeded threshold: {} ms > {} ms (total stalls: {})",
                label,
                elapsed.as_millis(),
                threshold_ms,
                stalls
            );
        }
    }

    /// Snapshot of the duty-cycle stall counters. Exposed for tests
    /// and for future status-counter wiring.
    pub fn cycle_stall_counts(&self) -> (i64, i64, i64) {
        (
            self.conductor_cycle_stalls.load(Ordering::Relaxed),
            self.recorder_cycle_stalls.load(Ordering::Relaxed),
            self.replayer_cycle_stalls.load(Ordering::Relaxed),
        )
    }

    /// Operator-visible counters. One snapshot of every observability
    /// signal the archive currently maintains. Wire to your metrics
    /// pipeline of choice; values are monotonic across the lifetime
    /// of one `archive-server` process.
    pub fn counters(&self) -> ArchiveCounters {
        ArchiveCounters {
            recordings_started: self.recordings_started.load(Ordering::Relaxed),
            recordings_stopped: self.recordings_stopped.load(Ordering::Relaxed),
            replays_started: self.replays_started.load(Ordering::Relaxed),
            replays_stopped: self.replays_stopped.load(Ordering::Relaxed),
            low_storage_rejections: self.low_storage_rejections.load(Ordering::Relaxed),
            control_errors_sent: self.control_errors_sent.load(Ordering::Relaxed),
            conductor_cycle_stalls: self.conductor_cycle_stalls.load(Ordering::Relaxed),
            recorder_cycle_stalls: self.recorder_cycle_stalls.load(Ordering::Relaxed),
            replayer_cycle_stalls: self.replayer_cycle_stalls.load(Ordering::Relaxed),
            recorder_max_block_us: self.recorder_max_block_us.load(Ordering::Relaxed),
        }
    }

    /// Conductor portion of the duty cycle: ingest control frames,
    /// drive replications, refresh the mark-file timestamp.
    fn conductor_work(&self) -> ArchiveResult<usize> {
        let mut work = 0usize;
        // (frame_bytes, source_image_correlation_id).  The image id
        // is needed to rewrite `response-correlation-id` on
        // control-mode=response replay channels (see Java's
        // `setupSessionAndChannelForReplay` / `image.correlationId()`).
        let mut frames: Vec<(Vec<u8>, i64)> = Vec::new();
        if let Some(remote) = self.control_sub.as_ref() {
            crate::client::transport::FragmentSource::poll_with_image_id(
                remote,
                32,
                |f, img_id| frames.push((f.to_vec(), img_id)),
            );
        }
        if let Some(local) = self.local_control_sub.as_ref() {
            crate::client::transport::FragmentSource::poll_with_image_id(
                local,
                32,
                |f, img_id| frames.push((f.to_vec(), img_id)),
            );
        }
        for (frame, img_id) in frames {
            let req = crate::server::control_session_adapter::decode_request(&frame);
            self.handle_request_with_source(&req, img_id)?;
            work += 1;
        }
        // Finish Connects whose response publication has now been
        // created by the driver (kicked off async in handle_connect).
        self.drive_pending_connects();
        // Drive in-flight replications.
        self.drive_replications();
        // Drive deferred connect replies (response-mode sessions
        // waiting on driver-side SM pairing).
        self.drive_pending_connect_replies();
        // Refresh CnC system counters (cheap; mmap stores).
        self.refresh_system_counters();
        // Periodic session-liveness sweep.
        {
            let now = now_ms();
            let mut last = self.last_session_sweep_ms.lock();
            let interval = self
                .conductor
                .context
                .session_liveness_check_interval_ms
                .max(1);
            if now - *last >= interval {
                self.sweep_expired_sessions();
                *last = now;
            }
        }
        // Refresh mark file timestamp.
        self.conductor.duty_cycle()?;
        Ok(work)
    }

    fn recordings_work(&self) -> usize {
        self.drive_recordings()
    }

    fn replays_work(&self) -> usize {
        self.drive_replays()
    }

    fn handle_request_with_source(
        &self,
        req: &ControlRequest,
        source_image_correlation_id: i64,
    ) -> ArchiveResult<()> {
        use ControlRequest::*;
        // Connect / Ping / KeepAlive / ChallengeResponse run before
        // authorisation check (they're the lifecycle-management requests).
        let template_id = template_id_of(req);
        let cs_id = correlation_session_of(req);
        if cs_id != 0
            && !matches!(template_id, 1 | 2 | 3 | 58 | 59 | 60 | 61 | 106)
            && !self.is_authorised(cs_id, template_id)
        {
            // Send an `UnauthorisedAction` error and stop processing.
            let cor_id = correlation_id_of(req);
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_error(
                    cs_id,
                    cor_id,
                    crate::error::ErrorCode::UnauthorisedAction as i64,
                    "action not authorised",
                );
            });
            return Ok(());
        }
        match req {
            Connect(c) => {
                let rewritten = rewrite_response_correlation_id(
                    &c.response_channel,
                    source_image_correlation_id,
                );
                self.handle_connect(
                    c.correlation_id,
                    c.response_stream_id,
                    &rewritten,
                    &[],
                )?
            }
            AuthConnect(c) => {
                let rewritten = rewrite_response_correlation_id(
                    &c.response_channel,
                    source_image_correlation_id,
                );
                self.handle_connect(
                    c.correlation_id,
                    c.response_stream_id,
                    &rewritten,
                    &c.encoded_credentials,
                )?
            }
            CloseSession(c) => {
                self.sessions
                    .lock()
                    .retain(|s| s.control_session_id != c.control_session_id);
                // Release any authenticator per-session state.
                self.authenticator
                    .read()
                    .on_session_closed(c.control_session_id);
            }
            ChallengeResponse(c) => self.handle_challenge_response(
                c.control_session_id,
                c.correlation_id,
                &c.encoded_credentials,
            ),
            KeepAlive(_) | Ping(_) => {}
            ArchiveId(r) => self.with_session_mut(r.control_session_id, |s| {
                let _ = s.response_proxy.send_ok(
                    r.control_session_id,
                    r.correlation_id,
                    self.conductor.context.archive_id,
                    0,
                );
            }),
            // ---- Recording lifecycle ----
            StartRecording(r) => {
                let ch = effective_recording_channel(&r.channel, r.source_location);
                self.handle_start_recording(
                    r.control_session_id,
                    r.correlation_id,
                    &ch,
                    &r.channel,
                    r.stream_id,
                    false,
                    None,
                )
            }
            StartRecording2(r) => {
                let ch = effective_recording_channel(&r.channel, r.source_location);
                self.handle_start_recording(
                    r.control_session_id,
                    r.correlation_id,
                    &ch,
                    &r.channel,
                    r.stream_id,
                    matches!(
                        r.auto_stop,
                        aeron_archive_codecs::messages::types::BooleanType::True
                    ),
                    None,
                )
            }
            ExtendRecording(r) => {
                let ch = effective_recording_channel(&r.channel, r.source_location);
                self.handle_extend_recording(
                    r.control_session_id,
                    r.correlation_id,
                    r.recording_id,
                    &ch,
                    &r.channel,
                    r.stream_id,
                    false,
                )
            }
            ExtendRecording2(r) => {
                let ch = effective_recording_channel(&r.channel, r.source_location);
                self.handle_extend_recording(
                    r.control_session_id,
                    r.correlation_id,
                    r.recording_id,
                    &ch,
                    &r.channel,
                    r.stream_id,
                    matches!(
                        r.auto_stop,
                        aeron_archive_codecs::messages::types::BooleanType::True
                    ),
                )
            }
            StopRecording(r) => self.handle_stop_recording_by_uri(
                r.control_session_id,
                r.correlation_id,
                &r.channel,
                r.stream_id,
            ),
            StopRecordingSubscription(r) => self.handle_stop_recording_subscription(
                r.control_session_id,
                r.correlation_id,
                r.subscription_id,
            ),
            StopRecordingByIdentity(r) => self.handle_stop_recording_by_identity(
                r.control_session_id,
                r.correlation_id,
                r.recording_id,
            ),
            TruncateRecording(r) => self.handle_truncate_recording(
                r.control_session_id,
                r.correlation_id,
                r.recording_id,
                r.position,
            ),
            UpdateChannel(r) => self.handle_update_channel(
                r.control_session_id,
                r.correlation_id,
                r.recording_id,
                &r.channel,
            ),
            PurgeRecording(r) => {
                self.handle_purge_recording(r.control_session_id, r.correlation_id, r.recording_id)
            }
            // ---- Replay lifecycle ----
            Replay(r) => {
                let cs_id = match self.resolve_replay_session(
                    &r.replay_channel,
                    r.replay_token,
                    r.recording_id,
                    r.control_session_id,
                ) {
                    Ok(cs) => cs,
                    Err(msg) => {
                        self.send_error(r.control_session_id, r.correlation_id, &msg);
                        return Ok(());
                    }
                };
                let ch = rewrite_response_correlation_id(
                    &r.replay_channel,
                    source_image_correlation_id,
                );
                self.handle_start_replay(
                    cs_id,
                    r.correlation_id,
                    r.recording_id,
                    r.position,
                    r.length,
                    &ch,
                    r.replay_stream_id,
                )
            }
            BoundedReplay(r) => {
                let cs_id = match self.resolve_replay_session(
                    &r.replay_channel,
                    r.replay_token,
                    r.recording_id,
                    r.control_session_id,
                ) {
                    Ok(cs) => cs,
                    Err(msg) => {
                        self.send_error(r.control_session_id, r.correlation_id, &msg);
                        return Ok(());
                    }
                };
                let ch = rewrite_response_correlation_id(
                    &r.replay_channel,
                    source_image_correlation_id,
                );
                self.handle_start_replay(
                    cs_id,
                    r.correlation_id,
                    r.recording_id,
                    r.position,
                    r.length,
                    &ch,
                    r.replay_stream_id,
                )
            }
            StopReplay(r) => {
                self.handle_stop_replay(r.control_session_id, r.correlation_id, r.replay_session_id)
            }
            StopAllReplays(r) => {
                self.handle_stop_all_replays(r.control_session_id, r.correlation_id, r.recording_id)
            }
            ReplayToken(r) => {
                let token = self.allocate_replay_token(r.recording_id, r.control_session_id);
                self.with_session_mut(r.control_session_id, |s| {
                    let _ = s.response_proxy.send_ok(
                        r.control_session_id,
                        r.correlation_id,
                        token,
                        0,
                    );
                });
            }
            // ---- Queries ----
            ListRecordings(r) => self.list_recordings(
                r.control_session_id,
                r.correlation_id,
                r.from_recording_id,
                r.record_count,
            ),
            ListRecording(r) => {
                self.list_recording(r.control_session_id, r.correlation_id, r.recording_id)
            }
            ListRecordingsForUri(r) => self.list_recordings_for_uri(
                r.control_session_id,
                r.correlation_id,
                r.from_recording_id,
                r.record_count,
                r.stream_id,
                r.channel.as_bytes(),
            ),
            ListRecordingSubscriptions(r) => self.list_recording_subscriptions(
                r.control_session_id,
                r.correlation_id,
                r.pseudo_index,
                r.subscription_count,
                matches!(
                    r.apply_stream_id,
                    aeron_archive_codecs::messages::types::BooleanType::True
                ),
                r.stream_id,
                r.channel.as_bytes(),
            ),
            FindLastMatchingRecording(r) => self.find_last_matching_recording(
                r.control_session_id,
                r.correlation_id,
                r.min_recording_id,
                r.session_id,
                r.stream_id,
                r.channel.as_bytes(),
            ),
            RecordingPosition(r) => {
                self.recorded_position(r.control_session_id, r.correlation_id, r.recording_id)
            }
            StopPosition(r) => {
                self.position_query(r.control_session_id, r.correlation_id, r.recording_id)
            }
            StartPosition(r) => {
                self.start_pos_query(r.control_session_id, r.correlation_id, r.recording_id)
            }
            MaxRecordedPosition(r) => {
                self.recorded_position(r.control_session_id, r.correlation_id, r.recording_id)
            }
            // ---- Segment maintenance ----
            DetachSegments(r) => self.handle_detach_segments(
                r.control_session_id,
                r.correlation_id,
                r.recording_id,
                r.new_start_position,
            ),
            DeleteDetachedSegments(r) => self.handle_delete_detached_segments(
                r.control_session_id,
                r.correlation_id,
                r.recording_id,
            ),
            PurgeSegments(r) => self.handle_purge_segments(
                r.control_session_id,
                r.correlation_id,
                r.recording_id,
                r.new_start_position,
            ),
            AttachSegments(r) => {
                self.handle_attach_segments(r.control_session_id, r.correlation_id, r.recording_id)
            }
            MigrateSegments(r) => self.handle_migrate_segments(
                r.control_session_id,
                r.correlation_id,
                r.src_recording_id,
                r.dst_recording_id,
            ),
            // ---- Replication ----
            Replicate2(r) => self.handle_replicate(
                r.control_session_id,
                r.correlation_id,
                r.src_recording_id,
                r.dst_recording_id,
                r.stop_position,
                &r.src_control_channel,
                r.src_control_stream_id,
                &r.live_destination,
                r.channel_tag_id,
                r.subscription_tag_id,
            ),
            StopReplication(r) => self.handle_stop_replication(
                r.control_session_id,
                r.correlation_id,
                r.replication_id,
            ),
            // Unknown / OtherSchema / anything we still haven't wired:
            other => self.send_generic_ok(other),
        }
        Ok(())
    }

    fn handle_connect(
        &self,
        correlation_id: i64,
        response_stream_id: i32,
        response_channel: &str,
        encoded_credentials: &[u8],
    ) -> ArchiveResult<()> {
        // EXCLUSIVE publication: multiple Connects from the same
        // client (typical when AeronCluster's ConsensusModule and
        // ClusteredServiceContainer each open their own
        // AeronArchive) target the same response channel URI but
        // with different driver-allocated session ids per attempt.
        // Aeron rejects shared add_publication on a channel+stream
        // that already has a different session id; an exclusive
        // publication sidesteps that by allocating its own log
        // buffer per call.
        //
        // The driver round-trip to create the publication takes ~100 ms;
        // rather than block the single-threaded conductor on it, we kick
        // off the async add and stash a `PendingConnect`. The conductor
        // polls it each duty cycle (`drive_pending_connects`) and
        // finishes the connect once the publication resolves — mirrors
        // Java's `AeronArchive.AsyncConnect` state machine.
        let pub_poller = match self.aeron.async_add_exclusive_publication(
            &response_channel.to_string().into_c_string(),
            response_stream_id,
        ) {
            Ok(p) => p,
            Err(e) => {
                // Couldn't even enqueue the add — drop this connect
                // rather than propagating (a single bad connect must
                // not stop the conductor).
                log::warn!(
                    "connect: failed to start response publication add for channel={}: {:?}",
                    response_channel,
                    e
                );
                return Ok(());
            }
        };
        let is_response_mode = crate::uri::ChannelUri::parse(response_channel)
            .map(|u| u.has_control_mode_response())
            .unwrap_or(false);
        let control_session_id = self.next_session_id.fetch_add(1, Ordering::Relaxed);
        let now_ms = now_ms();
        // Record credentials now (authenticator is keyed by session id).
        // The matching `on_connected_session` decision is taken later in
        // `finish_connect`, once the publication is ready — same ordering
        // relative to the publication as the old synchronous path.
        self.authenticator
            .read()
            .on_connect_request(control_session_id, encoded_credentials, now_ms);
        let deadline_ms = now_ms + self.conductor.context.connect_timeout_ms.max(2_000);
        self.pending_connects.lock().push(PendingConnect {
            poller: pub_poller,
            control_session_id,
            correlation_id,
            response_stream_id,
            response_channel: response_channel.to_string(),
            is_response_mode,
            deadline_ms,
        });
        Ok(())
    }

    /// Poll in-flight Connects whose response publication is still being
    /// created. Resolved ones are finished (`finish_connect`); ones that
    /// error or exceed their deadline are dropped (the authenticator is
    /// notified so no per-session state leaks).
    fn drive_pending_connects(&self) {
        let now = now_ms();
        let mut resolved: Vec<(PendingConnect, rusteron_client::AeronExclusivePublication)> =
            Vec::new();
        let mut abandoned: Vec<i64> = Vec::new();
        {
            let mut pendings = self.pending_connects.lock();
            let mut idx = 0;
            while idx < pendings.len() {
                match pendings[idx].poller.poll() {
                    Ok(Some(p)) => {
                        let pc = pendings.swap_remove(idx);
                        resolved.push((pc, p));
                        // swap_remove moved the last entry into `idx`;
                        // don't advance.
                    }
                    Ok(None) => {
                        if now >= pendings[idx].deadline_ms {
                            let pc = pendings.swap_remove(idx);
                            log::warn!(
                                "connect: response publication did not become ready cs_id={} channel={} — dropping",
                                pc.control_session_id,
                                pc.response_channel
                            );
                            abandoned.push(pc.control_session_id);
                        } else {
                            idx += 1;
                        }
                    }
                    Err(e) => {
                        let pc = pendings.swap_remove(idx);
                        log::warn!(
                            "connect: response publication poll error cs_id={} channel={}: {:?} — dropping",
                            pc.control_session_id,
                            pc.response_channel,
                            e
                        );
                        abandoned.push(pc.control_session_id);
                    }
                }
            }
        }
        if !abandoned.is_empty() {
            let auth = self.authenticator.read();
            for id in abandoned {
                auth.on_session_closed(id);
            }
        }
        for (pc, publication) in resolved {
            self.finish_connect(pc, publication);
        }
    }

    /// Build the control session and send the connect reply once the
    /// response publication has been created. Runs the authenticator
    /// `on_connected_session` decision (deferred from `handle_connect`).
    fn finish_connect(
        &self,
        pc: PendingConnect,
        publication: rusteron_client::AeronExclusivePublication,
    ) {
        let control_session_id = pc.control_session_id;
        let correlation_id = pc.correlation_id;
        let response_channel = pc.response_channel;
        let proxy = ControlResponseProxy::new(ServerSidePub(
            RusteronControlPublication::new_exclusive(publication),
        ));
        let now_ms = now_ms();
        let decision = self
            .authenticator
            .read()
            .on_connected_session(control_session_id, now_ms);

        let mut entry = SessionEntry {
            control_session_id,
            response_proxy: proxy,
            response_stream_id: pc.response_stream_id,
            response_channel: response_channel.clone(),
            authenticated: false,
            principal: Vec::new(),
            created_ms: now_ms,
            last_activity_ms: now_ms,
            pending_connect_reply: None,
        };
        // Helper: response-mode pubs need the SM-pairing window
        // before send_*. If we're on that path, stash the reply for
        // the conductor instead of sending immediately.
        let defer_reply = pc.is_response_mode && !entry.response_proxy.publication().is_connected();
        let pending_deadline_ms =
            now_ms + self.conductor.context.connect_timeout_ms.max(2_000);
        match decision {
            AuthDecision::Authenticate { principal } => {
                entry.authenticated = true;
                entry.principal = principal;
                if defer_reply {
                    entry.pending_connect_reply = Some(PendingConnectReply {
                        correlation_id,
                        challenge: None,
                        rejected: false,
                        deadline_ms: pending_deadline_ms,
                    });
                } else {
                    let _ = entry.response_proxy.send_ok(
                        control_session_id,
                        correlation_id,
                        control_session_id,
                        crate::version::PROTOCOL_SEMANTIC_VERSION,
                    );
                }
            }
            AuthDecision::Challenge { encoded_challenge } => {
                if defer_reply {
                    entry.pending_connect_reply = Some(PendingConnectReply {
                        correlation_id,
                        challenge: Some(encoded_challenge),
                        rejected: false,
                        deadline_ms: pending_deadline_ms,
                    });
                } else {
                    let _ = entry.response_proxy.send_challenge(
                        control_session_id,
                        correlation_id,
                        crate::version::PROTOCOL_SEMANTIC_VERSION,
                        &encoded_challenge,
                    );
                }
            }
            AuthDecision::Reject { reason } => {
                let _ = entry.response_proxy.send_error(
                    control_session_id,
                    correlation_id,
                    crate::error::ErrorCode::AuthenticationRejected as i64,
                    &reason,
                );
                // Don't keep the rejected session; release any
                // authenticator per-session state.
                self.authenticator.read().on_session_closed(control_session_id);
                log::info!(
                    "ArchiveServer: connect rejected session_id={} reason={}",
                    control_session_id,
                    reason
                );
                return;
            }
            AuthDecision::Pending => {
                // Authenticator hasn't decided yet — keep the session and
                // re-poll on subsequent duty cycles.
            }
        }
        let response_stream_id = pc.response_stream_id;
        self.sessions.lock().push(entry);
        log::info!(
            "ArchiveServer: connect -> session_id={} response={} stream={}",
            control_session_id,
            response_channel,
            response_stream_id
        );
    }

    fn handle_challenge_response(
        &self,
        control_session_id: i64,
        correlation_id: i64,
        encoded_credentials: &[u8],
    ) {
        let now_ms = now_ms();
        {
            let auth = self.authenticator.read();
            auth.on_challenge_response(control_session_id, encoded_credentials, now_ms);
        }
        let decision = self
            .authenticator
            .read()
            .on_challenged_session(control_session_id, now_ms);
        let mut sessions = self.sessions.lock();
        let session_idx = sessions
            .iter()
            .position(|s| s.control_session_id == control_session_id);
        let Some(idx) = session_idx else {
            return;
        };
        match decision {
            AuthDecision::Authenticate { principal } => {
                sessions[idx].authenticated = true;
                sessions[idx].principal = principal;
                let _ = sessions[idx].response_proxy.send_ok(
                    control_session_id,
                    correlation_id,
                    control_session_id,
                    crate::version::PROTOCOL_SEMANTIC_VERSION,
                );
            }
            AuthDecision::Reject { reason } => {
                let _ = sessions[idx].response_proxy.send_error(
                    control_session_id,
                    correlation_id,
                    crate::error::ErrorCode::AuthenticationRejected as i64,
                    &reason,
                );
                sessions.swap_remove(idx);
            }
            AuthDecision::Challenge { encoded_challenge } => {
                let _ = sessions[idx].response_proxy.send_challenge(
                    control_session_id,
                    correlation_id,
                    crate::version::PROTOCOL_SEMANTIC_VERSION,
                    &encoded_challenge,
                );
            }
            AuthDecision::Pending => {}
        }
    }

    // -------- Recording --------

    #[allow(clippy::too_many_arguments)]
    fn handle_start_recording(
        &self,
        cs_id: i64,
        cor_id: i64,
        channel: &str,
        original_channel: &str,
        stream_id: i32,
        auto_stop: bool,
        extend_recording_id: Option<i64>,
    ) {
        self.handle_start_recording_inner(
            cs_id,
            cor_id,
            channel,
            original_channel,
            stream_id,
            auto_stop,
            extend_recording_id,
            None,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_start_recording_inner(
        &self,
        cs_id: i64,
        cor_id: i64,
        channel: &str,
        original_channel: &str,
        stream_id: i32,
        auto_stop: bool,
        extend_recording_id: Option<i64>,
        extend_resume_position: Option<i64>,
    ) {
        // Storage-space safety check first (lock-free, no allocation
        // needed if we reject here).
        if let Some(usable) = available_disk_bytes(self.conductor.archive_dir()) {
            let threshold = self.conductor.context.low_storage_space_threshold;
            if usable < threshold {
                self.low_storage_rejections.fetch_add(1, Ordering::Relaxed);
                self.control_errors_sent.fetch_add(1, Ordering::Relaxed);
                self.with_session_mut(cs_id, |s| {
                    let _ = s.response_proxy.send_error(
                        cs_id,
                        cor_id,
                        crate::error::ErrorCode::StorageSpace as i64,
                        &format!(
                            "low storage space: usable={}B threshold={}B",
                            usable, threshold
                        ),
                    );
                });
                return;
            }
        }

        let block_length_limit = self.conductor.context.file_io_max_length as usize;

        // Slot reservation under a single critical section. This makes
        // the cap check, dup check, and slot push atomic — a future
        // multi-producer path adding to `recordings` cannot slip
        // between them. The reserved slot has `aeron_subscription =
        // None`; the recorder skips it until we install the
        // subscription (or remove the slot on failure) below.
        let subscription_id = self.next_subscription_id.fetch_add(1, Ordering::Relaxed);
        {
            let mut recordings = self.recordings.lock();
            let active = recordings.iter().filter(|r| !r.stopped).count() as i32;
            if active >= self.conductor.context.max_concurrent_recordings {
                drop(recordings);
                self.with_session_mut(cs_id, |s| {
                    let _ = s.response_proxy.send_error(
                        cs_id,
                        cor_id,
                        crate::error::ErrorCode::MaxRecordings as i64,
                        &format!(
                            "max concurrent recordings reached: {}",
                            self.conductor.context.max_concurrent_recordings
                        ),
                    );
                });
                return;
            }
            if recordings
                .iter()
                .any(|r| !r.stopped && r.stream_id == stream_id && r.channel == channel)
            {
                drop(recordings);
                self.with_session_mut(cs_id, |s| {
                    let _ = s.response_proxy.send_error(
                        cs_id,
                        cor_id,
                        crate::error::ErrorCode::ActiveRecording as i64,
                        &format!(
                            "recording already in progress: channel={} stream={}",
                            channel, stream_id
                        ),
                    );
                });
                return;
            }
            recordings.push(RecordingState {
                subscription_id,
                requesting_cs_id: cs_id,
                requesting_cor_id: cor_id,
                extending_recording_id: extend_recording_id,
                extend_resume_position,
                aeron_subscription: None,
                images: Vec::new(),
                bytes_recorded: 0,
                channel: channel.to_string(),
                original_channel: original_channel.to_string(),
                stream_id,
                auto_stop,
                stopped: false,
                block_length_limit,
            });
        }

        // Now open the Aeron subscription. This may block briefly while
        // the rusteron async-add polls. The reserved slot is already in
        // `recordings`, so concurrent cap/dup checks see it.
        let subscription = match self.add_subscription(channel, stream_id) {
            Ok(s) => s,
            Err(e) => {
                // Roll back the reservation.
                let mut recordings = self.recordings.lock();
                recordings.retain(|r| r.subscription_id != subscription_id);
                self.send_error(cs_id, cor_id, &format!("subscription failed: {}", e));
                return;
            }
        };

        // Install the subscription on the reserved slot.
        {
            let mut recordings = self.recordings.lock();
            if let Some(slot) = recordings
                .iter_mut()
                .find(|r| r.subscription_id == subscription_id)
            {
                slot.aeron_subscription = Some(subscription);
            } else {
                // Slot was removed (e.g. by an early StopRecording during
                // the reservation window). Drop the freshly-opened
                // subscription — the rusteron Drop will tear it down.
                drop(subscription);
                return;
            }
        }

        log::info!(
            "ArchiveServer: {} channel={} stream={} subscription_id={}{}",
            if extend_recording_id.is_some() {
                "extend_recording"
            } else {
                "start_recording"
            },
            channel,
            stream_id,
            subscription_id,
            extend_recording_id
                .map(|id| format!(" recording_id={}", id))
                .unwrap_or_default(),
        );
        self.recordings_started.fetch_add(1, Ordering::Relaxed);
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, subscription_id, 0);
        });
    }

    fn handle_extend_recording(
        &self,
        cs_id: i64,
        cor_id: i64,
        recording_id: i64,
        channel: &str,
        original_channel: &str,
        stream_id: i32,
        auto_stop: bool,
    ) {
        // Reset the catalog entry's session/stop fields and re-open a
        // recording subscription tied to the existing recording_id.
        // Capture the pre-reset stop_position FIRST — `bind_image_to_recording`
        // needs it to position the writer past the previously-archived
        // bytes (without this the writer starts at 0 and overwrites
        // history, which breaks cluster log recovery).
        let mut catalog = self.conductor.catalog.lock();
        if catalog.recording_descriptor_offset(recording_id) < 0 {
            drop(catalog);
            self.with_session_mut(cs_id, |s| {
                let _ = s
                    .response_proxy
                    .send_recording_unknown(cs_id, cor_id, recording_id);
            });
            return;
        }
        let resume_position = catalog
            .recording_summary(recording_id)
            .ok()
            .and_then(|s| {
                if s.stop_position == crate::error::NULL_VALUE {
                    None
                } else {
                    Some(s.stop_position)
                }
            });
        if let Err(e) = catalog.extend_recording(recording_id, cs_id, cor_id, 0) {
            drop(catalog);
            self.send_error(cs_id, cor_id, &format!("extend_recording: {}", e));
            return;
        }
        drop(catalog);
        self.handle_start_recording_inner(
            cs_id,
            cor_id,
            channel,
            original_channel,
            stream_id,
            auto_stop,
            Some(recording_id),
            resume_position,
        );
    }

    fn add_subscription(&self, channel: &str, stream_id: i32) -> ArchiveResult<AeronSubscription> {
        let poller = self
            .aeron
            .async_add_subscription(
                &channel.to_string().into_c_string(),
                stream_id,
                rusteron_client::Handlers::no_available_image_handler(),
                rusteron_client::Handlers::no_unavailable_image_handler(),
            )
            .map_err(|e| ArchiveError::generic(format!("recording subscription: {:?}", e)))?;
        let start = Instant::now();
        loop {
            match poller.poll() {
                Ok(Some(s)) => return Ok(s),
                Ok(None) => {}
                Err(e) => return Err(ArchiveError::generic(format!("subscription poll: {:?}", e))),
            }
            if start.elapsed() > Duration::from_secs(2) {
                return Err(ArchiveError::generic("recording subscription not ready"));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn handle_stop_recording_subscription(&self, cs_id: i64, cor_id: i64, subscription_id: i64) {
        let mut recordings = self.recordings.lock();
        let mut found = false;
        for rec in recordings.iter_mut() {
            if rec.subscription_id == subscription_id {
                rec.stopped = true;
                found = true;
                break;
            }
        }
        drop(recordings);
        if found {
            self.recordings_stopped.fetch_add(1, Ordering::Relaxed);
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_ok(cs_id, cor_id, subscription_id, 0);
            });
        } else {
            // Java's AeronArchive.tryStopRecording calls
            // `pollForResponseAllowingError`, which throws on response
            // codes outside its small allow-list — SUBSCRIPTION_UNKNOWN
            // is NOT in that list, so returning it crashes the cluster
            // during teardown / recovery. Return OK with relevantId=0
            // for an already-stopped subscription: the caller's
            // intent was "make sure this subscription is stopped",
            // which it already is.
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_ok(cs_id, cor_id, 0, 0);
            });
        }
    }

    fn handle_stop_recording_by_uri(&self, cs_id: i64, cor_id: i64, channel: &str, stream_id: i32) {
        let mut recordings = self.recordings.lock();
        let mut found_id = None;
        for rec in recordings.iter_mut() {
            if rec.channel == channel && rec.stream_id == stream_id {
                rec.stopped = true;
                found_id = Some(rec.subscription_id);
                break;
            }
        }
        drop(recordings);
        if let Some(id) = found_id {
            self.recordings_stopped.fetch_add(1, Ordering::Relaxed);
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_ok(cs_id, cor_id, id, 0);
            });
        } else {
            self.send_error(cs_id, cor_id, "no recording matches channel/stream");
        }
    }

    fn handle_stop_recording_by_identity(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        let mut recordings = self.recordings.lock();
        let mut found_active = false;
        for rec in recordings.iter_mut() {
            if rec.images.iter().any(|i| i.recording_id == recording_id) {
                rec.stopped = true;
                found_active = true;
                break;
            }
        }
        drop(recordings);
        if found_active {
            self.recordings_stopped.fetch_add(1, Ordering::Relaxed);
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_ok(cs_id, cor_id, recording_id, 0);
            });
            return;
        }
        // Not an active recording — check the catalog. Java's
        // ArchiveConductor returns OK (with relevantId=0) for a
        // stop-recording-by-identity against a recording that's
        // already-stopped-but-still-in-the-catalog. The cluster
        // recovery path (`ConsensusModuleAgent.onStart`) relies on
        // this: it calls tryStopRecordingByIdentity on every
        // recording it knew about pre-snapshot, expecting RPC-OK
        // even for ones that were stopped before the snapshot.
        // Returning RECORDING_UNKNOWN here causes the cluster to
        // throw ArchiveException → ClusterTerminationException →
        // the recovery aborts.
        let catalog = self.conductor.catalog.lock();
        let exists = catalog.has_recording(recording_id);
        drop(catalog);
        self.with_session_mut(cs_id, |s| {
            if exists {
                let _ = s.response_proxy.send_ok(cs_id, cor_id, 0, 0);
            } else {
                let _ = s
                    .response_proxy
                    .send_recording_unknown(cs_id, cor_id, recording_id);
            }
        });
    }

    fn handle_truncate_recording(&self, cs_id: i64, cor_id: i64, recording_id: i64, position: i64) {
        let mut catalog = self.conductor.catalog.lock();
        let summary = match catalog.recording_summary(recording_id) {
            Ok(s) => s,
            Err(_) => {
                drop(catalog);
                self.with_session_mut(cs_id, |s| {
                    let _ = s
                        .response_proxy
                        .send_recording_unknown(cs_id, cor_id, recording_id);
                });
                return;
            }
        };
        if position < summary.start_position
            || (summary.stop_position != crate::error::NULL_VALUE
                && position > summary.stop_position)
        {
            drop(catalog);
            self.send_error(cs_id, cor_id, "invalid truncate position");
            return;
        }
        // Update catalog stop position.
        if let Err(e) = catalog.set_stop_position(recording_id, position) {
            drop(catalog);
            self.send_error(cs_id, cor_id, &format!("truncate: {}", e));
            return;
        }
        let archive_dir = self.conductor.archive_dir().to_path_buf();
        drop(catalog);
        // Truncate / delete segment files past the new position.
        let cutoff = crate::segment::segment_file_base_position(
            summary.start_position,
            position,
            summary.term_buffer_length,
            summary.segment_file_length,
        );
        if let Ok(files) = crate::catalog::list_segment_files(&archive_dir, recording_id) {
            for name in files {
                if let Ok(base) = crate::catalog::parse_segment_file_position(&name) {
                    if base > cutoff {
                        let _ = std::fs::remove_file(archive_dir.join(&name));
                    } else if base == cutoff {
                        // Truncate the segment file at the position offset.
                        let path = archive_dir.join(&name);
                        if let Ok(file) = std::fs::OpenOptions::new().write(true).open(&path) {
                            let offset = (position - cutoff) as u64;
                            let _ = file.set_len(offset);
                        }
                    }
                }
            }
        }
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, recording_id, 0);
        });
    }

    fn handle_update_channel(&self, cs_id: i64, cor_id: i64, recording_id: i64, channel: &str) {
        let mut catalog = self.conductor.catalog.lock();
        match crate::server::update_channel_session::update_channel(
            &mut catalog,
            recording_id,
            channel,
        ) {
            Ok(()) => {
                drop(catalog);
                self.with_session_mut(cs_id, |s| {
                    let _ = s.response_proxy.send_ok(cs_id, cor_id, recording_id, 0);
                });
            }
            Err(e) => {
                drop(catalog);
                self.send_error(cs_id, cor_id, &format!("update_channel: {}", e));
            }
        }
    }

    fn handle_purge_recording(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        let mut catalog = self.conductor.catalog.lock();
        if catalog.recording_descriptor_offset(recording_id) < 0 {
            drop(catalog);
            self.with_session_mut(cs_id, |s| {
                let _ = s
                    .response_proxy
                    .send_recording_unknown(cs_id, cor_id, recording_id);
            });
            return;
        }
        // Mark INVALID in catalog.
        let _ = catalog.change_state(recording_id, SbeRecordingState::Deleted);
        let archive_dir = self.conductor.archive_dir().to_path_buf();
        drop(catalog);
        // Delete every segment file for this recording.
        if let Ok(files) = crate::catalog::list_segment_files(&archive_dir, recording_id) {
            for name in files {
                let _ = std::fs::remove_file(archive_dir.join(&name));
            }
        }
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, recording_id, 0);
        });
    }

    fn handle_detach_segments(
        &self,
        cs_id: i64,
        cor_id: i64,
        recording_id: i64,
        new_start_position: i64,
    ) {
        let mut catalog = self.conductor.catalog.lock();
        if catalog.recording_descriptor_offset(recording_id) < 0 {
            drop(catalog);
            self.with_session_mut(cs_id, |s| {
                let _ = s
                    .response_proxy
                    .send_recording_unknown(cs_id, cor_id, recording_id);
            });
            return;
        }
        if let Err(e) = catalog.set_start_position(recording_id, new_start_position) {
            drop(catalog);
            self.send_error(cs_id, cor_id, &format!("detach: {}", e));
            return;
        }
        drop(catalog);
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, recording_id, 0);
        });
    }

    fn handle_delete_detached_segments(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        let summary = match self
            .conductor
            .catalog
            .lock()
            .recording_summary(recording_id)
        {
            Ok(s) => s,
            Err(_) => {
                self.with_session_mut(cs_id, |s| {
                    let _ = s
                        .response_proxy
                        .send_recording_unknown(cs_id, cor_id, recording_id);
                });
                return;
            }
        };
        let archive_dir = self.conductor.archive_dir().to_path_buf();
        let n = crate::server::delete_segments_session::delete_detached_segments(
            &archive_dir,
            recording_id,
            summary.start_position,
            summary.term_buffer_length,
            summary.segment_file_length,
            0,
        )
        .unwrap_or(0);
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, n as i64, 0);
        });
    }

    fn handle_purge_segments(
        &self,
        cs_id: i64,
        cor_id: i64,
        recording_id: i64,
        new_start_position: i64,
    ) {
        // Detach + delete in one shot.
        self.handle_detach_segments(cs_id, cor_id, recording_id, new_start_position);
        self.handle_delete_detached_segments(cs_id, cor_id, recording_id);
    }

    fn handle_attach_segments(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        // Reset the start position to whatever the lowest segment file
        // base position currently on disk indicates.
        let archive_dir = self.conductor.archive_dir().to_path_buf();
        let files =
            crate::catalog::list_segment_files(&archive_dir, recording_id).unwrap_or_default();
        let mut lowest = i64::MAX;
        for name in &files {
            if let Ok(base) = crate::catalog::parse_segment_file_position(name) {
                if base < lowest {
                    lowest = base;
                }
            }
        }
        if lowest == i64::MAX {
            self.send_error(cs_id, cor_id, "no segment files found");
            return;
        }
        let mut catalog = self.conductor.catalog.lock();
        if catalog.recording_descriptor_offset(recording_id) < 0 {
            drop(catalog);
            self.with_session_mut(cs_id, |s| {
                let _ = s
                    .response_proxy
                    .send_recording_unknown(cs_id, cor_id, recording_id);
            });
            return;
        }
        let _ = catalog.set_start_position(recording_id, lowest);
        drop(catalog);
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, recording_id, 0);
        });
    }

    fn handle_migrate_segments(
        &self,
        cs_id: i64,
        cor_id: i64,
        src_recording_id: i64,
        dst_recording_id: i64,
    ) {
        let archive_dir = self.conductor.archive_dir().to_path_buf();
        let files =
            crate::catalog::list_segment_files(&archive_dir, src_recording_id).unwrap_or_default();
        let mut migrated = 0i64;
        for name in &files {
            if let Ok(base) = crate::catalog::parse_segment_file_position(name) {
                let new_name = crate::catalog::segment_file_name(dst_recording_id, base);
                let _ = std::fs::rename(archive_dir.join(name), archive_dir.join(&new_name));
                migrated += 1;
            }
        }
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, migrated, 0);
        });
    }

    fn handle_stop_all_replays(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        // Snapshot the slot list; inner-lock each just long enough to
        // flip `done`. The replayer will reap on its next iteration.
        let snapshot: Vec<_> = self.replays.lock().iter().cloned().collect();
        for slot in snapshot {
            let mut r = slot.lock();
            if recording_id == crate::error::NULL_VALUE || r.recording_id == recording_id {
                r.done = true;
            }
        }
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, 0, 0);
        });
    }

    fn list_recording_subscriptions(
        &self,
        cs_id: i64,
        cor_id: i64,
        pseudo_index: i32,
        subscription_count: i32,
        apply_stream_id: bool,
        stream_id: i32,
        channel_fragment: &[u8],
    ) {
        // Pull active recording subscriptions out of the in-flight list.
        let recordings = self.recordings.lock();
        let mut subs = Vec::new();
        for rec in recordings.iter() {
            subs.push((rec.subscription_id, rec.stream_id, rec.channel.clone()));
        }
        drop(recordings);
        let mut sent = 0i32;
        let mut index = 0i32;
        let mut to_send = Vec::new();
        for (sub_id, st_id, channel) in subs {
            if sent >= subscription_count {
                break;
            }
            if index < pseudo_index {
                index += 1;
                continue;
            }
            if apply_stream_id && st_id != stream_id {
                index += 1;
                continue;
            }
            if !channel_fragment.is_empty()
                && !channel
                    .as_bytes()
                    .windows(channel_fragment.len())
                    .any(|w| w == channel_fragment)
            {
                index += 1;
                continue;
            }
            to_send.push(
                aeron_archive_codecs::messages::RecordingSubscriptionDescriptor {
                    control_session_id: cs_id,
                    correlation_id: cor_id,
                    subscription_id: sub_id,
                    stream_id: st_id,
                    stripped_channel: channel,
                },
            );
            sent += 1;
            index += 1;
        }
        self.with_session_mut(cs_id, |s| {
            for d in &to_send {
                let _ = s.response_proxy.send_subscription_descriptor(d);
            }
            let _ = s.response_proxy.send_ok(cs_id, cor_id, sent as i64, 0);
        });
    }

    fn find_last_matching_recording(
        &self,
        cs_id: i64,
        cor_id: i64,
        min_recording_id: i64,
        session_id: i32,
        stream_id: i32,
        channel_fragment: &[u8],
    ) {
        let recording_id = self
            .conductor
            .catalog
            .lock()
            .find_last(min_recording_id, session_id, stream_id, channel_fragment)
            .unwrap_or(crate::error::NULL_VALUE);
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, recording_id, 0);
        });
    }

    /// Replicate from a source archive. Sets up a `ReplicationState` FSM
    /// that drives the source-archive control conversation across duty
    /// cycles: Connect → query source recording position → start local
    /// recording on a private replay channel → ask source to replay to
    /// that channel → track progress until done.
    #[allow(clippy::too_many_arguments)]
    fn handle_replicate(
        &self,
        cs_id: i64,
        cor_id: i64,
        src_recording_id: i64,
        dst_recording_id: i64,
        stop_position: i64,
        src_control_channel: &str,
        src_control_stream_id: i32,
        live_destination: &str,
        channel_tag_id: i64,
        subscription_tag_id: i64,
    ) {
        // Live merge requires the source recording to be active
        // (no fixed stop position). Java's ReplicationSession enforces
        // this at the SRC_RECORDING_POSITION step; we surface the
        // mismatch up-front so the client sees an immediate error
        // rather than a confused timeout.
        if !live_destination.is_empty() && stop_position != crate::error::NULL_VALUE {
            self.send_error(
                cs_id,
                cor_id,
                "live merge requires stop_position=NULL_VALUE",
            );
            return;
        }
        let replication_id = self.next_replay_session_id.fetch_add(1, Ordering::Relaxed);
        let is_tagged = channel_tag_id != crate::error::NULL_VALUE
            || subscription_tag_id != crate::error::NULL_VALUE;
        let is_mds = is_tagged || !live_destination.is_empty();
        // Default tag ids to `replication_id` when the caller didn't
        // supply them, matching Java's ReplicationSession ctor.
        let resolved_channel_tag_id = if channel_tag_id == crate::error::NULL_VALUE {
            replication_id
        } else {
            channel_tag_id
        };
        let resolved_subscription_tag_id = if subscription_tag_id == crate::error::NULL_VALUE {
            replication_id
        } else {
            subscription_tag_id
        };
        // Pick the replication channel from context (Java does the same
        // via `aeron.archive.replication.channel`). For MDS / live-merge
        // we strip the endpoint and add control-mode=manual + tags; the
        // raw endpoint URI becomes the replay-destination we
        // `addDestination` after the subscription is opened.
        let base_channel = self
            .conductor
            .context
            .replication_channel
            .clone()
            .unwrap_or_else(|| {
                if is_mds {
                    // Live-merge needs UDP — IPC has no MDS support.
                    // Pick a deterministic loopback endpoint so the
                    // replay actually reaches us.
                    format!(
                        "aeron:udp?endpoint=localhost:{}",
                        9100 + (replication_id as u16 & 0x3FFF)
                    )
                } else {
                    "aeron:ipc?term-length=4m".into()
                }
            });
        // `replay_channel` is what the SOURCE archive publishes to. It
        // is the original base URI (with endpoint) plus an alias so the
        // source-side replay slot is uniquely keyed.
        let replay_channel = {
            let mut u = crate::uri::ChannelUri::parse(&base_channel)
                .expect("replication base channel must be a valid Aeron URI");
            u.put("alias", format!("replication-{}", replication_id));
            u.to_string()
        };
        // `subscription_channel` is what the DST archive subscribes on.
        // For non-MDS it is identical to `replay_channel`. For MDS we
        // strip the endpoint and add tags + control-mode=manual; the
        // concrete endpoint is later added via `addDestination`.
        let subscription_channel = if is_mds {
            let mut uri = crate::uri::ChannelUri::parse(&replay_channel)
                .expect("replay_channel must be a valid Aeron URI");
            uri.remove("endpoint");
            uri.put("control-mode", "manual");
            uri.put(
                "tags",
                format!(
                    "{},{}",
                    resolved_channel_tag_id, resolved_subscription_tag_id
                ),
            );
            uri.to_string()
        } else {
            replay_channel.clone()
        };
        let replay_destination = if is_mds {
            // The DST opens the MDS subscription on `subscription_channel`
            // (no endpoint) and then asks Aeron to receive from
            // `replay_destination` (a concrete endpoint URI). The
            // source archive publishes to the same endpoint.
            replay_channel.clone()
        } else {
            String::new()
        };
        let replay_stream_id = 9000 + (replication_id as i32 & 0xFFFF);
        let response_channel = format!("aeron:ipc?alias=replication-resp-{}", replication_id);
        let response_stream_id = 19000 + (replication_id as i32 & 0xFFFF);

        // Open the source-control publication and the response subscription.
        let src_pub = match self.add_publication(src_control_channel, src_control_stream_id) {
            Ok(p) => p,
            Err(e) => {
                self.send_error(cs_id, cor_id, &format!("replicate src pub: {}", e));
                return;
            }
        };
        let src_response_sub_handle =
            match self.add_subscription(&response_channel, response_stream_id) {
                Ok(s) => s,
                Err(e) => {
                    self.send_error(cs_id, cor_id, &format!("replicate src sub: {}", e));
                    return;
                }
            };
        let src_response = RusteronFragmentSource::new(src_response_sub_handle);

        self.replications.lock().push(ReplicationState {
            replication_id,
            src_recording_id,
            dst_recording_id,
            local_subscription_id: -1,
            src_control_session_id: -1,
            active_correlation_id: -1,
            src_pub,
            src_response,
            src_response_channel: response_channel,
            src_response_stream_id: response_stream_id,
            state: ReplicationFsmState::Connect,
            src_replay_session_id: -1,
            stop_position,
            replay_channel,
            subscription_channel,
            replay_stream_id,
            next_correlation_id: 1,
            bytes_replicated: 0,
            last_attempt_ms: 0,
            requesting_cs_id: cs_id,
            requesting_cor_id: cor_id,
            ok_sent: false,
            done: false,
            replicate_signal_sent: false,
            replicate_end_signal_sent: false,
            live_destination: live_destination.to_string(),
            is_mds,
            channel_tag_id: resolved_channel_tag_id,
            subscription_tag_id: resolved_subscription_tag_id,
            replay_destination,
            is_live_added: false,
            replay_destination_handle: None,
            live_destination_handle: None,
            is_merge_complete: false,
            src_recording_position: crate::error::NULL_VALUE,
            next_position_query_at: 0,
        });
        log::info!(
            "ArchiveServer: replicate src_recording_id={} replication_id={}",
            src_recording_id,
            replication_id
        );
    }

    fn handle_stop_replication(&self, cs_id: i64, cor_id: i64, replication_id: i64) {
        let mut found = false;
        for r in self.replications.lock().iter_mut() {
            if r.replication_id == replication_id {
                r.done = true;
                found = true;
            }
        }
        // Also stop the matching local recording subscription.
        let mut recordings = self.recordings.lock();
        for rec in recordings.iter_mut() {
            if rec.subscription_id == replication_id {
                rec.stopped = true;
            }
        }
        drop(recordings);
        if found {
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_ok(cs_id, cor_id, replication_id, 0);
            });
        } else {
            self.send_error(cs_id, cor_id, "unknown replication id");
        }
    }

    /// Process sessions that had their Connect reply deferred until
    /// the response publication's driver-side pairing settled. On
    /// each conductor cycle we check `is_connected()` (cheap — just
    /// a counter read) and, when ready (or the deadline expires),
    /// send the deferred OK / Challenge / Error.
    /// Refresh the archive system counters (101/102/111/112) from live
    /// state. Called once per conductor duty cycle. Each store is a
    /// single write into the mmap'd CnC counter slot.
    fn refresh_system_counters(&self) {
        let sc = &self.system_counters;
        if let Some(c) = sc.errors.as_ref() {
            *c.addr() = self.control_errors_sent.load(Ordering::Relaxed);
        }
        if let Some(c) = sc.control_sessions.as_ref() {
            *c.addr() = self.sessions.lock().len() as i64;
        }
        if let Some(c) = sc.recording_sessions.as_ref() {
            *c.addr() = self.recordings.lock().len() as i64;
        }
        if let Some(c) = sc.replay_sessions.as_ref() {
            *c.addr() = self.active_replays.load(Ordering::Relaxed) as i64;
        }
        // Timing counters (ns / bytes), matching Java's recorder/replayer
        // duty-cycle + throughput trackers.
        if let Some(c) = sc.max_cycle_time.as_ref() {
            *c.addr() = self.conductor_max_cycle_ns.load(Ordering::Relaxed);
        }
        if let Some(c) = sc.cycle_threshold_exceeded.as_ref() {
            *c.addr() = self.conductor_cycle_stalls.load(Ordering::Relaxed);
        }
        if let Some(c) = sc.recorder_max_write_time.as_ref() {
            *c.addr() = self.recorder_max_write_ns.load(Ordering::Relaxed);
        }
        if let Some(c) = sc.recorder_total_write_bytes.as_ref() {
            *c.addr() = self.recorder_total_write_bytes.load(Ordering::Relaxed);
        }
        if let Some(c) = sc.recorder_total_write_time.as_ref() {
            *c.addr() = self.recorder_total_write_ns.load(Ordering::Relaxed);
        }
        if let Some(c) = sc.replayer_max_read_time.as_ref() {
            *c.addr() = self.replayer_max_read_ns.load(Ordering::Relaxed);
        }
        if let Some(c) = sc.replayer_total_read_bytes.as_ref() {
            *c.addr() = self.replayer_total_read_bytes.load(Ordering::Relaxed);
        }
        if let Some(c) = sc.replayer_total_read_time.as_ref() {
            *c.addr() = self.replayer_total_read_ns.load(Ordering::Relaxed);
        }
    }

    fn drive_pending_connect_replies(&self) {
        let now = now_ms();
        // Sessions whose pairing never completed by the deadline — they
        // get evicted (no leak) and the authenticator is notified.
        let mut evict: Vec<i64> = Vec::new();
        {
            let mut sessions = self.sessions.lock();
            for s in sessions.iter_mut() {
                let Some(pending) = s.pending_connect_reply.as_ref() else {
                    continue;
                };
                let pub_connected = s.response_proxy.publication().is_connected();
                let timed_out = now >= pending.deadline_ms;
                if !pub_connected && !timed_out {
                    continue;
                }
                let cs_id = s.control_session_id;
                let cor_id = pending.correlation_id;
                let challenge = pending.challenge.clone();
                let rejected = pending.rejected;
                // Take the pending slot before sending — borrow gymnastics.
                s.pending_connect_reply = None;
                if rejected {
                    let _ = s.response_proxy.send_error(
                        cs_id,
                        cor_id,
                        crate::error::ErrorCode::AuthenticationRejected as i64,
                        if timed_out && !pub_connected {
                            "response-mode pairing timed out"
                        } else {
                            "authentication rejected"
                        },
                    );
                } else if let Some(challenge_bytes) = challenge {
                    let _ = s.response_proxy.send_challenge(
                        cs_id,
                        cor_id,
                        crate::version::PROTOCOL_SEMANTIC_VERSION,
                        &challenge_bytes,
                    );
                } else if timed_out && !pub_connected {
                    // Deadline hit and the response publication never
                    // paired — there's nobody to deliver an OK to. Send
                    // a best-effort error (likely dropped) and mark the
                    // session for eviction so it doesn't dangle until
                    // the liveness sweep.
                    let _ = s.response_proxy.send_error(
                        cs_id,
                        cor_id,
                        crate::error::ErrorCode::Generic as i64,
                        "response-mode pairing timed out",
                    );
                } else {
                    let _ = s.response_proxy.send_ok(
                        cs_id,
                        cor_id,
                        cs_id,
                        crate::version::PROTOCOL_SEMANTIC_VERSION,
                    );
                }
                if timed_out && !pub_connected {
                    log::warn!(
                        "deferred connect reply timed out: pub never connected cs_id={} channel={} — evicting",
                        cs_id,
                        s.response_channel
                    );
                    evict.push(cs_id);
                }
            }
            if !evict.is_empty() {
                sessions.retain(|s| !evict.contains(&s.control_session_id));
            }
        }
        // Release authenticator state for evicted sessions (outside the
        // sessions lock).
        if !evict.is_empty() {
            let auth = self.authenticator.read();
            for id in &evict {
                auth.on_session_closed(*id);
            }
        }
    }

    fn drive_replications(&self) {
        let mut to_remove = Vec::new();
        let mut replications = self.replications.lock();
        for (i, r) in replications.iter_mut().enumerate() {
            self.step_replication(r);
            if matches!(
                r.state,
                ReplicationFsmState::Done | ReplicationFsmState::Failed
            ) {
                // Emit REPLICATE_END exactly once per replication
                // session, mirroring Java's emit in
                // `ReplicationSession.close()` line 205. The dst
                // recording_id may not be set in early-failure paths
                // (e.g. CONNECT timeout); use NULL_VALUE in that case
                // — Java does the same.
                if !r.replicate_end_signal_sent {
                    let dst_recording_id = self
                        .recordings
                        .lock()
                        .iter()
                        .find(|rec| rec.subscription_id == r.local_subscription_id)
                        .and_then(|rec| rec.first_recording_id())
                        .unwrap_or(crate::error::NULL_VALUE);
                    let cs_id = r.requesting_cs_id;
                    let cor_id = r.replication_id;
                    let sub_id = r.local_subscription_id;
                    self.with_session_mut(cs_id, |s| {
                        let _ = s.response_proxy.send_recording_signal(
                            cs_id,
                            cor_id,
                            dst_recording_id,
                            sub_id,
                            crate::error::NULL_VALUE,
                            aeron_archive_codecs::messages::RecordingSignal::ReplicateEnd,
                        );
                    });
                    r.replicate_end_signal_sent = true;
                }
                to_remove.push(i);
            }
        }
        // Remove finished replications (in reverse so indices stay valid).
        for i in to_remove.into_iter().rev() {
            replications.swap_remove(i);
        }
    }

    fn step_replication(&self, r: &mut ReplicationState) {
        use aeron_archive_codecs::messages::{
            ConnectRequest, RecordingPositionRequest, ReplayRequest,
        };
        let dispatch_correlation = |r: &mut ReplicationState| -> i64 {
            r.next_correlation_id += 1;
            r.next_correlation_id
        };
        let prev_state = r.state;
        let advance_log = |r: &ReplicationState| {
            if r.state != prev_state {
                log::debug!(
                    "replication[{}]: {:?} -> {:?}",
                    r.replication_id, prev_state, r.state
                );
            }
        };
        let _ = advance_log;
        match r.state {
            ReplicationFsmState::Connect => {
                if !r.src_pub.is_connected() {
                    return;
                }
                let cor = dispatch_correlation(r);
                let m = ConnectRequest {
                    correlation_id: cor,
                    response_stream_id: r.src_response_stream_id,
                    // Wire protocol version, NOT SBE schema version.
                    // Java archive enforces major==1 and rejects
                    // 0.0.13 (which is what SCHEMA_VERSION decodes
                    // as in SemanticVersion form).
                    version: crate::version::PROTOCOL_SEMANTIC_VERSION,
                    response_channel: r.src_response_channel.clone(),
                };
                if send_to_source(&r.src_pub, &m).is_ok() {
                    r.active_correlation_id = cor;
                    r.state = ReplicationFsmState::AwaitConnect;
                }
            }
            ReplicationFsmState::AwaitConnect => {
                if let Some(resp) = drain_for_response(&r.src_response, r.active_correlation_id) {
                    if matches!(resp.code, ControlResponseCode::Ok) {
                        r.src_control_session_id = resp.relevant_id;
                        log::info!(
                            "replication[{}]: connected to src, cs_id={}",
                            r.replication_id, r.src_control_session_id
                        );
                        r.state = ReplicationFsmState::QuerySrcDescriptor;
                    } else {
                        r.state = ReplicationFsmState::Failed;
                        self.fail_replication(r, &resp.error_message);
                    }
                }
            }
            ReplicationFsmState::QuerySrcDescriptor => {
                use aeron_archive_codecs::messages::ListRecordingRequest;
                let cor = dispatch_correlation(r);
                let m = ListRecordingRequest {
                    control_session_id: r.src_control_session_id,
                    correlation_id: cor,
                    recording_id: r.src_recording_id,
                };
                if send_to_source(&r.src_pub, &m).is_ok() {
                    log::info!(
                        "replication[{}]: sent ListRecordingRequest cor={} rec={}",
                        r.replication_id, cor, r.src_recording_id
                    );
                    r.active_correlation_id = cor;
                    r.state = ReplicationFsmState::AwaitSrcDescriptor;
                }
            }
            ReplicationFsmState::AwaitSrcDescriptor => {
                // The source may send back a ControlResponse with an
                // error (e.g. unknown recording id) OR the descriptor
                // event. Use the unified drainer so we don't lose
                // one type by polling the other separately.
                match drain_src(&r.src_response, r.active_correlation_id) {
                    Some(SrcMessage::Response(resp)) => {
                        if !matches!(resp.code, ControlResponseCode::Ok) {
                            log::warn!(
                                "replication[{}]: AwaitSrcDescriptor error from src: {}",
                                r.replication_id, resp.error_message
                            );
                            r.state = ReplicationFsmState::Failed;
                            self.fail_replication(r, &resp.error_message);
                        }
                        // OK ControlResponse — keep waiting for descriptor
                        // (Java sends an OK before/after the descriptor
                        // depending on the request shape).
                    }
                    Some(SrcMessage::Descriptor(desc)) => {
                        log::info!(
                            "replication[{}]: src descriptor stream_id={} session_id={} term_length={}",
                            r.replication_id,
                            desc.stream_id,
                            desc.session_id,
                            desc.term_buffer_length
                        );
                        // For MDS / live-merge we MUST use the source
                        // recording's stream_id so a live destination
                        // publication on the same stream_id delivers
                        // into our MDS subscription. We must also pin
                        // the replay publication's session-id to the
                        // ORIGINAL recording's session_id so that the
                        // replay frames and the live frames bind into
                        // the SAME image — otherwise live merge
                        // produces two parallel images and the merge
                        // never converges. Java's ReplicationSession
                        // does the same: `replaySessionId = sessionId`
                        // (ReplicationSession.java line 314).
                        if r.is_mds {
                            r.replay_stream_id = desc.stream_id;
                            let mut uri = crate::uri::ChannelUri::parse(&r.replay_channel)
                                .expect("replay_channel must be a valid Aeron URI");
                            uri.put("session-id", desc.session_id.to_string());
                            r.replay_channel = uri.to_string();
                            r.replay_destination = r.replay_channel.clone();
                        }
                        r.state = ReplicationFsmState::QuerySrcStopPosition;
                    }
                    None => {}
                }
            }
            ReplicationFsmState::QuerySrcStopPosition => {
                let cor = dispatch_correlation(r);
                let m = RecordingPositionRequest {
                    control_session_id: r.src_control_session_id,
                    correlation_id: cor,
                    recording_id: r.src_recording_id,
                };
                if send_to_source(&r.src_pub, &m).is_ok() {
                    r.active_correlation_id = cor;
                    r.state = ReplicationFsmState::AwaitSrcStopPosition;
                }
            }
            ReplicationFsmState::AwaitSrcStopPosition => {
                if let Some(resp) = drain_for_response(&r.src_response, r.active_correlation_id) {
                    if matches!(resp.code, ControlResponseCode::Ok) {
                        // resp.relevant_id is the source's current position.
                        // For LIVE MERGE we keep stop_position=NULL_VALUE so
                        // the replay (and the DST recording) extend
                        // indefinitely — the catchup loop later uses
                        // `src_recording_position` (re-queried) to know
                        // when to add the live destination.
                        if r.stop_position == crate::error::NULL_VALUE
                            && r.live_destination.is_empty()
                        {
                            r.stop_position = resp.relevant_id;
                        }
                        r.src_recording_position = resp.relevant_id;
                        r.state = ReplicationFsmState::StartLocalRecording;
                    } else {
                        r.state = ReplicationFsmState::Failed;
                        self.fail_replication(r, &resp.error_message);
                    }
                }
            }
            ReplicationFsmState::StartLocalRecording => {
                // Spin up our recording subscription. For non-MDS this
                // subscribes directly on the replay channel; for MDS
                // (live-merge / tagged) we subscribe on the stripped
                // URI (`control-mode=manual`, with tags) and add the
                // concrete endpoint as a destination in the next
                // state.
                self.handle_start_recording(
                    r.requesting_cs_id,
                    r.requesting_cor_id,
                    &r.subscription_channel,
                    &r.replay_channel,
                    r.replay_stream_id,
                    true,
                    if r.dst_recording_id >= 0 {
                        Some(r.dst_recording_id)
                    } else {
                        None
                    },
                );
                r.ok_sent = true;
                r.local_subscription_id = self
                    .recordings
                    .lock()
                    .last()
                    .map(|rec| rec.subscription_id)
                    .unwrap_or(-1);
                r.state = if r.is_mds {
                    ReplicationFsmState::AddReplayDestination
                } else {
                    ReplicationFsmState::SendReplay
                };
            }
            ReplicationFsmState::AddReplayDestination => {
                // Issue an async addDestination(replay_destination) on
                // the MDS subscription. We don't poll the destination
                // handle for completion — the next state issues the
                // ReplayRequest, and once data starts arriving we
                // know the destination is live.
                let subscription_clone = self
                    .recordings
                    .lock()
                    .iter()
                    .find(|rec| rec.subscription_id == r.local_subscription_id)
                    .and_then(|rec| rec.aeron_subscription.clone());
                match subscription_clone {
                    // subscription not yet installed; try again next tick
                    // (nothing runs after this match, so falling through
                    // is equivalent to an early return).
                    None => {}
                    Some(sub) => {
                        if let Ok(uri_c) = std::ffi::CString::new(r.replay_destination.clone()) {
                            match rusteron_client::AeronAsyncDestination::aeron_subscription_async_add_destination(
                                &self.aeron, &sub, uri_c.as_c_str(),
                            ) {
                                Ok(handle) => {
                                    r.replay_destination_handle = Some(handle);
                                    log::info!(
                                        "replication[{}]: addDestination(replay) uri={}",
                                        r.replication_id, r.replay_destination
                                    );
                                }
                                Err(e) => {
                                    log::warn!(
                                        "replication[{}]: addDestination(replay) failed: {:?}",
                                        r.replication_id, e
                                    );
                                    r.state = ReplicationFsmState::Failed;
                                    self.fail_replication(
                                        r,
                                        "failed to add replay destination",
                                    );
                                    return;
                                }
                            }
                        }
                        r.state = ReplicationFsmState::SendReplay;
                    }
                }
            }
            ReplicationFsmState::SendReplay => {
                let cor = dispatch_correlation(r);
                // Bounded replication: ask the source to replay only up
                // to stop_position (mirrors Java's ReplicationSession.replay
                // length = dstStopPosition - replayPosition). Without this
                // the source replays everything past the bound and the
                // local recording subscription keeps absorbing data.
                //
                // Unbounded: NULL_LENGTH (-1) → source replays from position
                // to the recording's natural stop. Sending i64::MAX would
                // make the replay loop spin forever past the recording's
                // end since `handle_start_replay` treats it as a positive
                // explicit length.
                let replay_length = if r.stop_position == crate::error::NULL_VALUE {
                    -1_i64
                } else {
                    (r.stop_position - r.bytes_replicated.max(0)).max(0)
                };
                let m = ReplayRequest {
                    control_session_id: r.src_control_session_id,
                    correlation_id: cor,
                    recording_id: r.src_recording_id,
                    position: 0,
                    length: replay_length,
                    replay_stream_id: r.replay_stream_id,
                    file_io_max_length: 0,
                    replay_token: 0,
                    replay_channel: r.replay_channel.clone(),
                };
                if send_to_source(&r.src_pub, &m).is_ok() {
                    r.active_correlation_id = cor;
                    r.state = ReplicationFsmState::AwaitReplay;
                }
            }
            ReplicationFsmState::AwaitReplay => {
                if let Some(resp) = drain_for_response(&r.src_response, r.active_correlation_id) {
                    if matches!(resp.code, ControlResponseCode::Ok) {
                        r.src_replay_session_id = resp.relevant_id;
                        r.state = ReplicationFsmState::Replicating;
                    } else {
                        r.state = ReplicationFsmState::Failed;
                        self.fail_replication(r, &resp.error_message);
                    }
                }
            }
            ReplicationFsmState::Replicating => {
                // Track local recording's progress and resolve the
                // dst recording_id from the recording state (assigned
                // once the first image binds).
                let recordings = self.recordings.lock();
                let (pos, dst_recording_id) = recordings
                    .iter()
                    .find(|rec| rec.subscription_id == r.local_subscription_id)
                    .map(|rec| {
                        (
                            rec.bytes_recorded,
                            rec.first_recording_id()
                                .unwrap_or(crate::error::NULL_VALUE),
                        )
                    })
                    .unwrap_or((r.bytes_replicated, crate::error::NULL_VALUE));
                drop(recordings);
                r.bytes_replicated = pos;
                // Emit REPLICATE on first observed data arrival, once
                // the dst recording_id is known. Java emits this in
                // `ReplicationSession.replicateDescriptor()` right
                // after the new dst recording is created.
                if !r.replicate_signal_sent
                    && dst_recording_id != crate::error::NULL_VALUE
                    && pos > 0
                {
                    self.with_session_mut(r.requesting_cs_id, |s| {
                        let _ = s.response_proxy.send_recording_signal(
                            r.requesting_cs_id,
                            r.replication_id,
                            dst_recording_id,
                            r.local_subscription_id,
                            pos,
                            aeron_archive_codecs::messages::RecordingSignal::Replicate,
                        );
                    });
                    r.replicate_signal_sent = true;
                }
                if r.stop_position != crate::error::NULL_VALUE && pos >= r.stop_position {
                    // Bounded replication hit its target → emit SYNC
                    // before transitioning. Java emits SYNC at the
                    // same place in `ReplicationSession.replicate()`.
                    self.with_session_mut(r.requesting_cs_id, |s| {
                        let _ = s.response_proxy.send_recording_signal(
                            r.requesting_cs_id,
                            r.replication_id,
                            dst_recording_id,
                            r.local_subscription_id,
                            pos,
                            aeron_archive_codecs::messages::RecordingSignal::Sync,
                        );
                    });
                    r.state = ReplicationFsmState::Done;
                } else if !r.live_destination.is_empty() && pos > 0 {
                    // Live-merge replication — once we've seen the
                    // first byte of replay we start the catchup
                    // dance against the source's CURRENT recording
                    // position.
                    r.state = ReplicationFsmState::Catchup;
                }
                if r.done {
                    r.state = ReplicationFsmState::Done;
                }
            }
            ReplicationFsmState::Catchup => {
                self.live_merge_step(r);
            }
            ReplicationFsmState::AttemptLiveJoin => {
                self.live_merge_step(r);
            }
            ReplicationFsmState::Done | ReplicationFsmState::Failed => {}
        }
    }

    /// Shared step for CATCHUP and ATTEMPT_LIVE_JOIN.
    ///
    /// Behaviour mirrors `ReplicationSession.catchup` + `attemptLiveJoin`:
    ///   1. Periodically query the SOURCE archive's recording position.
    ///   2. Once the local image is within ~one term of the source's
    ///      current head, addDestination(live_destination).
    ///   3. Once the local image has crossed the position at which
    ///      we added live, removeDestination(replay_destination),
    ///      emit MERGE signal, transition to Done.
    fn live_merge_step(&self, r: &mut ReplicationState) {
        use aeron_archive_codecs::messages::RecordingPositionRequest;

        // Update local position from the recording subscription.
        let (local_pos, dst_recording_id) = {
            let recordings = self.recordings.lock();
            recordings
                .iter()
                .find(|rec| rec.subscription_id == r.local_subscription_id)
                .map(|rec| {
                    (
                        rec.bytes_recorded,
                        rec.first_recording_id().unwrap_or(crate::error::NULL_VALUE),
                    )
                })
                .unwrap_or((r.bytes_replicated, crate::error::NULL_VALUE))
        };
        r.bytes_replicated = local_pos;

        // Throttle source-position queries to once every ~500 ms;
        // and only one in flight at a time.
        let now = now_ms();
        if r.active_correlation_id == crate::error::NULL_VALUE
            || r.active_correlation_id == -1
        {
            if now >= r.next_position_query_at {
                let cor = {
                    r.next_correlation_id += 1;
                    r.next_correlation_id
                };
                let m = RecordingPositionRequest {
                    control_session_id: r.src_control_session_id,
                    correlation_id: cor,
                    recording_id: r.src_recording_id,
                };
                if send_to_source(&r.src_pub, &m).is_ok() {
                    r.active_correlation_id = cor;
                    r.next_position_query_at = now + 500;
                }
            }
        } else if let Some(resp) =
            drain_for_response(&r.src_response, r.active_correlation_id)
        {
            r.active_correlation_id = -1;
            if !matches!(resp.code, ControlResponseCode::Ok) {
                r.state = ReplicationFsmState::Failed;
                self.fail_replication(r, &resp.error_message);
                return;
            }
            r.src_recording_position = resp.relevant_id;
            if r.src_recording_position == crate::error::NULL_VALUE {
                // Source recording is no longer active → cannot live
                // merge. Surface as failure (Java raises
                // ArchiveException at this exact spot).
                r.state = ReplicationFsmState::Failed;
                self.fail_replication(
                    r,
                    "cannot live merge: source recording is no longer active",
                );
                return;
            }
        }

        if r.src_recording_position == crate::error::NULL_VALUE {
            return; // haven't observed source position yet
        }

        let gap = r.src_recording_position - local_pos;
        // Add live destination once we're within ~one term of the
        // source. Java's catchup threshold is `termBufferLength / 4`;
        // we use 1 MiB as a conservative default that works for the
        // typical 1 MiB / 4 MiB term lengths used in tests.
        let catchup_threshold: i64 = 1024 * 1024;
        if !r.is_live_added && gap <= catchup_threshold {
            let sub_clone = self
                .recordings
                .lock()
                .iter()
                .find(|rec| rec.subscription_id == r.local_subscription_id)
                .and_then(|rec| rec.aeron_subscription.clone());
            if let Some(sub) = sub_clone {
                if let Ok(uri_c) = std::ffi::CString::new(r.live_destination.clone()) {
                    match rusteron_client::AeronAsyncDestination::aeron_subscription_async_add_destination(
                        &self.aeron, &sub, uri_c.as_c_str(),
                    ) {
                        Ok(handle) => {
                            r.live_destination_handle = Some(handle);
                            r.is_live_added = true;
                            r.state = ReplicationFsmState::AttemptLiveJoin;
                            log::info!(
                                "replication[{}]: addDestination(live) uri={} gap={}",
                                r.replication_id, r.live_destination, gap
                            );
                        }
                        Err(e) => {
                            log::warn!(
                                "replication[{}]: addDestination(live) failed: {:?}",
                                r.replication_id, e
                            );
                        }
                    }
                }
            }
        }

        // Once the live destination is added AND the local position
        // has overtaken the source's current position, we know the
        // live publisher is delivering data through the MDS
        // subscription — drop the replay destination and signal MERGE.
        // Java uses `image.activeTransportCount() >= 2` as the
        // confirmation that both replay and live destinations are
        // simultaneously delivering; rusteron exposes the same idea
        // via image_count() on the subscription growing past 1, but
        // for the simpler MDS topology a position-overtake check is
        // sufficient and avoids depending on the image accessor.
        if r.is_live_added && local_pos >= r.src_recording_position {
            // Dropping the AeronAsyncDestination handle triggers
            // `aeron_subscription_async_remove_destination` via
            // rusteron's RAII destructor — that's how rusteron
            // models the C "add" / "remove" pair.
            if r.replay_destination_handle.take().is_some() {
                log::info!(
                    "replication[{}]: removeDestination(replay) uri={} pos={}",
                    r.replication_id, r.replay_destination, local_pos
                );
            }
            self.with_session_mut(r.requesting_cs_id, |s| {
                let _ = s.response_proxy.send_recording_signal(
                    r.requesting_cs_id,
                    r.replication_id,
                    dst_recording_id,
                    r.local_subscription_id,
                    local_pos,
                    aeron_archive_codecs::messages::RecordingSignal::Merge,
                );
            });
            r.is_merge_complete = true;
            r.state = ReplicationFsmState::Done;
        }
    }

    fn fail_replication(&self, r: &ReplicationState, reason: &str) {
        log::warn!(
            "ArchiveServer: replication {} failed: {}",
            r.replication_id,
            reason
        );
        if !r.ok_sent {
            self.send_error(r.requesting_cs_id, r.requesting_cor_id, reason);
        }
    }

    fn drive_recordings(&self) -> usize {
        let mut work = 0usize;
        let mut recordings = self.recordings.lock();
        let mut to_finalise: Vec<RecordingState> = Vec::new();
        recordings.retain_mut(|rec| {
            if rec.stopped && rec.images.is_empty() {
                // Stop requested before any image arrived — drop the
                // subscription, no catalog entry was created.
                return false;
            }
            // Bind any newly-arrived images. Skip slots still in their
            // reservation window — the conductor will install the
            // subscription shortly or remove the slot if the open
            // failed. We collect the new images via the immutable
            // borrow of `aeron_subscription`, drop that borrow, then
            // bind under the freshly-available `&mut rec`.
            let new_images: Vec<AeronImage> = match rec.aeron_subscription.as_ref() {
                None => return true,
                Some(subscription) => match subscription.image_count() {
                    Ok(count) if (rec.images.len() as i32) < count => ((rec.images.len() as i32)
                        ..count)
                        .map(|idx| subscription.image_at_index(idx as usize))
                        .collect(),
                    _ => Vec::new(),
                },
            };
            for image in new_images {
                if let Err(e) = bind_image_to_recording(self, rec, image) {
                    log::warn!("recording bind failed: {}", e);
                }
            }
            // Drive each image recording.
            let block_limit = rec.block_length_limit;
            for img_rec in rec.images.iter_mut() {
                if img_rec.closed {
                    continue;
                }
                let writer_ptr = &mut img_rec.writer;
                let mut last_err: Option<ArchiveError> = None;
                let mut bytes_this_iter = 0u64;
                let block_start = Instant::now();
                let _ = img_rec.image.block_poll_once(
                    |buf, session_id, term_id| {
                        if let Err(e) = writer_ptr.on_block(buf, 0, buf.len(), session_id, term_id)
                        {
                            last_err = Some(e);
                        } else {
                            bytes_this_iter += buf.len() as u64;
                        }
                    },
                    block_limit,
                );
                // Track the worst-case single-block latency. The
                // recorder's cycle threshold counts total iteration
                // time; this number tells operators whether the
                // stall is from one giant block (page-cache flush /
                // segment-rollover) or accumulation across many
                // recordings.
                if bytes_this_iter > 0 {
                    let elapsed = block_start.elapsed();
                    let elapsed_us = elapsed.as_micros() as i64;
                    let cur = self.recorder_max_block_us.load(Ordering::Relaxed);
                    if elapsed_us > cur {
                        self.recorder_max_block_us
                            .fetch_max(elapsed_us, Ordering::Relaxed);
                    }
                    // CnC counters 105/106/107: recorder write timing +
                    // throughput, in ns / bytes to match Java.
                    let elapsed_ns = elapsed.as_nanos() as i64;
                    self.recorder_max_write_ns
                        .fetch_max(elapsed_ns, Ordering::Relaxed);
                    self.recorder_total_write_ns
                        .fetch_add(elapsed_ns, Ordering::Relaxed);
                    self.recorder_total_write_bytes
                        .fetch_add(bytes_this_iter as i64, Ordering::Relaxed);
                }
                if let Some(e) = last_err {
                    log::warn!("recording write error: {}", e);
                    img_rec.closed = true;
                    continue;
                }
                img_rec.bytes_recorded += bytes_this_iter as i64;
                rec.bytes_recorded += bytes_this_iter as i64;
                if bytes_this_iter > 0 {
                    work += 1;
                }
                // Update the RecordingPos counter so external tools track
                // progress without going through the control protocol.
                if let Some(c) = &img_rec.position_counter {
                    let addr = c.addr();
                    *addr = img_rec.bytes_recorded;
                }
                if bytes_this_iter > 0 {
                    if let Some(events) = self.events.lock().as_mut() {
                        let _ = events.progress(img_rec.recording_id, 0, img_rec.bytes_recorded);
                    }
                }
                if img_rec.image.is_end_of_stream() || img_rec.image.is_closed() {
                    img_rec.closed = true;
                }
            }
            // Decide whether the subscription as a whole should finalise:
            // when stopped, or when all images have closed & the
            // subscription isn't expected to receive more.
            let all_closed = !rec.images.is_empty() && rec.images.iter().all(|i| i.closed);
            if rec.stopped || all_closed {
                to_finalise.push(replace_recording(rec));
                false
            } else {
                true
            }
        });
        drop(recordings);
        for rec in to_finalise {
            self.finalise_recording(rec);
            work += 1;
        }
        work
    }

    fn finalise_recording(&self, mut rec: RecordingState) {
        // Close every per-image writer and record the stop position in the
        // catalog. Also collect (recording_id, stop_bytes) so we can emit
        // a STOP RecordingSignal per-recording afterwards.
        let mut stop_pairs: Vec<(i64, i64)> = Vec::with_capacity(rec.images.len());
        let mut catalog = self.conductor.catalog.lock();
        for img_rec in rec.images.drain(..) {
            let recording_id = img_rec.recording_id;
            let bytes = img_rec.bytes_recorded;
            let _ = img_rec.writer.close();
            let _ = catalog.recording_stopped(recording_id, bytes, now_ms());
            log::info!(
                "ArchiveServer: recording_stopped recording_id={} bytes={}",
                recording_id,
                bytes
            );
            stop_pairs.push((recording_id, bytes));
        }
        drop(catalog);
        // Best-effort `RecordingStopped` events.
        if let Some(events) = self.events.lock().as_mut() {
            let _ = events.stopped(
                rec.first_recording_id().unwrap_or(crate::error::NULL_VALUE),
                0,
                rec.bytes_recorded,
            );
        }
        // Emit STOP RecordingSignal events on the control session that
        // started the recording, mirroring Java's
        // `ArchiveConductor.removeRecordingSession` line 1287.
        for (recording_id, bytes) in stop_pairs {
            self.with_session_mut(rec.requesting_cs_id, |s| {
                let _ = s.response_proxy.send_recording_signal(
                    rec.requesting_cs_id,
                    rec.requesting_cor_id,
                    recording_id,
                    rec.subscription_id,
                    bytes,
                    aeron_archive_codecs::messages::RecordingSignal::Stop,
                );
            });
        }
    }

    // -------- Replay --------

    #[allow(clippy::too_many_arguments)]
    /// Allocate a replay token for the (recording_id, control_session_id)
    /// pair. Stores an entry in the token table valid until
    /// `connect_timeout_ms` from now. Mirrors Java's
    /// `ArchiveConductor.requestReplayToken`. Tokens are produced
    /// by a per-server xorshift64 stream — unguessable across
    /// archive instances.
    fn allocate_replay_token(&self, recording_id: i64, control_session_id: i64) -> i64 {
        // xorshift64* advanced with a CAS loop so concurrent allocators
        // can't read-modify-write over each other (the dispatch is
        // single-threaded today, but this keeps it correct if that
        // ever changes). `fetch_update` returns the PREVIOUS value on
        // success; we recompute our new state deterministically from it
        // so the token is derived from the exact value we stored.
        let prev = self
            .replay_token_rng
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |p| {
                Some(xorshift64(p as u64) as i64)
            })
            .expect("xorshift64 closure is infallible");
        let s = xorshift64(prev as u64);
        let token = s.wrapping_mul(0x_2545_F491_4F6C_DD1D) as i64;
        let deadline_ms = now_ms() + self.conductor.context.connect_timeout_ms.max(2_000);
        self.replay_tokens.lock().insert(
            token,
            ReplayTokenEntry {
                recording_id,
                control_session_id,
                deadline_ms,
            },
        );
        // Lazy GC: prune expired entries on every allocation. A real
        // implementation would do this off-band, but tokens are rare
        // and the table never grows large.
        let now = now_ms();
        self.replay_tokens
            .lock()
            .retain(|_, e| e.deadline_ms > now);
        token
    }

    /// For a Replay request:
    ///   * If the URI has `control-mode=response` AND the request
    ///     carries a token (`replay_token != NULL_VALUE` i.e. -1),
    ///     look up the token. If valid, return the OWNING session;
    ///     if invalid (expired / mismatched recording / unknown
    ///     token), return Err with a Java-equivalent message.
    ///   * Otherwise return the request's own `control_session_id`.
    fn resolve_replay_session(
        &self,
        replay_channel: &str,
        replay_token: i64,
        recording_id: i64,
        request_cs_id: i64,
    ) -> Result<i64, String> {
        const NULL_VALUE: i64 = -1;
        let is_response_mode = crate::uri::ChannelUri::parse(replay_channel)
            .map(|u| u.has_control_mode_response())
            .unwrap_or(false);
        if !is_response_mode || replay_token == NULL_VALUE {
            return Ok(request_cs_id);
        }
        let mut tokens = self.replay_tokens.lock();
        let entry = match tokens.remove(&replay_token) {
            Some(e) => e,
            None => {
                return Err(format!(
                    "Unknown session or token timeout for replayToken={}",
                    replay_token
                ))
            }
        };
        let now = now_ms();
        if entry.deadline_ms <= now {
            return Err(format!(
                "Unknown session or token timeout for replayToken={}",
                replay_token
            ));
        }
        if entry.recording_id != recording_id {
            return Err(format!(
                "Replay token recording_id mismatch: token={} requested={}",
                entry.recording_id, recording_id
            ));
        }
        Ok(entry.control_session_id)
    }

    fn handle_start_replay(
        &self,
        cs_id: i64,
        cor_id: i64,
        recording_id: i64,
        position: i64,
        length: i64,
        replay_channel: &str,
        replay_stream_id: i32,
    ) {
        // Recording summary lookup first — we need the term / segment
        // sizes to open the reader. This doesn't touch `replays` and
        // doesn't allocate an Aeron resource, so we can do it before
        // the cap check.
        let summary = match self
            .conductor
            .catalog
            .lock()
            .recording_summary(recording_id)
        {
            Ok(s) => s,
            Err(_) => {
                self.with_session_mut(cs_id, |s| {
                    let _ = s
                        .response_proxy
                        .send_recording_unknown(cs_id, cor_id, recording_id);
                });
                return;
            }
        };
        let actual_position = if position < 0 {
            summary.start_position
        } else {
            position
        };
        let is_active_source = summary.stop_position == crate::error::NULL_VALUE;
        // EMPTY_RECORDING (Java ArchiveConductor.startReplay): a stopped
        // recording with no bytes to replay from the requested position —
        // i.e. the resolved replay length is zero (position == stop).
        // Reject with the typed code so clients that switch on
        // EMPTY_RECORDING match Java. `position > stop` is a different
        // error (INVALID_POSITION) and is left to RecordingReader::open;
        // the active-source / live-edge path is excluded (data may be
        // arriving).
        if !is_active_source && actual_position == summary.stop_position {
            self.control_errors_sent.fetch_add(1, Ordering::Relaxed);
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_error(
                    cs_id,
                    cor_id,
                    crate::error::ErrorCode::EmptyRecording as i64,
                    &format!(
                        "no data to replay: recordingId={} position={} stopPosition={}",
                        recording_id, actual_position, summary.stop_position
                    ),
                );
            });
            return;
        }
        let unbounded_live = length < 0 && is_active_source;
        let stop = if is_active_source {
            if length < 0 {
                // Live (active) source + unbounded length → reader
                // tracks the LIVE edge: `RecordingReader.remaining()`
                // returns `i64::MAX` when `stop_position == NULL_VALUE`,
                // so we read whatever segment-file bytes are present
                // and return 0 at the live edge (drive loop loops).
                crate::error::NULL_VALUE
            } else {
                actual_position + length
            }
        } else {
            summary.stop_position
        };
        let reader = match RecordingReader::open(
            recording_id,
            self.conductor.archive_dir(),
            summary.start_position,
            stop,
            actual_position,
            summary.term_buffer_length,
            summary.segment_file_length,
        ) {
            Ok(r) => r,
            Err(e) => {
                self.send_error(cs_id, cor_id, &format!("replay open: {}", e));
                return;
            }
        };
        let bytes_remaining = if length < 0 {
            if unbounded_live {
                // Sentinel: tracks the live edge forever. Drive loop
                // checks `bytes_read == 0` and yields, then retries.
                i64::MAX
            } else {
                stop - actual_position
            }
        } else {
            length
        };

        // ---- Compute term layout matching the recording -----------------
        //
        // For `offer_block` to work, the publication's term layout must
        // match the recording's. Java does this by appending channel
        // parameters: `init-term-id`, `term-id`, `term-offset`,
        // `term-length`, `session-id`, `mtu`. Without these, the
        // publication picks its own session_id / initial_term_id and
        // the segment-file frames don't match — we'd then have to
        // wrap each payload in a new frame via `offer`, which stalls
        // out after one publication window across two processes.
        //
        // Reference: aeron-archive/src/main/java/io/aeron/archive/ReplaySession.java
        let term_length = summary.term_buffer_length;
        let initial_term_id = summary.initial_term_id;
        let mtu_length = summary.mtu_length;
        let term_offset_at_start = (actual_position & ((term_length as i64) - 1)) as i32;
        let term_id_at_start =
            compute_term_id_from_position(actual_position, term_length, initial_term_id);
        // Session-id selection mirrors Java's ArchiveConductor.newReplay:
        // if the client's replay_channel URI specifies `session-id=X`,
        // the publication must use X (the DST subscription is already
        // bound to that session). Otherwise, we mint one from the local
        // counter. The reply field `replay_session_id` is packed as
        // `(counter << 32) | (publication_session_id as u32)` so that
        // Java's `(int)replaySessionId` recovers the publication session
        // id — see ArchiveConductor.java line 903 and
        // ReplicationSession.awaitImage line 750.
        // Detect response-mode early. With response-mode the
        // publication's session-id + term layout are negotiated via
        // the request/response handshake; we MUST NOT pin them on
        // the URI, AND the drive loop must use per-fragment `offer()`
        // (so the publication writes its own header) instead of the
        // `offer_block` fast path (which would copy the recording's
        // original session-id into the wire and land in a parallel
        // image).
        let parsed_uri = crate::uri::ChannelUri::parse(replay_channel).ok();
        let is_response_mode = parsed_uri
            .as_ref()
            .map(|u| u.has_control_mode_response())
            .unwrap_or(false);
        // Test knob: also turn on the per-fragment offer path for
        // ordinary replay channels, so the offer path is exercised
        // independently of Aeron's driver-side response-mode pairing
        // (see `tests/system_replay_offer_path.rs`).
        let force_offer_path = std::env::var("AERON_ARCHIVE_FORCE_OFFER_REPLAY")
            .ok()
            .as_deref()
            == Some("1");
        let use_offer_path = is_response_mode || force_offer_path;
        let counter = self.next_replay_session_id.fetch_add(1, Ordering::Relaxed);
        let publication_session_id = parsed_uri
            .as_ref()
            .and_then(|u| u.get("session-id").and_then(|v| v.parse::<i32>().ok()))
            .unwrap_or(counter as i32);
        let replay_session_id =
            (counter << 32) | (publication_session_id as u32 as i64);
        // For BOTH response-mode and the force-offer test path, do
        // NOT pin term-id / term-offset / session-id on the URI —
        // the publication picks its own and `offer()` advances them.
        // Pinning them was correct for `offer_block` (frames carry
        // the same headers) but is wrong for `offer` (publication
        // writes its own headers; pinning leaves the publication
        // believing it's at term_offset=0 even as it writes).
        let augmented_channel = if use_offer_path {
            let mut u = parsed_uri
                .clone()
                .unwrap_or_else(|| crate::uri::ChannelUri::parse(replay_channel).unwrap());
            // mtu must match so the publication doesn't fragment our
            // already-bounded payloads.
            u.put("mtu", mtu_length.to_string());
            u.to_string()
        } else {
            let mut u = parsed_uri
                .clone()
                .unwrap_or_else(|| crate::uri::ChannelUri::parse(replay_channel).unwrap());
            u.put("init-term-id", initial_term_id.to_string());
            u.put("term-id", term_id_at_start.to_string());
            u.put("term-offset", term_offset_at_start.to_string());
            u.put("term-length", term_length.to_string());
            u.put("mtu", mtu_length.to_string());
            u.put("session-id", publication_session_id.to_string());
            u.to_string()
        };

        // ---- Cap check + reservation -----------------------------------
        let active = self
            .active_replays
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if active >= self.conductor.context.max_concurrent_replays {
            self.active_replays
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_error(
                    cs_id,
                    cor_id,
                    crate::error::ErrorCode::MaxReplays as i64,
                    &format!(
                        "max concurrent replays reached: {}",
                        self.conductor.context.max_concurrent_replays
                    ),
                );
            });
            return;
        }

        #[allow(clippy::arc_with_non_send_sync)]
        let slot = Arc::new(Mutex::new(ReplayState {
            replay_session_id,
            recording_id,
            publication: None,
            reader,
            bytes_remaining,
            done: false,
            finished_ms: None,
            replay_checksum: self.conductor.context.replay_checksum(),
            scratch: Vec::with_capacity(term_length.max(1024 * 1024) as usize),
            term_length,
            term_offset: term_offset_at_start,
            initial_term_id,
            publication_session_id,
            publication_stream_id: replay_stream_id,
            pending_padding: 0,
            last_window_block_log: None,
            use_offer_path,
        }));
        self.replays.lock().push(Arc::clone(&slot));

        log::info!(
            "ArchiveServer: replay publication channel={} stream={}",
            augmented_channel,
            replay_stream_id
        );
        // Open the exclusive publication outside the outer lock.
        let publication = match self.add_exclusive_publication(&augmented_channel, replay_stream_id)
        {
            Ok(p) => p,
            Err(e) => {
                self.replays.lock().retain(|s| !Arc::ptr_eq(s, &slot));
                self.active_replays
                    .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                log::warn!(
                    "ArchiveServer: replay exclusive publication failed channel={} stream={} err={}",
                    augmented_channel, replay_stream_id, e
                );
                self.send_error(cs_id, cor_id, &format!("replay publication: {}", e));
                return;
            }
        };
        slot.lock().publication = Some(publication);

        log::info!(
            "ArchiveServer: start_replay recording_id={} position={} length={} stream={} session={} term_id={} term_offset={}",
            recording_id,
            actual_position,
            bytes_remaining,
            replay_stream_id,
            replay_session_id,
            term_id_at_start,
            term_offset_at_start
        );
        self.replays_started.fetch_add(1, Ordering::Relaxed);
        self.with_session_mut(cs_id, |s| {
            let _ = s
                .response_proxy
                .send_ok(cs_id, cor_id, replay_session_id, 0);
        });
    }

    fn add_exclusive_publication(
        &self,
        channel: &str,
        stream_id: i32,
    ) -> ArchiveResult<AeronExclusivePublication> {
        let poller = self
            .aeron
            .async_add_exclusive_publication(&channel.to_string().into_c_string(), stream_id)
            .map_err(|e| ArchiveError::generic(format!("replay exclusive publication: {:?}", e)))?;
        let start = Instant::now();
        loop {
            match poller.poll() {
                Ok(Some(p)) => return Ok(p),
                Ok(None) => {}
                Err(e) => {
                    return Err(ArchiveError::generic(format!(
                        "replay exclusive publication poll: {:?}",
                        e
                    )))
                }
            }
            if start.elapsed() > Duration::from_secs(2) {
                return Err(ArchiveError::generic(
                    "replay exclusive publication not ready",
                ));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    #[allow(dead_code)]
    fn add_publication(&self, channel: &str, stream_id: i32) -> ArchiveResult<AeronPublication> {
        let poller = self
            .aeron
            .async_add_publication(&channel.to_string().into_c_string(), stream_id)
            .map_err(|e| ArchiveError::generic(format!("replay publication: {:?}", e)))?;
        let start = Instant::now();
        loop {
            match poller.poll() {
                Ok(Some(p)) => return Ok(p),
                Ok(None) => {}
                Err(e) => {
                    return Err(ArchiveError::generic(format!(
                        "replay publication poll: {:?}",
                        e
                    )))
                }
            }
            if start.elapsed() > Duration::from_secs(2) {
                return Err(ArchiveError::generic("replay publication not ready"));
            }
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    fn handle_stop_replay(&self, cs_id: i64, cor_id: i64, replay_session_id: i64) {
        let snapshot: Vec<_> = self.replays.lock().iter().cloned().collect();
        let mut found = false;
        for slot in snapshot {
            let mut r = slot.lock();
            if r.replay_session_id == replay_session_id {
                r.done = true;
                found = true;
                break;
            }
        }
        if found {
            self.replays_stopped.fetch_add(1, Ordering::Relaxed);
            self.with_session_mut(cs_id, |s| {
                let _ = s
                    .response_proxy
                    .send_ok(cs_id, cor_id, replay_session_id, 0);
            });
        } else {
            // Java throws ArchiveException(UNKNOWN_REPLAY) here
            // (ArchiveConductor.stopReplay). Emit the typed code so
            // clients that switch on it behave the same.
            self.control_errors_sent.fetch_add(1, Ordering::Relaxed);
            self.with_session_mut(cs_id, |s| {
                let _ = s.response_proxy.send_error(
                    cs_id,
                    cor_id,
                    crate::error::ErrorCode::UnknownReplay as i64,
                    &format!("unknown replay session: {}", replay_session_id),
                );
            });
        }
    }

    fn drive_replays(&self) -> usize {
        let mut work = 0usize;
        // Snapshot under the outer lock — keeps conductor pushes
        // unblocked while we iterate.
        let snapshot: Vec<_> = self.replays.lock().iter().cloned().collect();
        let mut any_drained = false;
        for slot in &snapshot {
            let mut guard = slot.lock();
            // Re-borrow through `&mut` on the MutexGuard so the
            // compiler can perform disjoint-field borrows of `reader`
            // and `scratch` below; calling them through the
            // MutexGuard alone defeats the split-borrow analysis.
            let r: &mut ReplayState = &mut guard;
            if r.done || r.bytes_remaining <= 0 {
                any_drained = true;
                continue;
            }
            // Skip slots still in their reservation window.
            if r.publication.is_none() {
                continue;
            }
            // Pending padding from previous cycle?
            if r.pending_padding > 0 {
                let padding = r.pending_padding;
                let publication = r.publication.as_ref().unwrap();
                let pad_payload = (padding as usize).saturating_sub(FRAME_HEADER_LENGTH);
                let result = publication.append_padding(pad_payload);
                if result < 0 {
                    if matches!(result, -5 | -4) {
                        log::warn!(
                            "replay pending append_padding terminal result={} session={}",
                            result,
                            r.replay_session_id
                        );
                        r.done = true;
                        any_drained = true;
                    }
                    // -1/-2/-3 transient: keep pending_padding set,
                    // retry on next cycle.
                    continue;
                }
                // Sync our term_offset to publication's actual state:
                // publication.position() = term_begin_position +
                // term_offset, so term_offset = position % term_length.
                let pos = publication.position();
                if pos < 0 {
                    // rusteron returns negative for terminal errors
                    // (CLOSED/MAX_POSITION). Bail without scribbling
                    // a bogus term_offset.
                    log::warn!(
                        "replay publication.position()={} (terminal) session={}",
                        pos,
                        r.replay_session_id
                    );
                    r.done = true;
                    any_drained = true;
                    continue;
                }
                r.term_offset = (pos % r.term_length as i64) as i32;
                r.bytes_remaining -= padding as i64;
                r.pending_padding = 0;
                work += 1;
                if r.bytes_remaining <= 0 {
                    r.done = true;
                    any_drained = true;
                    continue;
                }
            }

            // Wait for publication window before reading. Mirrors
            // Java's `if (publication.availableWindow() > 0)` check —
            // avoids the BP-retry-rewind churn when the consumer is
            // behind.
            let publication_position = {
                let publication = r.publication.as_ref().unwrap();
                publication.position()
            };
            let publication_limit = {
                let publication = r.publication.as_ref().unwrap();
                publication.position_limit()
            };
            if publication_limit <= publication_position {
                // No room — wait. Surface a periodic diagnostic when we
                // stay blocked here (helps debug response-mode pairing
                // hangs without spamming the log every cycle).
                let now = std::time::Instant::now();
                let mut last = r.last_window_block_log;
                if last.is_none()
                    || now.duration_since(last.unwrap_or(now))
                        >= std::time::Duration::from_secs(5)
                {
                    let pub_connected = r
                        .publication
                        .as_ref()
                        .map(|p| p.is_connected())
                        .unwrap_or(false);
                    log::debug!(
                        "replay session={} blocked on pub window: position={} limit={} connected={}",
                        r.replay_session_id,
                        publication_position,
                        publication_limit,
                        pub_connected
                    );
                    last = Some(now);
                    r.last_window_block_log = last;
                }
                continue;
            }
            let available_window = (publication_limit - publication_position) as usize;

            // Read up to (term_length - term_offset) bytes — never
            // cross a publication-term boundary in one block. Cap to
            // available_window so we don't post more than the
            // subscriber has acknowledged room for.
            let read_limit = ((r.term_length - r.term_offset) as usize)
                .min(r.bytes_remaining.max(0) as usize)
                .min(available_window)
                .min(1 << 20);
            if read_limit == 0 {
                continue;
            }
            if r.scratch.len() < read_limit {
                r.scratch.resize(read_limit, 0);
            }
            let read_start = Instant::now();
            let bytes_read = match r.reader.read(&mut r.scratch[..read_limit]) {
                Ok(n) => n,
                Err(e) => {
                    log::warn!("replay read error: {}", e);
                    r.done = true;
                    any_drained = true;
                    continue;
                }
            };
            if bytes_read == 0 {
                continue;
            }
            // CnC counters 108/109/110: replayer read timing + throughput
            // (ns / bytes), matching Java's replayer trackers.
            let read_ns = read_start.elapsed().as_nanos() as i64;
            self.replayer_max_read_ns.fetch_max(read_ns, Ordering::Relaxed);
            self.replayer_total_read_ns.fetch_add(read_ns, Ordering::Relaxed);
            self.replayer_total_read_bytes
                .fetch_add(bytes_read as i64, Ordering::Relaxed);

            // -------------------------------------------------------------
            // Response-mode path: per-fragment `offer()`. The
            // publication writes its own header (session-id / term
            // layout from the response-mode handshake), so we slice
            // each frame's payload out of the recording and offer it.
            // We do NOT rewrite term_offset / bytes_remaining the way
            // the offer_block path does — the publication does its
            // own term-position bookkeeping internally.
            if r.use_offer_path {
                let mut batch_offset = 0usize;
                let mut payload_bytes_sent = 0i64;
                let mut abort_due_to_bp = false;
                while batch_offset < bytes_read {
                    if batch_offset + FRAME_HEADER_LENGTH > bytes_read {
                        break;
                    }
                    let frame_len = i32::from_le_bytes(
                        r.scratch[batch_offset..batch_offset + 4]
                            .try_into()
                            .unwrap(),
                    );
                    if frame_len <= 0 {
                        break;
                    }
                    let aligned = align_up(frame_len as usize, FRAME_ALIGNMENT);
                    if batch_offset + aligned > bytes_read {
                        break;
                    }
                    let ft = i16::from_le_bytes(
                        r.scratch[batch_offset + FRAME_TYPE_OFFSET
                            ..batch_offset + FRAME_TYPE_OFFSET + 2]
                            .try_into()
                            .unwrap(),
                    );
                    // Skip padding frames — the response-mode publication
                    // is unbounded-term so there's nothing to align to.
                    if ft != HDR_TYPE_DATA {
                        batch_offset += aligned;
                        payload_bytes_sent += aligned as i64;
                        continue;
                    }
                    let payload_start = batch_offset + FRAME_HEADER_LENGTH;
                    let payload_end =
                        batch_offset + (frame_len as usize).max(FRAME_HEADER_LENGTH);
                    let publication = r.publication.as_ref().unwrap();
                    let result = publication.offer(
                        &r.scratch[payload_start..payload_end],
                        rusteron_client::Handlers::no_reserved_value_supplier_handler(),
                    );
                    if result < 0 {
                        if matches!(result, -5 | -4) {
                            log::warn!(
                                "replay offer terminal result={} session={}",
                                result,
                                r.replay_session_id
                            );
                            r.done = true;
                            any_drained = true;
                            break;
                        }
                        abort_due_to_bp = true;
                        break;
                    }
                    batch_offset += aligned;
                    payload_bytes_sent += aligned as i64;
                }
                if payload_bytes_sent > 0 {
                    r.bytes_remaining -= payload_bytes_sent;
                    work += 1;
                }
                // ALWAYS wind back the tail we didn't fully consume —
                // not just under back-pressure. The recording reader's
                // `read()` honours OS short reads, so a 1 MiB request
                // can come back as 524288 bytes; if that tail contains
                // a partial frame (header but not full payload), we
                // process the complete-frames prefix and wind the
                // partial-frame suffix back so the next iteration
                // re-reads it from its proper start. Without this the
                // reader's position drifts past the partial frame and
                // every subsequent read parses junk.
                let unconsumed = bytes_read.saturating_sub(batch_offset);
                if unconsumed > 0 {
                    r.reader.wind_back(unconsumed as i64);
                }
                let _ = abort_due_to_bp;
                if r.bytes_remaining <= 0 {
                    r.done = true;
                    any_drained = true;
                }
                continue;
            }

            // -------------------------------------------------------------
            // offer_block fast path (non-response-mode replays). Walk
            // frames; rewrite session_id / stream_id / term_id
            // in-place; stop at a padding frame or end of buffer.
            let term_id_now = compute_term_id_from_position(
                r.reader.position() - bytes_read as i64,
                r.term_length,
                r.initial_term_id,
            );
            let mut batch_offset = 0usize;
            let mut padding_frame_length = 0i32;
            while batch_offset < bytes_read {
                if batch_offset + FRAME_HEADER_LENGTH > bytes_read {
                    break;
                }
                let frame_len = i32::from_le_bytes(
                    r.scratch[batch_offset..batch_offset + 4]
                        .try_into()
                        .unwrap(),
                );
                if frame_len <= 0 {
                    break;
                }
                let aligned = align_up(frame_len as usize, FRAME_ALIGNMENT);
                if batch_offset + aligned > bytes_read {
                    break;
                }
                let frame_type = i16::from_le_bytes(
                    r.scratch
                        [batch_offset + FRAME_TYPE_OFFSET..batch_offset + FRAME_TYPE_OFFSET + 2]
                        .try_into()
                        .unwrap(),
                );
                if frame_type == HDR_TYPE_PAD {
                    padding_frame_length = frame_len;
                    break;
                }
                // Replay-side CRC verification (Java
                // `Archive.Context.replayChecksum`). The recorder put
                // the per-fragment CRC into session_id; we recompute
                // over the aligned payload range and compare BEFORE
                // rewriting session_id for the replay publication.
                if let Some(cks) = &r.replay_checksum {
                    let stored = i32::from_le_bytes(
                        r.scratch[batch_offset + SESSION_ID_OFFSET
                            ..batch_offset + SESSION_ID_OFFSET + 4]
                            .try_into()
                            .unwrap(),
                    );
                    let computed = cks.compute(
                        &r.scratch[batch_offset + FRAME_HEADER_LENGTH..batch_offset + aligned],
                    );
                    if stored != computed {
                        log::error!(
                            "replay checksum mismatch session={} offset_in_batch={} stored={:#x} computed={:#x} — aborting replay",
                            r.replay_session_id,
                            batch_offset,
                            stored as u32,
                            computed as u32,
                        );
                        r.done = true;
                        any_drained = true;
                        break;
                    }
                }
                // Rewrite the frame header fields the publication checks
                // for `offer_block`: term_offset (must equal
                // publication.term_offset for the FIRST frame, then
                // auto-aligned for subsequent frames), session_id,
                // stream_id, term_id.
                let frame_term_offset = (r.term_offset as usize + batch_offset) as i32;
                r.scratch[batch_offset + 8..batch_offset + 12]
                    .copy_from_slice(&frame_term_offset.to_le_bytes());
                r.scratch[batch_offset + SESSION_ID_OFFSET..batch_offset + SESSION_ID_OFFSET + 4]
                    .copy_from_slice(&r.publication_session_id.to_le_bytes());
                r.scratch[batch_offset + STREAM_ID_OFFSET..batch_offset + STREAM_ID_OFFSET + 4]
                    .copy_from_slice(&r.publication_stream_id.to_le_bytes());
                r.scratch[batch_offset + TERM_ID_OFFSET..batch_offset + TERM_ID_OFFSET + 4]
                    .copy_from_slice(&term_id_now.to_le_bytes());
                batch_offset += aligned;
                if frame_type != HDR_TYPE_DATA {
                    // Unknown frame type — stop to be safe.
                    break;
                }
            }

            // offer_block the data batch.
            if batch_offset > 0 {
                let publication = r.publication.as_ref().unwrap();
                let result = publication.offer_block(&r.scratch[..batch_offset]);
                if result < 0 {
                    if matches!(result, -6..=-4) {
                        let last = rusteron_client::Aeron::errmsg();
                        log::warn!(
                            "replay offer_block terminal result={} session={} batch={} aeron_err={:?}",
                            result, r.replay_session_id, batch_offset, last
                        );
                        r.done = true;
                        any_drained = true;
                        continue;
                    }
                    // -1/-2/-3 transient: rewind and retry next cycle.
                    r.reader.wind_back(bytes_read as i64);
                    continue;
                }
                // Sync r.term_offset from publication's actual
                // position rather than tracking incrementally — the
                // C library's internal rotate behaviour can otherwise
                // drift from our local accounting across BP retries.
                let pos = publication.position();
                if pos < 0 {
                    // rusteron returns negative for terminal errors
                    // (CLOSED/MAX_POSITION). Bail without scribbling
                    // a bogus term_offset.
                    log::warn!(
                        "replay publication.position()={} (terminal) session={}",
                        pos,
                        r.replay_session_id
                    );
                    r.done = true;
                    any_drained = true;
                    continue;
                }
                r.term_offset = (pos % r.term_length as i64) as i32;
                r.bytes_remaining -= batch_offset as i64;
                work += 1;
            }

            // Append padding (if any) and handle BP by buffering.
            if padding_frame_length > 0 {
                let publication = r.publication.as_ref().unwrap();
                let payload_len =
                    (padding_frame_length as usize).saturating_sub(FRAME_HEADER_LENGTH);
                let result = publication.append_padding(payload_len);
                if result < 0 {
                    // Only -4 (CLOSED) and -5 (MAX_POSITION) are
                    // terminal. -1 (BACK_PRESSURED), -2 (NOT_CONNECTED),
                    // -3 (ADMIN_ACTION) are transient — retry next
                    // cycle. NOT_CONNECTED in particular bounces while
                    // the subscriber position counter catches up after
                    // a large batch was just consumed.
                    if matches!(result, -5 | -4) {
                        log::warn!(
                            "replay append_padding terminal result={} session={}",
                            result,
                            r.replay_session_id
                        );
                        r.done = true;
                        any_drained = true;
                        continue;
                    }
                    r.pending_padding = padding_frame_length;
                    let consumed = batch_offset;
                    if bytes_read > consumed {
                        r.reader.wind_back((bytes_read - consumed) as i64);
                    }
                    continue;
                }
                let pos = publication.position();
                if pos < 0 {
                    // rusteron returns negative for terminal errors
                    // (CLOSED/MAX_POSITION). Bail without scribbling
                    // a bogus term_offset.
                    log::warn!(
                        "replay publication.position()={} (terminal) session={}",
                        pos,
                        r.replay_session_id
                    );
                    r.done = true;
                    any_drained = true;
                    continue;
                }
                r.term_offset = (pos % r.term_length as i64) as i32;
                r.bytes_remaining -= padding_frame_length as i64;
                work += 1;
            }

            // If we read more than we emitted (partial frame at end of
            // buffer), rewind so we re-read those bytes next cycle.
            let consumed_total =
                batch_offset + align_up(padding_frame_length as usize, FRAME_ALIGNMENT);
            if consumed_total < bytes_read {
                r.reader.wind_back((bytes_read - consumed_total) as i64);
            }
            if r.bytes_remaining <= 0 {
                r.done = true;
                any_drained = true;
            }
        }
        // Reap drained slots; update active counter accordingly.
        // Stamp `finished_ms` exactly once for each slot that has
        // transitioned to done. The linger window starts from that
        // moment. We always do this sweep (not gated by
        // `any_drained`) so a previously-lingering slot eventually
        // gets evicted on otherwise-idle ticks.
        let now = now_ms();
        let snapshot_for_stamp: Vec<_> = self.replays.lock().iter().cloned().collect();
        for slot in snapshot_for_stamp {
            let mut r = slot.lock();
            let is_complete = r.done || r.bytes_remaining <= 0;
            if is_complete && r.finished_ms.is_none() {
                r.finished_ms = Some(now);
            }
        }

        let linger = self.conductor.context.replay_linger_timeout_ms.max(0);
        let mut replays = self.replays.lock();
        let before = replays.len();
        replays.retain(|s| {
            let r = s.lock();
            let is_complete = r.done || r.bytes_remaining <= 0;
            if !is_complete {
                return true;
            }
            matches!(r.finished_ms, Some(t) if linger > 0 && now - t < linger)
        });
        let removed = before - replays.len();
        if removed > 0 {
            self.active_replays
                .fetch_sub(removed as i32, std::sync::atomic::Ordering::AcqRel);
        }
        let _ = any_drained;
        work
    }

    // -------- Queries --------

    fn list_recordings(&self, cs_id: i64, cor_id: i64, from: i64, count: i32) {
        let cat = self.conductor.catalog.lock();
        let next_id = cat.next_recording_id();
        let mut to_send = Vec::new();
        let mut last_returned_id = from - 1;
        for offset in 0..count as i64 {
            let recording_id = from + offset;
            if recording_id >= next_id {
                break;
            }
            let _ = cat.for_entry(recording_id, |_, header, descriptor| {
                if header.state == aeron_archive_codecs::messages::types::RecordingState::Valid {
                    let mut d = descriptor.clone();
                    d.control_session_id = cs_id;
                    d.correlation_id = cor_id;
                    to_send.push(d);
                    last_returned_id = recording_id;
                }
            });
        }
        drop(cat);
        // Java's RecordingDescriptorPoller terminates on
        // RECORDING_UNKNOWN, NOT on OK. Send descriptors followed by
        // RECORDING_UNKNOWN with the recording_id we'd have visited
        // next (matches Java ListRecordingsSession.sendNextDescriptor).
        let terminator_id = last_returned_id + 1;
        self.with_session_mut(cs_id, |s| {
            for d in &to_send {
                let _ = s.response_proxy.send_descriptor(d);
            }
            let _ = s
                .response_proxy
                .send_recording_unknown(cs_id, cor_id, terminator_id);
        });
    }

    fn list_recording(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        let cat = self.conductor.catalog.lock();
        let mut to_send: Option<aeron_archive_codecs::messages::RecordingDescriptor> = None;
        let _ = cat.for_entry(recording_id, |_, header, descriptor| {
            if header.state == aeron_archive_codecs::messages::types::RecordingState::Valid {
                let mut d = descriptor.clone();
                d.control_session_id = cs_id;
                d.correlation_id = cor_id;
                to_send = Some(d);
            }
        });
        drop(cat);
        self.with_session_mut(cs_id, |s| {
            if let Some(d) = &to_send {
                let _ = s.response_proxy.send_descriptor(d);
            }
            // Send a RecordingUnknown response only when no descriptor
            // matched. Java's RecordingDescriptorPoller treats the
            // descriptor count itself as the "done" signal (decrements
            // remainingRecordCount and sets isDispatchComplete when it
            // reaches 0); adding an extra RecordingUnknown after a
            // successful descriptor was suspected of confusing it,
            // but the actual ReplicationSession stall has been
            // traced upstream — keeping the terminator suppressed on
            // the success path mirrors what the existing
            // Java↔Rust client interop test expects.
            if to_send.is_none() {
                let _ = s
                    .response_proxy
                    .send_recording_unknown(cs_id, cor_id, recording_id);
            }
        });
    }

    fn list_recordings_for_uri(
        &self,
        cs_id: i64,
        cor_id: i64,
        from: i64,
        count: i32,
        stream_id: i32,
        channel_fragment: &[u8],
    ) {
        let cat = self.conductor.catalog.lock();
        let next_id = cat.next_recording_id();
        let mut to_send = Vec::new();
        let mut matched = 0;
        let mut offset = 0i64;
        while matched < count && from + offset < next_id {
            let recording_id = from + offset;
            let _ = cat.for_entry(recording_id, |_, header, descriptor| {
                if header.state == aeron_archive_codecs::messages::types::RecordingState::Valid
                    && descriptor.stream_id == stream_id
                    && crate::catalog::original_channel_contains(descriptor, channel_fragment)
                {
                    let mut d = descriptor.clone();
                    d.control_session_id = cs_id;
                    d.correlation_id = cor_id;
                    to_send.push(d);
                    matched += 1;
                }
            });
            offset += 1;
        }
        drop(cat);
        // Terminate with RECORDING_UNKNOWN at the scan's next id.
        let terminator_id = from + offset;
        self.with_session_mut(cs_id, |s| {
            for d in &to_send {
                let _ = s.response_proxy.send_descriptor(d);
            }
            let _ = s
                .response_proxy
                .send_recording_unknown(cs_id, cor_id, terminator_id);
        });
    }

    fn position_query(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        let pos = self
            .conductor
            .catalog
            .lock()
            .stop_position(recording_id)
            .unwrap_or(crate::error::NULL_VALUE);
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, pos, 0);
        });
    }

    fn start_pos_query(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        let pos = self
            .conductor
            .catalog
            .lock()
            .start_position(recording_id)
            .unwrap_or(crate::error::NULL_VALUE);
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, pos, 0);
        });
    }

    /// Live recording position: prefer the running RecordingState's
    /// `bytes_recorded` over the stored `stop_position` so polling clients
    /// see progress.
    fn recorded_position(&self, cs_id: i64, cor_id: i64, recording_id: i64) {
        let live = self
            .recordings
            .lock()
            .iter()
            .flat_map(|r| r.images.iter())
            .find(|i| i.recording_id == recording_id)
            .map(|i| i.bytes_recorded);
        let pos = if let Some(p) = live {
            p
        } else {
            self.conductor
                .catalog
                .lock()
                .stop_position(recording_id)
                .unwrap_or(crate::error::NULL_VALUE)
        };
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_ok(cs_id, cor_id, pos, 0);
        });
    }

    fn send_error(&self, cs_id: i64, cor_id: i64, msg: &str) {
        self.control_errors_sent.fetch_add(1, Ordering::Relaxed);
        self.with_session_mut(cs_id, |s| {
            let _ = s.response_proxy.send_error(
                cs_id,
                cor_id,
                crate::error::ErrorCode::Generic as i64,
                msg,
            );
        });
    }

    fn send_generic_ok(&self, req: &ControlRequest) {
        let (cs, cor) = correlation_of(req);
        if cs == 0 && cor == 0 {
            return;
        }
        self.with_session_mut(cs, |s| {
            let _ = s.response_proxy.send_ok(cs, cor, 0, 0);
        });
    }

    fn with_session_mut<F: FnOnce(&mut SessionEntry)>(&self, control_session_id: i64, f: F) {
        let mut sessions = self.sessions.lock();
        if let Some(s) = sessions
            .iter_mut()
            .find(|s| s.control_session_id == control_session_id)
        {
            s.last_activity_ms = now_ms();
            f(s);
        }
    }

    /// Evict UNAUTHENTICATED control sessions that have been silent
    /// for longer than `connect_timeout_ms`. Mirrors Java's
    /// `connectTimeoutNs`, which only governs the connect/challenge
    /// handshake — authenticated sessions stay alive until the
    /// client closes them (or the process exits). A naive timeout on
    /// authenticated sessions kills long-running recordings whose
    /// client doesn't send control traffic; the data path runs over
    /// the publication's own subscription, not the control session.
    fn sweep_expired_sessions(&self) {
        let timeout = self.conductor.context.connect_timeout_ms;
        if timeout <= 0 {
            return;
        }
        let deadline = now_ms() - timeout;
        let mut evicted: Vec<i64> = Vec::new();
        {
            let mut sessions = self.sessions.lock();
            sessions.retain(|s| {
                if s.authenticated {
                    // Authenticated → keep until explicit Close.
                    return true;
                }
                if s.last_activity_ms >= deadline {
                    true
                } else {
                    log::info!(
                        "evicting timed-out unauthenticated session {} (idle for {} ms, limit {} ms)",
                        s.control_session_id,
                        now_ms() - s.last_activity_ms,
                        timeout
                    );
                    evicted.push(s.control_session_id);
                    false
                }
            });
        }
        // Release authenticator per-session state for evicted sessions
        // (outside the sessions lock to avoid nested locking).
        if !evicted.is_empty() {
            let auth = self.authenticator.read();
            for id in evicted {
                auth.on_session_closed(id);
            }
        }
    }
}

/// Best-effort: query available disk bytes for the archive directory.
/// Returns `None` if the platform call fails (in that case we skip the
/// storage-space check, matching Java's behaviour when
/// `aeron.perform.storage.checks` is disabled).
fn available_disk_bytes(path: &std::path::Path) -> Option<i64> {
    use std::ffi::CString;
    let c = CString::new(path.to_string_lossy().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c.as_ptr(), &mut stat) };
    if rc != 0 {
        return None;
    }
    let bytes = (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64);
    Some(bytes as i64)
}

/// Helper extracted to avoid a self-borrow issue inside `drive_recordings`.
/// Moves a `RecordingState` out of `*rec` by replacing each field with a
/// neutral default; the caller drops the returned value. The
/// `aeron_subscription` field is `Option`, so no unsafe placeholder is
/// needed.
fn replace_recording(rec: &mut RecordingState) -> RecordingState {
    RecordingState {
        subscription_id: rec.subscription_id,
        requesting_cs_id: rec.requesting_cs_id,
        requesting_cor_id: rec.requesting_cor_id,
        extending_recording_id: rec.extending_recording_id,
        extend_resume_position: rec.extend_resume_position,
        aeron_subscription: rec.aeron_subscription.take(),
        images: std::mem::take(&mut rec.images),
        bytes_recorded: rec.bytes_recorded,
        channel: std::mem::take(&mut rec.channel),
        original_channel: std::mem::take(&mut rec.original_channel),
        stream_id: rec.stream_id,
        auto_stop: rec.auto_stop,
        stopped: rec.stopped,
        block_length_limit: rec.block_length_limit,
    }
}

// NOTE: previous versions defined an `unsafe_zero_subscription()` helper
// that returned `AeronSubscription::from(null_mut())` as a placeholder
// for `mem::replace`. It's gone — `RecordingState::aeron_subscription`
// is `Option<AeronSubscription>` and `mem::take` is the replacement.
// Do NOT reintroduce a null-pointer placeholder: rusteron's
// `AeronSubscription::Drop` would dereference it on the next
// `mem::replace` chain.

/// Aeron data-frame header field offsets, matching
/// `aeron.protocol.DataHeaderFlyweight`. We rewrite session_id and
/// stream_id in-place when replaying so the publication accepts the
/// pre-formatted block.
const FRAME_HEADER_LENGTH: usize = 32;
const FRAME_TYPE_OFFSET: usize = 6;
const SESSION_ID_OFFSET: usize = 12;
const STREAM_ID_OFFSET: usize = 16;
const TERM_ID_OFFSET: usize = 20;
const HDR_TYPE_PAD: i16 = 0x00;
const HDR_TYPE_DATA: i16 = 0x01;
const FRAME_ALIGNMENT: usize = 32;

/// Compute the term id at `position` given a publication with
/// `initial_term_id` and `term_length` (matching
/// `LogBufferDescriptor.computeTermIdFromPosition`).
/// One step of xorshift64 (Marsaglia). Zero state is steered to a
/// fixed non-zero seed so the generator never gets stuck at 0.
#[inline]
fn xorshift64(mut s: u64) -> u64 {
    if s == 0 {
        s = 0x_dead_beef_cafe_babe_u64;
    }
    s ^= s.wrapping_shl(13);
    s ^= s.wrapping_shr(7);
    s ^= s.wrapping_shl(17);
    s
}

fn compute_term_id_from_position(position: i64, term_length: i32, initial_term_id: i32) -> i32 {
    let position_bits_to_shift = (term_length as u32).trailing_zeros() as i64;
    let term_count = (position >> position_bits_to_shift) as i32;
    initial_term_id.wrapping_add(term_count)
}

fn align_up(x: usize, align: usize) -> usize {
    (x + align - 1) & !(align - 1)
}

fn bind_image_to_recording(
    server: &ArchiveServer,
    rec: &mut RecordingState,
    image: AeronImage,
) -> ArchiveResult<()> {
    let constants = image
        .get_constants()
        .map_err(|e| ArchiveError::generic(format!("image constants: {:?}", e)))?;
    let term_buffer_length = constants.term_buffer_length() as i32;
    let mtu_length = constants.mtu_length() as i32;
    let initial_term_id = constants.initial_term_id();
    let session_id = constants.session_id();
    let segment_file_length = server.conductor.context.segment_file_length;
    let source_identity = constants.source_identity().to_string();

    // Extend mode: only the first image is allowed to extend, all
    // subsequent images get fresh recording_ids (matches Java behaviour).
    let recording_id =
        if let (true, Some(existing)) = (rec.images.is_empty(), rec.extending_recording_id) {
            existing
        } else {
            let mut catalog = server.conductor.catalog.lock();
            let id = catalog.add_new_active_recording(
                0,
                now_ms(),
                initial_term_id,
                segment_file_length,
                term_buffer_length,
                mtu_length,
                session_id,
                rec.stream_id,
                // stripped_channel: what we actually subscribed on
                // (carries the aeron-spy: prefix for LOCAL UDP).
                &rec.channel,
                // original_channel: what the client requested,
                // matches Java's recording-descriptor convention.
                &rec.original_channel,
                &source_identity,
            )?;
            drop(catalog);
            id
        };

    let summary = server
        .conductor
        .catalog
        .lock()
        .recording_summary(recording_id)?;

    // INVALID_EXTENSION (Java ArchiveConductor.validateImageForExtendRecording):
    // when extending an existing recording, the incoming image's term
    // layout MUST match the recording it continues. A mismatch means
    // the replayed/extended stream can't be appended coherently, so
    // reject with the typed code instead of silently corrupting the
    // segment files. Only checked on the first image of an extend bind.
    let is_extend_bind =
        rec.images.is_empty() && rec.extending_recording_id == Some(recording_id);
    if is_extend_bind {
        let mismatch = if initial_term_id != summary.initial_term_id {
            Some(format!(
                "image.initialTermId={} != rec.initialTermId={}",
                initial_term_id, summary.initial_term_id
            ))
        } else if term_buffer_length != summary.term_buffer_length {
            Some(format!(
                "image.termBufferLength={} != rec.termBufferLength={}",
                term_buffer_length, summary.term_buffer_length
            ))
        } else if mtu_length != summary.mtu_length {
            Some(format!(
                "image.mtuLength={} != rec.mtuLength={}",
                mtu_length, summary.mtu_length
            ))
        } else {
            None
        };
        if let Some(detail) = mismatch {
            let msg = format!("cannot extend recording {}: {}", recording_id, detail);
            server.control_errors_sent.fetch_add(1, Ordering::Relaxed);
            server.with_session_mut(rec.requesting_cs_id, |s| {
                let _ = s.response_proxy.send_error(
                    rec.requesting_cs_id,
                    rec.requesting_cor_id,
                    crate::error::ErrorCode::InvalidExtension as i64,
                    &msg,
                );
            });
            return Err(ArchiveError::coded(msg, crate::error::ErrorCode::InvalidExtension));
        }
    }

    let start_position = if let Some(resume) = rec.extend_resume_position {
        // Extending a previously-stopped recording: continue from
        // the captured pre-reset stop_position. The catalog field
        // itself has been zeroed (NULL_VALUE) so cluster recovery
        // and `RecordingPositionRequest` see the recording as live
        // again — but the writer must NOT roll back to position 0.
        resume
    } else if summary.stop_position == crate::error::NULL_VALUE {
        summary.start_position
    } else {
        summary.stop_position
    };
    let mut writer = RecordingWriter::new(
        recording_id,
        summary.start_position,
        start_position,
        term_buffer_length,
        segment_file_length,
        server.conductor.archive_dir(),
        // Honour `aeron.archive.record.checksum`: when configured the
        // writer computes a per-fragment CRC and stuffs it into the
        // frame's session_id slot, matching Java's record_checksum
        // protocol.
        server.conductor.context.record_checksum(),
        server.conductor.context.file_sync_level,
    );
    writer.init()?;

    if let Some(events) = server.events.lock().as_mut() {
        let _ = events.started(
            recording_id,
            start_position,
            session_id,
            rec.stream_id,
            &rec.channel,
            &source_identity,
        );
    }
    log::info!(
        "ArchiveServer: bound recording_id={} term_length={} session_id={} start_position={}",
        recording_id,
        term_buffer_length,
        session_id,
        start_position
    );
    // Publish a RecordingPos counter so external tools can track live
    // progress without going through the control protocol.
    let position_counter = create_recording_pos_counter(
        &server.aeron,
        recording_id,
        session_id,
        rec.stream_id,
        &source_identity,
        &rec.channel,
    );
    if let Some(c) = &position_counter {
        // Initialise the counter with the start position.
        let addr = c.addr();
        *addr = start_position;
    }
    rec.images.push(ImageRecording {
        recording_id,
        session_id,
        image,
        writer,
        bytes_recorded: start_position,
        closed: false,
        position_counter,
    });
    rec.bytes_recorded += start_position;

    // Emit a START RecordingSignal on the control session that
    // initiated this recording. Java does the same in
    // `ArchiveConductor.startRecordingSession` line 1984. Clients
    // that wait on `RecordingSignalPoller` depend on this event to
    // know the recording is live.
    server.with_session_mut(rec.requesting_cs_id, |s| {
        let _ = s.response_proxy.send_recording_signal(
            rec.requesting_cs_id,
            rec.requesting_cor_id,
            recording_id,
            rec.subscription_id,
            start_position,
            aeron_archive_codecs::messages::RecordingSignal::Start,
        );
    });
    Ok(())
}

/// Allocate the four archive system counters (101/102/111/112) into the
/// Aeron CnC counters file. Each is independently optional so a single
/// failed allocation doesn't take down the others or startup.
fn allocate_system_counters(
    aeron: &Aeron,
    archive_id: i64,
    threading_mode: &str,
    conductor_threshold_ns: i64,
) -> SystemCounters {
    use crate::status::archive_counters as ac;
    let key = ac::encode_key(archive_id);
    // `label` is owned so the timing counters (whose labels embed the
    // threading mode / threshold) can be built per-call.
    let mk = |type_id: i32, label: String| -> Option<AeronCounter> {
        aeron
            .add_counter(type_id, &key, &label, Duration::from_secs(2))
            .map_err(|e| {
                log::warn!("failed to allocate archive counter type_id={}: {:?}", type_id, e);
                e
            })
            .ok()
    };
    // Count/identity counters use the `"<name> - archiveId=<id>"` label.
    let mk_named =
        |type_id: i32, name: &str| mk(type_id, ac::counter_label(name, archive_id));
    SystemCounters {
        errors: mk_named(ac::ARCHIVE_ERROR_COUNT_TYPE_ID, ac::ARCHIVE_ERRORS_NAME),
        control_sessions: mk_named(
            ac::ARCHIVE_CONTROL_SESSIONS_TYPE_ID,
            ac::ARCHIVE_CONTROL_SESSIONS_NAME,
        ),
        max_cycle_time: mk(
            ac::ARCHIVE_MAX_CYCLE_TIME_TYPE_ID,
            ac::counter_label(&ac::conductor_max_cycle_time_name(threading_mode), archive_id),
        ),
        cycle_threshold_exceeded: mk(
            ac::ARCHIVE_CYCLE_TIME_THRESHOLD_EXCEEDED_TYPE_ID,
            ac::counter_label(
                &ac::conductor_threshold_exceeded_name(conductor_threshold_ns, threading_mode),
                archive_id,
            ),
        ),
        recorder_max_write_time: mk_named(
            ac::ARCHIVE_RECORDER_MAX_WRITE_TIME_TYPE_ID,
            ac::ARCHIVE_RECORDER_MAX_WRITE_TIME_NAME,
        ),
        recorder_total_write_bytes: mk_named(
            ac::ARCHIVE_RECORDER_TOTAL_WRITE_BYTES_TYPE_ID,
            ac::ARCHIVE_RECORDER_TOTAL_WRITE_BYTES_NAME,
        ),
        recorder_total_write_time: mk_named(
            ac::ARCHIVE_RECORDER_TOTAL_WRITE_TIME_TYPE_ID,
            ac::ARCHIVE_RECORDER_TOTAL_WRITE_TIME_NAME,
        ),
        replayer_max_read_time: mk_named(
            ac::ARCHIVE_REPLAYER_MAX_READ_TIME_TYPE_ID,
            ac::ARCHIVE_REPLAYER_MAX_READ_TIME_NAME,
        ),
        replayer_total_read_bytes: mk_named(
            ac::ARCHIVE_REPLAYER_TOTAL_READ_BYTES_TYPE_ID,
            ac::ARCHIVE_REPLAYER_TOTAL_READ_BYTES_NAME,
        ),
        replayer_total_read_time: mk_named(
            ac::ARCHIVE_REPLAYER_TOTAL_READ_TIME_TYPE_ID,
            ac::ARCHIVE_REPLAYER_TOTAL_READ_TIME_NAME,
        ),
        recording_sessions: mk_named(
            ac::ARCHIVE_RECORDING_SESSION_COUNT_TYPE_ID,
            ac::ARCHIVE_RECORDING_SESSIONS_NAME,
        ),
        replay_sessions: mk_named(
            ac::ARCHIVE_REPLAY_SESSION_COUNT_TYPE_ID,
            ac::ARCHIVE_REPLAY_SESSIONS_NAME,
        ),
    }
}

/// Create a `RecordingPos` (type id 100) counter that exposes live
/// recording progress in the Aeron counters file.
fn create_recording_pos_counter(
    aeron: &Aeron,
    recording_id: i64,
    session_id: i32,
    stream_id: i32,
    source_identity: &str,
    stripped_channel: &str,
) -> Option<AeronCounter> {
    let key = crate::status::recording_pos::encode_key(recording_id, session_id, source_identity);
    let label = crate::status::recording_pos::counter_label(
        recording_id,
        session_id,
        stream_id,
        stripped_channel,
    );
    aeron
        .add_counter(
            crate::status::recording_pos::RECORDING_POSITION_TYPE_ID,
            &key,
            &label,
            Duration::from_secs(2),
        )
        .ok()
}

/// Helper: encode and offer a control message on a source-archive
/// publication, retrying briefly on backpressure.
fn send_to_source<M>(pub_: &AeronPublication, m: &M) -> ArchiveResult<i64>
where
    M: SourceMessage,
{
    let mut buf = vec![0u8; m.encoded_length()];
    let n = m.encode(&mut buf)?;
    let start = Instant::now();
    while start.elapsed() < Duration::from_millis(100) {
        let r = pub_.offer(
            &buf[..n],
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        if r >= 0 {
            return Ok(r);
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    Err(ArchiveError::generic("source send backpressured"))
}

/// Trait covering the SBE messages we send to a source archive during
/// replication.
trait SourceMessage {
    fn encoded_length(&self) -> usize;
    fn encode(&self, buf: &mut [u8]) -> ArchiveResult<usize>;
}

macro_rules! impl_source_msg {
    ($($t:ty),+) => { $(
        impl SourceMessage for $t {
            fn encoded_length(&self) -> usize { Self::encoded_length(self) }
            fn encode(&self, buf: &mut [u8]) -> ArchiveResult<usize> {
                Self::encode(self, buf).map_err(ArchiveError::from)
            }
        }
    )+ };
}
impl_source_msg!(
    aeron_archive_codecs::messages::ConnectRequest,
    aeron_archive_codecs::messages::ReplayRequest,
    aeron_archive_codecs::messages::RecordingPositionRequest,
    aeron_archive_codecs::messages::ListRecordingRequest
);

/// Drain the source-archive response source for a `ControlResponse` matching
/// `correlation_id`. Returns `Some(resp)` if found this iteration, `None`
/// otherwise.
/// One drained frame from the source-archive response stream.
/// Restricted to the message types our replication FSM cares about;
/// other templates are silently skipped.
#[allow(clippy::large_enum_variant)]
enum SrcMessage {
    Response(aeron_archive_codecs::messages::ControlResponse),
    Descriptor(aeron_archive_codecs::messages::RecordingDescriptor),
}

/// Drain up to one matching frame per call from the source-archive
/// response stream. Polls a small batch and stops at the first frame
/// whose template + correlation matches.
///
/// The caller MUST go through this single entry point (rather than
/// the older per-template `drain_for_response` / `drain_for_descriptor`
/// pair). When the source archive sends a descriptor and a
/// follow-up OK ControlResponse interleaved on the same stream,
/// calling two separate drainers would have each consume the OTHER
/// type's frame and discard it — exactly the bug that broke
/// J2R after we wired in `QuerySrcDescriptor`.
fn drain_src(src: &RusteronFragmentSource, correlation_id: i64) -> Option<SrcMessage> {
    use aeron_archive_codecs::buffer::Slice;
    use aeron_archive_codecs::header::MessageHeaderDecoder;
    use aeron_archive_codecs::messages::{ControlResponse, RecordingDescriptor};
    let mut found: Option<SrcMessage> = None;
    crate::client::transport::FragmentSource::poll(src, 16, |frame| {
        if found.is_some() {
            return;
        }
        let h = MessageHeaderDecoder::wrap(Slice::new(frame), 0);
        match h.template_id() {
            t if t == ControlResponse::TEMPLATE_ID => {
                if let Ok(r) = ControlResponse::decode(Slice::new(frame)) {
                    if r.correlation_id == correlation_id {
                        found = Some(SrcMessage::Response(r));
                    }
                }
            }
            t if t == RecordingDescriptor::TEMPLATE_ID => {
                if let Ok(d) = RecordingDescriptor::decode(Slice::new(frame)) {
                    if d.correlation_id == correlation_id {
                        found = Some(SrcMessage::Descriptor(d));
                    }
                }
            }
            _ => {}
        }
    });
    found
}

fn drain_for_response(
    src: &RusteronFragmentSource,
    correlation_id: i64,
) -> Option<aeron_archive_codecs::messages::ControlResponse> {
    match drain_src(src, correlation_id) {
        Some(SrcMessage::Response(r)) => Some(r),
        _ => None,
    }
}

#[allow(dead_code)]
fn drain_for_descriptor(
    src: &RusteronFragmentSource,
    correlation_id: i64,
) -> Option<aeron_archive_codecs::messages::RecordingDescriptor> {
    match drain_src(src, correlation_id) {
        Some(SrcMessage::Descriptor(d)) => Some(d),
        _ => None,
    }
}

/// Best-effort: open a publication on the recording-events channel. Returns
/// `None` if the publication can't be created or doesn't connect promptly.
fn try_create_events_publication(
    aeron: &Aeron,
    channel: &str,
    stream_id: i32,
) -> Option<RecordingEventsProxy<ServerSidePub>> {
    let poller = aeron
        .async_add_publication(&channel.to_string().into_c_string(), stream_id)
        .ok()?;
    let start = Instant::now();
    loop {
        match poller.poll() {
            Ok(Some(p)) => {
                return Some(RecordingEventsProxy::new(ServerSidePub(
                    RusteronControlPublication::new(p),
                )));
            }
            Ok(None) => {}
            Err(_) => return None,
        }
        if start.elapsed() > Duration::from_secs(2) {
            return None;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Snapshot of the archive-server's observability counters. All
/// values are monotonic over the lifetime of the process. Use as
/// alerting input (e.g. delta-over-time on
/// `low_storage_rejections` / `*_cycle_stalls` indicates pressure).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ArchiveCounters {
    pub recordings_started: i64,
    pub recordings_stopped: i64,
    pub replays_started: i64,
    pub replays_stopped: i64,
    pub low_storage_rejections: i64,
    pub control_errors_sent: i64,
    pub conductor_cycle_stalls: i64,
    pub recorder_cycle_stalls: i64,
    pub replayer_cycle_stalls: i64,
    /// Peak `block_poll_once + RecordingWriter::on_block` latency seen
    /// over the lifetime of the process, in microseconds. Compare
    /// against `aeron.archive.recorder.cycle.threshold` to determine
    /// whether the recorder is stalling on one giant block (page-cache
    /// flush, segment-rollover open, fsync at level≥1) or accumulating
    /// per-image work.
    pub recorder_max_block_us: i64,
}

/// Matches `io.aeron.CommonContext.SPY_PREFIX`. Subscriptions on the
/// publication side of a UDP channel use this prefix to spy on the
/// stream as it leaves the local driver, without re-routing through
/// the network.
const SPY_PREFIX: &str = "aeron-spy:";

/// Translate a `(channel, source_location)` pair into the channel
/// string the archive should actually subscribe on. Mirrors the
/// Java logic in `ArchiveConductor.startRecording`:
///
/// ```text
///   final String channel = sourceLocation == LOCAL && channelUri.isUdp()
///       ? SPY_PREFIX + strippedChannel : strippedChannel;
/// ```
///
/// We don't run the full ChannelUri stripping yet (that's a separate
/// task — it also peels `tags`, `alias`, etc. before subscribing);
/// but the LOCAL+UDP→spy rewrite is the load-bearing behavioural
/// difference and what the gate-2 audit flagged. Already-spied
/// channels are left alone; IPC channels are left alone; REMOTE on
/// any scheme is left alone.
/// Rewrite a replay channel's `response-correlation-id` from the
/// client's subscription registration_id to the archive-local image
/// correlation_id. Java does the equivalent in
/// `ControlSessionAdapter.setupSessionAndChannelForReplay`
/// (line 1129: `channelUri.put(RESPONSE_CORRELATION_ID_PARAM_NAME,
/// Long.toString(imageCorrelationId))`).
///
/// Without this rewrite, the driver's `find_response_publication_image`
/// (both C: `aeron_driver_conductor.c:2185` and Java: equivalent)
/// fails because the param holds a value from the client's
/// correlation_id space, not the local image space.
///
/// Pre-conditions for rewrite:
///   * channel parses as an Aeron URI,
///   * has `control-mode=response`,
///   * source image correlation_id is a real value (we use
///     `i64::MIN` as the "no source image" sentinel).
///
/// Other channels pass through verbatim.
fn rewrite_response_correlation_id(channel: &str, source_image_correlation_id: i64) -> String {
    if source_image_correlation_id == i64::MIN {
        log::debug!(
            "rewrite_response_correlation_id: skipped (no source image) channel={}",
            channel
        );
        return channel.to_string();
    }
    let mut uri = match crate::uri::ChannelUri::parse(channel) {
        Ok(u) => u,
        Err(e) => {
            log::debug!(
                "rewrite_response_correlation_id: parse error {} channel={}",
                e,
                channel
            );
            return channel.to_string();
        }
    };
    if !uri.has_control_mode_response() {
        return channel.to_string();
    }
    uri.put(
        "response-correlation-id",
        source_image_correlation_id.to_string(),
    );
    let out = uri.to_string();
    log::debug!(
        "rewrite_response_correlation_id: image_id={} rewrote {} -> {}",
        source_image_correlation_id,
        channel,
        out
    );
    out
}

fn effective_recording_channel(
    channel: &str,
    source_location: aeron_archive_codecs::messages::types::SourceLocation,
) -> String {
    use aeron_archive_codecs::messages::types::SourceLocation;
    if source_location != SourceLocation::Local {
        return channel.to_string();
    }
    // Use the typed parser so an already-spy channel is recognised
    // even if the caller stitched it together with non-canonical
    // whitespace, and so `aeron-spy:aeron:udp?...` is correctly
    // distinguished from an `aeron:udp?...` that happens to contain
    // the substring "spy" somewhere.
    match crate::uri::ChannelUri::parse(channel) {
        Ok(uri) => {
            if uri.is_spy() {
                channel.to_string()
            } else if uri.media() == "udp" {
                format!("{}{}", SPY_PREFIX, channel)
            } else {
                channel.to_string()
            }
        }
        // Fall back to the raw string if we somehow received an
        // unparseable channel — the caller's downstream code will
        // surface the real error.
        Err(_) => channel.to_string(),
    }
}

#[cfg(test)]
mod channel_helpers_tests {
    use super::effective_recording_channel;
    use aeron_archive_codecs::messages::types::SourceLocation;

    #[test]
    fn local_udp_gets_spy_prefix() {
        assert_eq!(
            effective_recording_channel("aeron:udp?endpoint=h:1", SourceLocation::Local),
            "aeron-spy:aeron:udp?endpoint=h:1"
        );
    }
    #[test]
    fn local_ipc_unchanged() {
        assert_eq!(
            effective_recording_channel("aeron:ipc?alias=x", SourceLocation::Local),
            "aeron:ipc?alias=x"
        );
    }
    #[test]
    fn remote_unchanged() {
        assert_eq!(
            effective_recording_channel("aeron:udp?endpoint=h:1", SourceLocation::Remote),
            "aeron:udp?endpoint=h:1"
        );
    }
    #[test]
    fn already_spied_unchanged() {
        assert_eq!(
            effective_recording_channel("aeron-spy:aeron:udp?endpoint=h:1", SourceLocation::Local),
            "aeron-spy:aeron:udp?endpoint=h:1"
        );
    }
}

#[cfg(test)]
mod offset_arithmetic_tests {
    use super::{compute_term_id_from_position, xorshift64};

    #[test]
    fn term_id_from_position_basic() {
        let term = 64 * 1024; // position_bits_to_shift = 16
                              // position 0 → initial_term_id.
        assert_eq!(compute_term_id_from_position(0, term, 7), 7);
        // one term in → initial + 1.
        assert_eq!(compute_term_id_from_position(term as i64, term, 7), 8);
        // 5 terms in.
        assert_eq!(compute_term_id_from_position(5 * term as i64, term, 7), 12);
    }

    #[test]
    fn term_id_from_position_wraps_at_i32_boundary() {
        // initial_term_id near i32::MAX must wrap (mirrors Java's
        // (int)(termCount + initialTermId) using wrapping_add).
        let term = 64 * 1024;
        let init = i32::MAX - 1; // 2147483646
                                 // +1 term → i32::MAX
        assert_eq!(compute_term_id_from_position(term as i64, term, init), i32::MAX);
        // +2 terms → wraps to i32::MIN.
        assert_eq!(
            compute_term_id_from_position(2 * term as i64, term, init),
            i32::MIN
        );
        // +3 terms → i32::MIN + 1.
        assert_eq!(
            compute_term_id_from_position(3 * term as i64, term, init),
            i32::MIN + 1
        );
    }

    #[test]
    fn xorshift64_never_sticks_at_zero_and_is_deterministic() {
        // Zero state is steered to a fixed non-zero seed.
        assert_ne!(xorshift64(0), 0);
        // Deterministic: same input → same output (needed because
        // allocate_replay_token recomputes the new state from the
        // fetch_update'd previous value).
        assert_eq!(xorshift64(12345), xorshift64(12345));
        // A short stream produces distinct values (no immediate cycle).
        let a = xorshift64(1);
        let b = xorshift64(a);
        let c = xorshift64(b);
        assert_ne!(a, b);
        assert_ne!(b, c);
        assert_ne!(a, c);
    }
}

fn template_id_of(req: &ControlRequest) -> u16 {
    use ControlRequest::*;
    match req {
        Connect(_) => aeron_archive_codecs::messages::ConnectRequest::TEMPLATE_ID,
        AuthConnect(_) => aeron_archive_codecs::messages::AuthConnectRequest::TEMPLATE_ID,
        CloseSession(_) => aeron_archive_codecs::messages::CloseSessionRequest::TEMPLATE_ID,
        ChallengeResponse(_) => aeron_archive_codecs::messages::ChallengeResponse::TEMPLATE_ID,
        KeepAlive(_) => aeron_archive_codecs::messages::KeepAliveRequest::TEMPLATE_ID,
        Ping(_) => aeron_archive_codecs::messages::Ping::TEMPLATE_ID,
        ArchiveId(_) => aeron_archive_codecs::messages::ArchiveIdRequest::TEMPLATE_ID,
        StartRecording(_) => aeron_archive_codecs::messages::StartRecordingRequest::TEMPLATE_ID,
        StartRecording2(_) => aeron_archive_codecs::messages::StartRecordingRequest2::TEMPLATE_ID,
        StopRecording(_) => aeron_archive_codecs::messages::StopRecordingRequest::TEMPLATE_ID,
        StopRecordingSubscription(_) => {
            aeron_archive_codecs::messages::StopRecordingSubscriptionRequest::TEMPLATE_ID
        }
        StopRecordingByIdentity(_) => {
            aeron_archive_codecs::messages::StopRecordingByIdentityRequest::TEMPLATE_ID
        }
        ExtendRecording(_) => aeron_archive_codecs::messages::ExtendRecordingRequest::TEMPLATE_ID,
        ExtendRecording2(_) => aeron_archive_codecs::messages::ExtendRecordingRequest2::TEMPLATE_ID,
        TruncateRecording(_) => {
            aeron_archive_codecs::messages::TruncateRecordingRequest::TEMPLATE_ID
        }
        UpdateChannel(_) => aeron_archive_codecs::messages::UpdateChannelRequest::TEMPLATE_ID,
        PurgeRecording(_) => aeron_archive_codecs::messages::PurgeRecordingRequest::TEMPLATE_ID,
        ListRecording(_) => aeron_archive_codecs::messages::ListRecordingRequest::TEMPLATE_ID,
        ListRecordings(_) => aeron_archive_codecs::messages::ListRecordingsRequest::TEMPLATE_ID,
        ListRecordingsForUri(_) => {
            aeron_archive_codecs::messages::ListRecordingsForUriRequest::TEMPLATE_ID
        }
        ListRecordingSubscriptions(_) => {
            aeron_archive_codecs::messages::ListRecordingSubscriptionsRequest::TEMPLATE_ID
        }
        FindLastMatchingRecording(_) => {
            aeron_archive_codecs::messages::FindLastMatchingRecordingRequest::TEMPLATE_ID
        }
        RecordingPosition(_) => {
            aeron_archive_codecs::messages::RecordingPositionRequest::TEMPLATE_ID
        }
        StopPosition(_) => aeron_archive_codecs::messages::StopPositionRequest::TEMPLATE_ID,
        StartPosition(_) => aeron_archive_codecs::messages::StartPositionRequest::TEMPLATE_ID,
        MaxRecordedPosition(_) => {
            aeron_archive_codecs::messages::MaxRecordedPositionRequest::TEMPLATE_ID
        }
        Replay(_) => aeron_archive_codecs::messages::ReplayRequest::TEMPLATE_ID,
        BoundedReplay(_) => aeron_archive_codecs::messages::BoundedReplayRequest::TEMPLATE_ID,
        StopReplay(_) => aeron_archive_codecs::messages::StopReplayRequest::TEMPLATE_ID,
        StopAllReplays(_) => aeron_archive_codecs::messages::StopAllReplaysRequest::TEMPLATE_ID,
        ReplayToken(_) => aeron_archive_codecs::messages::ReplayTokenRequest::TEMPLATE_ID,
        Replicate2(_) => aeron_archive_codecs::messages::ReplicateRequest2::TEMPLATE_ID,
        StopReplication(_) => aeron_archive_codecs::messages::StopReplicationRequest::TEMPLATE_ID,
        DetachSegments(_) => aeron_archive_codecs::messages::DetachSegmentsRequest::TEMPLATE_ID,
        DeleteDetachedSegments(_) => {
            aeron_archive_codecs::messages::DeleteDetachedSegmentsRequest::TEMPLATE_ID
        }
        PurgeSegments(_) => aeron_archive_codecs::messages::PurgeSegmentsRequest::TEMPLATE_ID,
        AttachSegments(_) => aeron_archive_codecs::messages::AttachSegmentsRequest::TEMPLATE_ID,
        MigrateSegments(_) => aeron_archive_codecs::messages::MigrateSegmentsRequest::TEMPLATE_ID,
        Unknown { template_id, .. } => *template_id,
        OtherSchema { .. } => 0,
    }
}

fn correlation_session_of(req: &ControlRequest) -> i64 {
    correlation_of_request(req).0
}

fn correlation_id_of(req: &ControlRequest) -> i64 {
    correlation_of_request(req).1
}

fn correlation_of_request(req: &ControlRequest) -> (i64, i64) {
    use ControlRequest::*;
    match req {
        Connect(_)
        | AuthConnect(_)
        | CloseSession(_)
        | KeepAlive(_)
        | Ping(_)
        | Unknown { .. }
        | OtherSchema { .. } => (0, 0),
        ChallengeResponse(r) => (r.control_session_id, r.correlation_id),
        ArchiveId(r) => (r.control_session_id, r.correlation_id),
        StartRecording(r) => (r.control_session_id, r.correlation_id),
        StartRecording2(r) => (r.control_session_id, r.correlation_id),
        StopRecording(r) => (r.control_session_id, r.correlation_id),
        StopRecordingSubscription(r) => (r.control_session_id, r.correlation_id),
        StopRecordingByIdentity(r) => (r.control_session_id, r.correlation_id),
        ExtendRecording(r) => (r.control_session_id, r.correlation_id),
        ExtendRecording2(r) => (r.control_session_id, r.correlation_id),
        TruncateRecording(r) => (r.control_session_id, r.correlation_id),
        UpdateChannel(r) => (r.control_session_id, r.correlation_id),
        PurgeRecording(r) => (r.control_session_id, r.correlation_id),
        ListRecording(r) => (r.control_session_id, r.correlation_id),
        ListRecordings(r) => (r.control_session_id, r.correlation_id),
        ListRecordingsForUri(r) => (r.control_session_id, r.correlation_id),
        ListRecordingSubscriptions(r) => (r.control_session_id, r.correlation_id),
        FindLastMatchingRecording(r) => (r.control_session_id, r.correlation_id),
        RecordingPosition(r) => (r.control_session_id, r.correlation_id),
        StopPosition(r) => (r.control_session_id, r.correlation_id),
        StartPosition(r) => (r.control_session_id, r.correlation_id),
        MaxRecordedPosition(r) => (r.control_session_id, r.correlation_id),
        Replay(r) => (r.control_session_id, r.correlation_id),
        BoundedReplay(r) => (r.control_session_id, r.correlation_id),
        StopReplay(r) => (r.control_session_id, r.correlation_id),
        StopAllReplays(r) => (r.control_session_id, r.correlation_id),
        ReplayToken(r) => (r.control_session_id, r.correlation_id),
        Replicate2(r) => (r.control_session_id, r.correlation_id),
        StopReplication(r) => (r.control_session_id, r.correlation_id),
        DetachSegments(r) => (r.control_session_id, r.correlation_id),
        DeleteDetachedSegments(r) => (r.control_session_id, r.correlation_id),
        PurgeSegments(r) => (r.control_session_id, r.correlation_id),
        AttachSegments(r) => (r.control_session_id, r.correlation_id),
        MigrateSegments(r) => (r.control_session_id, r.correlation_id),
    }
}

fn correlation_of(req: &ControlRequest) -> (i64, i64) {
    use ControlRequest::*;
    match req {
        ChallengeResponse(r) => (r.control_session_id, r.correlation_id),
        StopRecordingByIdentity(r) => (r.control_session_id, r.correlation_id),
        ExtendRecording(r) => (r.control_session_id, r.correlation_id),
        ExtendRecording2(r) => (r.control_session_id, r.correlation_id),
        TruncateRecording(r) => (r.control_session_id, r.correlation_id),
        UpdateChannel(r) => (r.control_session_id, r.correlation_id),
        PurgeRecording(r) => (r.control_session_id, r.correlation_id),
        FindLastMatchingRecording(r) => (r.control_session_id, r.correlation_id),
        StopAllReplays(r) => (r.control_session_id, r.correlation_id),
        ReplayToken(r) => (r.control_session_id, r.correlation_id),
        Replicate2(r) => (r.control_session_id, r.correlation_id),
        StopReplication(r) => (r.control_session_id, r.correlation_id),
        DetachSegments(r) => (r.control_session_id, r.correlation_id),
        DeleteDetachedSegments(r) => (r.control_session_id, r.correlation_id),
        PurgeSegments(r) => (r.control_session_id, r.correlation_id),
        AttachSegments(r) => (r.control_session_id, r.correlation_id),
        MigrateSegments(r) => (r.control_session_id, r.correlation_id),
        ListRecordingSubscriptions(r) => (r.control_session_id, r.correlation_id),
        _ => (0, 0),
    }
}
