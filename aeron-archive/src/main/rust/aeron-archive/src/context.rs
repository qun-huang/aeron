//! `Archive::Context` — port of `io.aeron.archive.Archive.Context`.
//!
//! Pure configuration / validation. Defaults match the `@Config` annotated
//! constants in Java's `Archive.Configuration`.

use std::path::PathBuf;

use crate::error::{ArchiveError, ArchiveResult};

/// Mirrors `Archive.Configuration.ARCHIVE_DIR_DEFAULT`.
pub const ARCHIVE_DIR_DEFAULT: &str = "aeron-archive";

/// Mirrors `Archive.Configuration.SEGMENT_FILE_LENGTH_DEFAULT`.
pub const SEGMENT_FILE_LENGTH_DEFAULT: i32 = 128 * 1024 * 1024;

/// Mirrors `Archive.Configuration.FILE_IO_MAX_LENGTH_DEFAULT`.
pub const FILE_IO_MAX_LENGTH_DEFAULT: i32 = 1024 * 1024;

/// Mirrors `Archive.Configuration.MAX_CONCURRENT_RECORDINGS_DEFAULT`.
pub const MAX_CONCURRENT_RECORDINGS_DEFAULT: i32 = 20;

/// Mirrors `Archive.Configuration.MAX_CONCURRENT_REPLAYS_DEFAULT`.
pub const MAX_CONCURRENT_REPLAYS_DEFAULT: i32 = 20;

/// Mirrors `Archive.Configuration.LOW_STORAGE_SPACE_THRESHOLD_DEFAULT`.
pub const LOW_STORAGE_SPACE_THRESHOLD_DEFAULT: i64 = SEGMENT_FILE_LENGTH_DEFAULT as i64;

/// `ArchiveThreadingMode` — values match the Java enum exactly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ArchiveThreadingMode {
    /// Default — runs each agent on its own thread.
    #[default]
    Dedicated,
    /// Shares a single thread between agents.
    Shared,
    /// Caller drives the conductor via `AgentInvoker`.
    Invoker,
}

/// Server-side configuration. The `Archive` constructor consumes this; the
/// fields all have sensible defaults matching the Java side.
#[derive(Debug, Clone)]
pub struct ArchiveContext {
    pub archive_dir: PathBuf,
    pub mark_file_dir: Option<PathBuf>,
    pub control_channel: String,
    pub control_stream_id: i32,
    /// `aeron.archive.control.channel.enabled` (Java default true).
    /// When false the server doesn't open the remote (UDP) control
    /// listener; only the always-on local IPC listener is available.
    pub control_channel_enabled: bool,
    /// `aeron.archive.connect.timeout` (Java default 5 s) — millis a
    /// control session has to make progress before the conductor
    /// evicts it. Zero disables the check.
    pub connect_timeout_ms: i64,
    /// `aeron.archive.session.liveness.check.interval` (Java default
    /// 1 s) — millis between conductor sweeps that evict timed-out
    /// sessions.
    pub session_liveness_check_interval_ms: i64,
    /// `aeron.archive.replay.linger.timeout` — millis a completed
    /// replay's publication is held open after the last fragment was
    /// offered. Holds the publication around long enough for a late
    /// ReplayMerge subscriber to attach without missing the tail.
    /// Java defaults to the driver's publication-linger; 5 s is a
    /// reasonable production value. Zero disables linger and matches
    /// the current Rust behaviour (drop immediately).
    pub replay_linger_timeout_ms: i64,
    /// `aeron.archive.conductor.cycle.threshold` — millis above
    /// which a single conductor duty-cycle iteration counts as a
    /// stall. Counter exposure mirrors Java's DutyCycleStallTracker.
    pub conductor_cycle_threshold_ms: i64,
    /// `aeron.archive.recorder.cycle.threshold` — same as above for
    /// the recorder loop.
    pub recorder_cycle_threshold_ms: i64,
    /// `aeron.archive.replayer.cycle.threshold` — same as above for
    /// the replayer loop.
    pub replayer_cycle_threshold_ms: i64,
    pub local_control_channel: String,
    pub local_control_stream_id: i32,
    pub recording_events_channel: String,
    pub recording_events_stream_id: i32,
    pub recording_events_enabled: bool,
    pub replication_channel: Option<String>,
    pub aeron_directory: Option<PathBuf>,

    pub segment_file_length: i32,
    pub file_io_max_length: i32,
    pub file_sync_level: i32,
    pub catalog_file_sync_level: i32,
    pub catalog_capacity: i64,
    pub max_concurrent_recordings: i32,
    pub max_concurrent_replays: i32,
    pub low_storage_space_threshold: i64,
    pub max_catalog_entries: i64,

    pub threading_mode: ArchiveThreadingMode,
    pub archive_id: i64,
    pub error_buffer_length: i32,

    pub record_checksum_name: Option<String>,
    pub replay_checksum_name: Option<String>,

    /// Idle strategy class name (`aeron.archive.idle.strategy`).
    pub idle_strategy_name: Option<String>,
    /// Recorder idle strategy (`aeron.archive.recorder.idle.strategy`).
    pub recorder_idle_strategy_name: Option<String>,
    /// Replayer idle strategy (`aeron.archive.replayer.idle.strategy`).
    pub replayer_idle_strategy_name: Option<String>,

    /// Authenticator supplier class name
    /// (`aeron.archive.authenticator.supplier`).
    pub authenticator_supplier_name: Option<String>,
    /// Authorisation service supplier class name
    /// (`aeron.archive.authorisation.service.supplier`).
    pub authorisation_service_supplier_name: Option<String>,

    /// `aeron.term.buffer.length` and friends — used when the embedded
    /// driver is launched in-process.
    pub term_buffer_length: i32,
    pub ipc_term_buffer_length: i32,

    /// If true, `archive-server` skips launching its own embedded media
    /// driver and attaches to the one already running at `aeron_directory`.
    /// Production deployments typically want this so the archive shares a
    /// driver with other Aeron clients (matches Java
    /// `Archive.launch(...)` vs `ArchivingMediaDriver.launch(...)`).
    pub skip_embedded_driver: bool,

    /// "Production deployment" lockdown. When set, the binary refuses to
    /// auto-spawn an embedded media driver under any circumstances; an
    /// external `aeronmd` must already be running at `aeron_directory`.
    /// Set via `aeron.archive.production.mode=true`. Distinct from
    /// `skip_embedded_driver` (which is a per-invocation choice) — this
    /// is a deploy-environment assertion that overrides defaults and any
    /// stray flag. Useful for production manifests / k8s ConfigMaps to
    /// catch accidental embedded-driver startup.
    pub production_mode: bool,

    /// `aeron.dir.delete.on.start` (passed to embedded driver).
    pub aeron_dir_delete_on_start: bool,
    /// `aeron.dir.delete.on.shutdown` (passed to embedded driver).
    pub aeron_dir_delete_on_shutdown: bool,

    /// `aeron.archive.dir.delete.on.start` — when true the archive
    /// removes its `archive_dir` (segments + catalog) at startup. The
    /// driver-level `aeron.dir.delete.on.start` only wipes the Aeron
    /// shared-memory dir; this property is the corresponding switch
    /// for the archive data dir.
    pub archive_dir_delete_on_start: bool,
}

impl Default for ArchiveContext {
    fn default() -> Self {
        Self {
            archive_dir: PathBuf::from(ARCHIVE_DIR_DEFAULT),
            mark_file_dir: None,
            control_channel: "aeron:udp?endpoint=localhost:8010".into(),
            control_stream_id: 10,
            control_channel_enabled: true,
            connect_timeout_ms: 5_000,
            session_liveness_check_interval_ms: 1_000,
            replay_linger_timeout_ms: 5_000,
            // Java defaults: 100 ms for all three duty-cycle trackers.
            conductor_cycle_threshold_ms: 100,
            recorder_cycle_threshold_ms: 100,
            replayer_cycle_threshold_ms: 100,
            // Match Java's LOCAL_CONTROL_CHANNEL_DEFAULT and
            // LOCAL_CONTROL_STREAM_ID_DEFAULT exactly.
            local_control_channel: "aeron:ipc?term-length=64k".into(),
            local_control_stream_id: 10,
            recording_events_channel: "aeron:udp?endpoint=localhost:8030".into(),
            recording_events_stream_id: 30,
            // Match Java Archive.Configuration.RECORDING_EVENTS_ENABLED_DEFAULT.
            recording_events_enabled: false,
            replication_channel: None,
            aeron_directory: None,

            segment_file_length: SEGMENT_FILE_LENGTH_DEFAULT,
            file_io_max_length: FILE_IO_MAX_LENGTH_DEFAULT,
            file_sync_level: 0,
            catalog_file_sync_level: 0,
            catalog_capacity: crate::catalog::DEFAULT_CAPACITY,
            max_concurrent_recordings: MAX_CONCURRENT_RECORDINGS_DEFAULT,
            max_concurrent_replays: MAX_CONCURRENT_REPLAYS_DEFAULT,
            low_storage_space_threshold: LOW_STORAGE_SPACE_THRESHOLD_DEFAULT,
            max_catalog_entries: 8 * 1024,

            threading_mode: ArchiveThreadingMode::default(),
            archive_id: crate::error::NULL_VALUE,
            error_buffer_length: 1024 * 1024,

            record_checksum_name: None,
            replay_checksum_name: None,

            idle_strategy_name: None,
            recorder_idle_strategy_name: None,
            replayer_idle_strategy_name: None,

            authenticator_supplier_name: None,
            authorisation_service_supplier_name: None,

            term_buffer_length: 64 * 1024,
            ipc_term_buffer_length: 64 * 1024,

            skip_embedded_driver: false,
            production_mode: false,

            aeron_dir_delete_on_start: false,
            aeron_dir_delete_on_shutdown: false,
            archive_dir_delete_on_start: false,
        }
    }
}

/// Properties that Java archive honours but this Rust port does not yet
/// implement. Passing any of these at startup is treated as an error so
/// operators don't silently lose durability, security, or lifecycle
/// behaviour. Set `aeron.archive.unsupported.properties.allow=true` (or
/// call [`apply_java_property_permissive`]) to demote to a warning
/// during gradual rollout / test rigs.
///
/// The four security/integrity props (authenticator, authorisation,
/// record-checksum, replay-checksum) are handled value-conditionally
/// in [`apply_java_property_with`] — e.g. passing the canonical Java
/// default `DefaultAuthenticatorSupplier` is accepted as a no-op
/// because the no-auth path matches its semantics; only custom FQCNs
/// that this port can't honour trip the rejection.
pub const KNOWN_UNSUPPORTED_PROPERTIES: &[&str] = &[
    // server-side properties the Rust port has no implementation for
    "aeron.archive.control.mtu.length",
    "aeron.archive.control.term.buffer.length",
    "aeron.archive.control.term.buffer.sparse",
    // client-side properties (`AeronArchive.Configuration`). The
    // archive-server binary doesn't have a Java-equivalent
    // `AeronArchive.Context`; these properties exist for the *client*
    // of an archive, not the archive itself. We reject them so an
    // operator who copies a Java archive client's `-D` flags into the
    // server invocation gets a clear "this isn't where that goes"
    // error instead of silent acceptance.
    "aeron.archive.message.timeout",
    "aeron.archive.message.retry.attempts",
    "aeron.archive.control.response.channel",
    "aeron.archive.control.response.stream.id",
    "aeron.archive.client.name",
];

fn is_default_auth(value: &str) -> bool {
    value.is_empty()
        || value == "io.aeron.security.DefaultAuthenticatorSupplier"
        || value.contains("Default")
}
fn is_sample_auth(value: &str) -> bool {
    value.contains("Sample")
}
fn is_default_authorisation(value: &str) -> bool {
    value.is_empty() || value.contains("Default") || value.contains("AllowAll")
}

/// Parse Java-style duration strings into milliseconds. Accepts
/// raw numerics (assumed ms), `Ns`/`Nms`/`Nus`/`Nns`. Java's
/// `SystemUtil.parseDuration` is the reference; this is a subset
/// sufficient for the archive's connect / liveness properties.
fn parse_duration_ms(value: &str) -> Option<i64> {
    let v = value.trim();
    if v.is_empty() {
        return None;
    }
    let (num_part, mult_ns_per_unit): (&str, i64) = if let Some(s) = v.strip_suffix("ms") {
        (s, 1_000_000)
    } else if let Some(s) = v.strip_suffix("us") {
        (s, 1_000)
    } else if let Some(s) = v.strip_suffix("ns") {
        (s, 1)
    } else if let Some(s) = v.strip_suffix('s') {
        (s, 1_000_000_000)
    } else {
        // Bare numeric — interpret as milliseconds for archive timeouts
        // (matches the convention used elsewhere in this port).
        return v.parse().ok();
    };
    let n: i64 = num_part.parse().ok()?;
    let total_ns = n.checked_mul(mult_ns_per_unit)?;
    Some(total_ns / 1_000_000)
}

/// Parse Java-style `-Daeron.*=value` system properties into an
/// `ArchiveContext`. Returns:
///   * `Ok(())` for properties this port applies, including
///     `aeron.archive.max.catalog.entries` (deprecated by Java and a
///     no-op there too);
///   * `Err(_)` for any property in [`KNOWN_UNSUPPORTED_PROPERTIES`] —
///     the operator must either drop the property, implement it, or
///     opt into [`apply_java_property_permissive`];
///   * `Ok(())` and a `log::warn!` for truly-unknown properties, mirroring
///     the JVM's tolerance of stray `-Dsome.other.tool=...` args.
pub fn apply_java_property(ctx: &mut ArchiveContext, key: &str, value: &str) -> ArchiveResult<()> {
    apply_java_property_with(ctx, key, value, false)
}

/// Same as [`apply_java_property`] but demotes the
/// [`KNOWN_UNSUPPORTED_PROPERTIES`] error to a warning.
pub fn apply_java_property_permissive(
    ctx: &mut ArchiveContext,
    key: &str,
    value: &str,
) -> ArchiveResult<()> {
    apply_java_property_with(ctx, key, value, true)
}

fn apply_java_property_with(
    ctx: &mut ArchiveContext,
    key: &str,
    value: &str,
    permissive: bool,
) -> ArchiveResult<()> {
    fn parse_bool(v: &str) -> Option<bool> {
        match v.to_lowercase().as_str() {
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            _ => None,
        }
    }
    fn parse_size(v: &str) -> Option<i64> {
        // Matches agrona `SystemUtil.parseSize`:
        //  - integer or decimal value (so "1.5g" → 1610612736);
        //  - optional final suffix `k`/`K` (×1024), `m`/`M` (×1024²),
        //    `g`/`G` (×1024³), `t`/`T` (×1024⁴);
        //  - no suffix → raw byte count.
        let s = v.trim();
        if let Ok(n) = s.parse::<i64>() {
            return Some(n);
        }
        // Accept decimal first (e.g. "1.5" alone, no suffix — rare).
        if let Ok(f) = s.parse::<f64>() {
            if f.is_finite() && f >= 0.0 {
                return Some(f as i64);
            }
        }
        let bytes = s.as_bytes();
        if bytes.is_empty() {
            return None;
        }
        let last = bytes[bytes.len() - 1];
        let multiplier: i64 = match last {
            b'k' | b'K' => 1024,
            b'm' | b'M' => 1024 * 1024,
            b'g' | b'G' => 1024 * 1024 * 1024,
            b't' | b'T' => 1024_i64.pow(4),
            _ => return None,
        };
        let num_str = &s[..s.len() - 1];
        let value = if let Ok(n) = num_str.parse::<i64>() {
            n.checked_mul(multiplier)?
        } else if let Ok(f) = num_str.parse::<f64>() {
            if !f.is_finite() || f < 0.0 {
                return None;
            }
            (f * multiplier as f64) as i64
        } else {
            return None;
        };
        Some(value)
    }
    match key {
        "aeron.dir" => ctx.aeron_directory = Some(value.into()),
        "aeron.dir.delete.on.start" => {
            if let Some(b) = parse_bool(value) {
                ctx.aeron_dir_delete_on_start = b;
            }
        }
        "aeron.dir.delete.on.shutdown" => {
            if let Some(b) = parse_bool(value) {
                ctx.aeron_dir_delete_on_shutdown = b;
            }
        }
        "aeron.term.buffer.length" => {
            if let Some(n) = parse_size(value) {
                ctx.term_buffer_length = n as i32;
            }
        }
        "aeron.ipc.term.buffer.length" => {
            if let Some(n) = parse_size(value) {
                ctx.ipc_term_buffer_length = n as i32;
            }
        }
        "aeron.archive.dir" => ctx.archive_dir = value.into(),
        "aeron.archive.dir.delete.on.start" => {
            if let Some(b) = parse_bool(value) {
                ctx.archive_dir_delete_on_start = b;
            }
        }
        "aeron.archive.mark.file.dir" => ctx.mark_file_dir = Some(value.into()),
        "aeron.archive.control.channel" => ctx.control_channel = value.into(),
        "aeron.archive.control.stream.id" => {
            if let Ok(n) = value.parse() {
                ctx.control_stream_id = n;
            }
        }
        "aeron.archive.control.channel.enabled" => {
            if let Some(b) = parse_bool(value) {
                ctx.control_channel_enabled = b;
            }
        }
        "aeron.archive.connect.timeout" => {
            // Java accepts duration strings like "5s", "500ms". We
            // currently take milliseconds — accept "Ns" / "Nms" / raw
            // numeric millis.
            if let Some(ms) = parse_duration_ms(value) {
                ctx.connect_timeout_ms = ms;
            }
        }
        "aeron.archive.session.liveness.check.interval" => {
            if let Some(ms) = parse_duration_ms(value) {
                ctx.session_liveness_check_interval_ms = ms;
            }
        }
        "aeron.archive.replay.linger.timeout" => {
            if let Some(ms) = parse_duration_ms(value) {
                ctx.replay_linger_timeout_ms = ms;
            }
        }
        "aeron.archive.conductor.cycle.threshold" => {
            if let Some(ms) = parse_duration_ms(value) {
                ctx.conductor_cycle_threshold_ms = ms;
            }
        }
        "aeron.archive.recorder.cycle.threshold" => {
            if let Some(ms) = parse_duration_ms(value) {
                ctx.recorder_cycle_threshold_ms = ms;
            }
        }
        "aeron.archive.replayer.cycle.threshold" => {
            if let Some(ms) = parse_duration_ms(value) {
                ctx.replayer_cycle_threshold_ms = ms;
            }
        }
        "aeron.archive.local.control.channel" => ctx.local_control_channel = value.into(),
        "aeron.archive.local.control.stream.id" => {
            if let Ok(n) = value.parse() {
                ctx.local_control_stream_id = n;
            }
        }
        "aeron.archive.recording.events.channel" => ctx.recording_events_channel = value.into(),
        "aeron.archive.recording.events.stream.id" => {
            if let Ok(n) = value.parse() {
                ctx.recording_events_stream_id = n;
            }
        }
        "aeron.archive.recording.events.enabled" => {
            if let Some(b) = parse_bool(value) {
                ctx.recording_events_enabled = b;
            }
        }
        "aeron.archive.replication.channel" => ctx.replication_channel = Some(value.into()),
        "aeron.archive.id" => {
            if let Ok(n) = value.parse() {
                ctx.archive_id = n;
            }
        }
        "aeron.archive.segment.file.length" => {
            if let Some(n) = parse_size(value) {
                ctx.segment_file_length = n as i32;
            }
        }
        "aeron.archive.file.io.max.length" => {
            if let Some(n) = parse_size(value) {
                ctx.file_io_max_length = n as i32;
            }
        }
        "aeron.archive.file.sync.level" => {
            if let Ok(n) = value.parse() {
                ctx.file_sync_level = n;
            }
        }
        "aeron.archive.catalog.file.sync.level" => {
            if let Ok(n) = value.parse() {
                ctx.catalog_file_sync_level = n;
            }
        }
        "aeron.archive.catalog.capacity" => {
            if let Some(n) = parse_size(value) {
                ctx.catalog_capacity = n;
            }
        }
        "aeron.archive.max.catalog.entries" => {
            if let Ok(n) = value.parse() {
                ctx.max_catalog_entries = n;
            }
        }
        "aeron.archive.max.concurrent.recordings" => {
            if let Ok(n) = value.parse() {
                ctx.max_concurrent_recordings = n;
            }
        }
        "aeron.archive.max.concurrent.replays" => {
            if let Ok(n) = value.parse() {
                ctx.max_concurrent_replays = n;
            }
        }
        "aeron.archive.low.storage.space.threshold" => {
            if let Some(n) = parse_size(value) {
                ctx.low_storage_space_threshold = n;
            }
        }
        "aeron.archive.threading.mode" => match value.to_uppercase().as_str() {
            "DEDICATED" => ctx.threading_mode = ArchiveThreadingMode::Dedicated,
            "SHARED" => ctx.threading_mode = ArchiveThreadingMode::Shared,
            "INVOKER" => ctx.threading_mode = ArchiveThreadingMode::Invoker,
            _ => {}
        },
        "aeron.archive.idle.strategy" => ctx.idle_strategy_name = Some(value.into()),
        "aeron.archive.recorder.idle.strategy" => {
            ctx.recorder_idle_strategy_name = Some(value.into())
        }
        "aeron.archive.replayer.idle.strategy" => {
            ctx.replayer_idle_strategy_name = Some(value.into())
        }
        "aeron.archive.error.buffer.length" => {
            if let Some(n) = parse_size(value) {
                ctx.error_buffer_length = n as i32;
            }
        }
        "aeron.archive.record.checksum" => {
            if value.is_empty() {
                // empty = "no checksum" — same as Java's default
            } else if crate::checksum::from_name(value).is_some() {
                // Known checksum name (CRC-32 / CRC-32C / Java FQCN
                // aliases). RecordingWriter consults
                // `ArchiveContext::record_checksum()` at open time.
                ctx.record_checksum_name = Some(value.into());
            } else {
                let msg = format!(
                    "aeron.archive.record.checksum='{}' is not a known checksum (try \
                     CRC-32 or CRC-32C).",
                    value
                );
                if permissive {
                    log::warn!("{}", msg);
                    ctx.record_checksum_name = Some(value.into());
                } else {
                    return Err(ArchiveError::generic(msg));
                }
            }
        }
        "aeron.archive.replay.checksum" => {
            if value.is_empty() {
                // empty = "no checksum" — same as Java's default
            } else if crate::checksum::from_name(value).is_some() {
                // Known checksum name. The replay loop calls
                // `ArchiveContext::replay_checksum()` at StartReplay
                // time and verifies per-fragment CRCs against the
                // stored session_id slot before forwarding to the
                // replay publication.
                ctx.replay_checksum_name = Some(value.into());
            } else {
                let msg = format!(
                    "aeron.archive.replay.checksum='{}' is not a known checksum (try \
                     CRC-32 or CRC-32C).",
                    value
                );
                if permissive {
                    log::warn!("{}", msg);
                    ctx.replay_checksum_name = Some(value.into());
                } else {
                    return Err(ArchiveError::generic(msg));
                }
            }
        }
        "aeron.archive.authenticator.supplier" => {
            // Accept built-in FQCNs (DefaultAuthenticatorSupplier, Sample*)
            // OR anything explicitly registered with
            // `aeron_archive::server::register_authenticator` before
            // this point. Operators who need to plug in their own
            // Rust authenticator do so via the registry — same
            // observable contract as Java's reflection, just static
            // instead of dynamic.
            if is_default_auth(value)
                || is_sample_auth(value)
                || crate::server::has_authenticator(value)
            {
                ctx.authenticator_supplier_name = Some(value.into());
            } else {
                let msg = format!(
                    "aeron.archive.authenticator.supplier='{}' is not implemented in this \
                     Rust port (only DefaultAuthenticatorSupplier-equivalent, Sample*, or \
                     names registered via aeron_archive::server::register_authenticator \
                     are accepted). To register a custom Rust authenticator, call \
                     register_authenticator(\"{}\", ||  Box::new(MyAuth::new())) before \
                     starting the server.",
                    value, value
                );
                if permissive {
                    log::warn!("{}", msg);
                    ctx.authenticator_supplier_name = Some(value.into());
                } else {
                    return Err(ArchiveError::generic(msg));
                }
            }
        }
        "aeron.archive.authorisation.service.supplier" => {
            if is_default_authorisation(value) {
                ctx.authorisation_service_supplier_name = Some(value.into());
            } else {
                let msg = format!(
                    "aeron.archive.authorisation.service.supplier='{}' is not implemented in \
                     this Rust port (only the allow-all default is wired). Configured \
                     authorisers would not be enforced.",
                    value
                );
                if permissive {
                    log::warn!("{}", msg);
                    ctx.authorisation_service_supplier_name = Some(value.into());
                } else {
                    return Err(ArchiveError::generic(msg));
                }
            }
        }
        "aeron.archive.skip.embedded.driver" | "aeron.archive.no.embedded.driver" => {
            if let Some(b) = parse_bool(value) {
                ctx.skip_embedded_driver = b;
            }
        }
        "aeron.archive.production.mode" => {
            if let Some(b) = parse_bool(value) {
                ctx.production_mode = b;
                if b {
                    // Implies external-driver-only. Don't override an
                    // explicit `skip.embedded.driver=false` (operator error
                    // there should be flagged loudly at boot — see
                    // archive_server.rs) but force the safer default.
                    ctx.skip_embedded_driver = true;
                }
            }
        }
        // The opt-in escape hatch itself is consumed up the stack — it's
        // valid to see it here when callers re-apply props in a single
        // pass; accept silently.
        "aeron.archive.unsupported.properties.allow" => {}
        other if KNOWN_UNSUPPORTED_PROPERTIES.contains(&other) => {
            let msg = format!(
                "archive property '{}' is documented but not implemented in this Rust port \
                 (value provided: {}). See KNOWN_UNSUPPORTED_PROPERTIES in context.rs. \
                 Pass -Daeron.archive.unsupported.properties.allow=true to downgrade to a warning.",
                other, value
            );
            if permissive {
                log::warn!("{}", msg);
            } else {
                return Err(ArchiveError::generic(msg));
            }
        }
        _ => {
            // Truly unknown — likely a non-archive `-D` propagated by the
            // launcher (e.g. tooling, JVM-only flags). Java archive
            // tolerates these; emit a debug log and move on.
            log::debug!("archive ignoring unrecognised property '{}'={}", key, value);
        }
    }
    Ok(())
}

impl ArchiveContext {
    pub fn new() -> Self {
        Self::default()
    }

    /// Validate context — equivalent of `Archive.Context.conclude()` for the
    /// fields we care about in this port. Stricter (rejects nonsense) but
    /// not exhaustive.
    pub fn conclude(&mut self) -> ArchiveResult<()> {
        if self.segment_file_length <= 0
            || (self.segment_file_length & (self.segment_file_length - 1)) != 0
        {
            return Err(ArchiveError::generic(format!(
                "segment_file_length must be positive power of 2, got {}",
                self.segment_file_length
            )));
        }
        if self.file_io_max_length <= 0
            || (self.file_io_max_length & (self.file_io_max_length - 1)) != 0
        {
            return Err(ArchiveError::generic(format!(
                "file_io_max_length must be positive power of 2, got {}",
                self.file_io_max_length
            )));
        }
        if self.max_concurrent_recordings < 1 {
            return Err(ArchiveError::generic(
                "max_concurrent_recordings must be >= 1",
            ));
        }
        if self.max_concurrent_replays < 1 {
            return Err(ArchiveError::generic("max_concurrent_replays must be >= 1"));
        }
        if self.catalog_capacity < crate::catalog::MIN_CAPACITY {
            return Err(ArchiveError::generic(format!(
                "catalog_capacity must be >= {}",
                crate::catalog::MIN_CAPACITY
            )));
        }
        if self.error_buffer_length <= 0 {
            return Err(ArchiveError::generic("error_buffer_length must be > 0"));
        }
        // Default mark_file_dir to archive_dir if unset.
        if self.mark_file_dir.is_none() {
            self.mark_file_dir = Some(self.archive_dir.clone());
        }
        Ok(())
    }

    pub fn record_checksum(&self) -> Option<Box<dyn crate::checksum::Checksum>> {
        self.record_checksum_name
            .as_deref()
            .and_then(crate::checksum::from_name)
    }

    pub fn replay_checksum(&self) -> Option<Box<dyn crate::checksum::Checksum>> {
        self.replay_checksum_name
            .as_deref()
            .and_then(crate::checksum::from_name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_java_properties() {
        let mut c = ArchiveContext::default();
        apply_java_property(&mut c, "aeron.archive.dir", "/var/archive").unwrap();
        apply_java_property(&mut c, "aeron.archive.threading.mode", "SHARED").unwrap();
        apply_java_property(&mut c, "aeron.archive.segment.file.length", "256m").unwrap();
        apply_java_property(&mut c, "aeron.archive.recording.events.enabled", "false").unwrap();
        apply_java_property(
            &mut c,
            "aeron.archive.idle.strategy",
            "org.agrona.concurrent.YieldingIdleStrategy",
        )
        .unwrap();
        apply_java_property(&mut c, "aeron.archive.skip.embedded.driver", "true").unwrap();
        apply_java_property(&mut c, "aeron.term.buffer.length", "64k").unwrap();
        apply_java_property(&mut c, "aeron.ipc.term.buffer.length", "64k").unwrap();
        // SampleAuthenticator is accepted (it IS wired up); custom FQCNs are not.
        apply_java_property(
            &mut c,
            "aeron.archive.authenticator.supplier",
            "io.aeron.samples.archive.SampleAuthenticatorSupplier",
        )
        .unwrap();
        let err = apply_java_property(
            &mut c,
            "aeron.archive.authenticator.supplier",
            "com.acme.MyCustomAuthSupplier",
        );
        assert!(err.is_err(), "custom auth FQCN must be rejected");
        apply_java_property_permissive(
            &mut c,
            "aeron.archive.authenticator.supplier",
            "com.acme.MyCustomAuthSupplier",
        )
        .unwrap();
        // Truly-unknown property: warn + ignore, not an error.
        apply_java_property(&mut c, "junk.unknown.property", "ignored").unwrap();

        assert_eq!(c.archive_dir, std::path::PathBuf::from("/var/archive"));
        assert_eq!(c.threading_mode, ArchiveThreadingMode::Shared);
        assert_eq!(c.segment_file_length, 256 * 1024 * 1024);
        assert!(!c.recording_events_enabled);
        assert_eq!(
            c.idle_strategy_name.as_deref(),
            Some("org.agrona.concurrent.YieldingIdleStrategy")
        );
        assert!(c.skip_embedded_driver);
        assert_eq!(c.term_buffer_length, 64 * 1024);
    }

    #[test]
    fn parse_size_accepts_fractional_suffixes() {
        let mut c = ArchiveContext::default();
        // Bare integer.
        apply_java_property(&mut c, "aeron.archive.segment.file.length", "1024").unwrap();
        assert_eq!(c.segment_file_length, 1024);
        // Decimal: 1.5 × 1024³ = 1_610_612_736 bytes (Java behaviour).
        // segment_file_length is i32 so this fits.
        apply_java_property(&mut c, "aeron.archive.segment.file.length", "1.5g").unwrap();
        assert_eq!(
            c.segment_file_length,
            1024 * 1024 * 1024 + 512 * 1024 * 1024
        );
        // Uppercase suffix.
        apply_java_property(&mut c, "aeron.archive.segment.file.length", "256M").unwrap();
        assert_eq!(c.segment_file_length, 256 * 1024 * 1024);
        // Terabyte: only fits in i64-valued fields.
        apply_java_property(&mut c, "aeron.archive.catalog.capacity", "1t").unwrap();
        assert_eq!(c.catalog_capacity, 1024_i64.pow(4));
        // Fractional terabyte on an i64 field.
        apply_java_property(&mut c, "aeron.archive.catalog.capacity", "0.5t").unwrap();
        assert_eq!(c.catalog_capacity, 1024_i64.pow(4) / 2);
    }

    #[test]
    fn control_channel_enabled_parses() {
        let mut c = ArchiveContext::default();
        assert!(c.control_channel_enabled);
        apply_java_property(&mut c, "aeron.archive.control.channel.enabled", "false").unwrap();
        assert!(!c.control_channel_enabled);
        apply_java_property(&mut c, "aeron.archive.control.channel.enabled", "true").unwrap();
        assert!(c.control_channel_enabled);
    }

    #[test]
    fn production_mode_implies_external_driver() {
        let mut c = ArchiveContext::default();
        assert!(!c.skip_embedded_driver);
        assert!(!c.production_mode);
        apply_java_property(&mut c, "aeron.archive.production.mode", "true").unwrap();
        assert!(c.production_mode);
        assert!(
            c.skip_embedded_driver,
            "production.mode=true must imply skip.embedded.driver=true"
        );
    }

    #[test]
    fn known_unsupported_property_rejected_by_default() {
        let mut c = ArchiveContext::default();
        for key in KNOWN_UNSUPPORTED_PROPERTIES {
            let err = apply_java_property(&mut c, key, "anything");
            assert!(
                err.is_err(),
                "{} should be rejected without permissive flag",
                key
            );
        }
    }

    #[test]
    fn known_unsupported_property_downgraded_when_permissive() {
        let mut c = ArchiveContext::default();
        for key in KNOWN_UNSUPPORTED_PROPERTIES {
            apply_java_property_permissive(&mut c, key, "anything").unwrap();
        }
    }

    #[test]
    fn replay_checksum_accepts_known_names_rejects_unknown() {
        let mut c = ArchiveContext::default();
        apply_java_property(&mut c, "aeron.archive.replay.checksum", "").unwrap();
        assert!(c.replay_checksum_name.is_none());
        apply_java_property(&mut c, "aeron.archive.replay.checksum", "CRC-32C").unwrap();
        assert!(c.replay_checksum().is_some());
        let mut c2 = ArchiveContext::default();
        assert!(apply_java_property(&mut c2, "aeron.archive.replay.checksum", "BOGUS").is_err());
    }

    #[test]
    fn record_checksum_accepts_known_names_rejects_unknown() {
        let mut c = ArchiveContext::default();
        // Empty: no-op.
        apply_java_property(&mut c, "aeron.archive.record.checksum", "").unwrap();
        assert!(c.record_checksum_name.is_none());
        // Known short name.
        apply_java_property(&mut c, "aeron.archive.record.checksum", "CRC-32C").unwrap();
        assert!(c.record_checksum().is_some());
        // Java FQCN alias.
        apply_java_property(
            &mut c,
            "aeron.archive.record.checksum",
            "io.aeron.archive.checksum.Crc32",
        )
        .unwrap();
        assert!(c.record_checksum().is_some());
        // Unknown: reject by default, accept under permissive.
        let mut c2 = ArchiveContext::default();
        assert!(apply_java_property(&mut c2, "aeron.archive.record.checksum", "BOGUS").is_err());
        apply_java_property_permissive(&mut c2, "aeron.archive.record.checksum", "BOGUS").unwrap();
    }

    #[test]
    fn authorisation_rejects_custom_fqcn() {
        let mut c = ArchiveContext::default();
        // empty / Default / AllowAll variants pass.
        apply_java_property(&mut c, "aeron.archive.authorisation.service.supplier", "").unwrap();
        apply_java_property(
            &mut c,
            "aeron.archive.authorisation.service.supplier",
            "io.aeron.security.DefaultAuthorisationServiceSupplier",
        )
        .unwrap();
        // Custom rejected.
        assert!(apply_java_property(
            &mut c,
            "aeron.archive.authorisation.service.supplier",
            "com.acme.MyAuthoriser"
        )
        .is_err());
    }

    #[test]
    fn defaults_match_java_constants() {
        let c = ArchiveContext::default();
        assert_eq!(c.segment_file_length, 128 * 1024 * 1024);
        assert_eq!(c.file_io_max_length, 1024 * 1024);
        assert_eq!(c.max_concurrent_recordings, 20);
        assert_eq!(c.max_concurrent_replays, 20);
        assert_eq!(c.threading_mode, ArchiveThreadingMode::Dedicated);
    }

    #[test]
    fn conclude_validates_power_of_two() {
        let mut c = ArchiveContext::default();
        c.segment_file_length = 1000;
        assert!(c.conclude().is_err());
        c.segment_file_length = 1024;
        c.file_io_max_length = 1024;
        assert!(c.conclude().is_ok());
    }

    #[test]
    fn conclude_defaults_mark_file_dir() {
        let mut c = ArchiveContext::default();
        c.archive_dir = std::path::PathBuf::from("/tmp/archive");
        c.conclude().unwrap();
        assert_eq!(
            c.mark_file_dir.unwrap(),
            std::path::PathBuf::from("/tmp/archive")
        );
    }

    #[test]
    fn checksum_factory_picks_up_name() {
        let mut c = ArchiveContext::default();
        c.record_checksum_name = Some("CRC-32C".into());
        let cks = c.record_checksum().unwrap();
        assert_eq!(cks.name(), "CRC-32C");
    }
}
