//! Archive system counters — port of the type ids + label/key layout
//! Java's `ArchiveCounters` / `Archive` publish into the Aeron CnC
//! counters file so `aeron-stat` and the Java archive tooling can see
//! the archive's live state.
//!
//! Type ids match `io.aeron.AeronCounters`:
//!
//! | id  | name                        | meaning                       |
//! |-----|-----------------------------|-------------------------------|
//! | 101 | Archive Errors              | total control errors emitted  |
//! | 102 | Archive Control Sessions    | live control sessions         |
//! | 111 | Archive Recording Sessions  | live recordings               |
//! | 112 | Archive Replay Sessions     | live replays                  |
//!
//! Label format mirrors Java's `ArchiveCounters.allocate`:
//! `"<name> - archiveId=<id>"`. Key is the 8-byte little-endian
//! `archiveId` (`tempBuffer.putLong(0, archiveId)` in Agrona, which is
//! native-endian = little-endian on the platforms Aeron supports).

/// `AeronCounters.ARCHIVE_ERROR_COUNT_TYPE_ID`.
pub const ARCHIVE_ERROR_COUNT_TYPE_ID: i32 = 101;
/// `AeronCounters.ARCHIVE_CONTROL_SESSIONS_TYPE_ID`.
pub const ARCHIVE_CONTROL_SESSIONS_TYPE_ID: i32 = 102;
/// `AeronCounters.ARCHIVE_MAX_CYCLE_TIME_TYPE_ID`.
pub const ARCHIVE_MAX_CYCLE_TIME_TYPE_ID: i32 = 103;
/// `AeronCounters.ARCHIVE_CYCLE_TIME_THRESHOLD_EXCEEDED_TYPE_ID`.
pub const ARCHIVE_CYCLE_TIME_THRESHOLD_EXCEEDED_TYPE_ID: i32 = 104;
/// `AeronCounters.ARCHIVE_RECORDER_MAX_WRITE_TIME_TYPE_ID`.
pub const ARCHIVE_RECORDER_MAX_WRITE_TIME_TYPE_ID: i32 = 105;
/// `AeronCounters.ARCHIVE_RECORDER_TOTAL_WRITE_BYTES_TYPE_ID`.
pub const ARCHIVE_RECORDER_TOTAL_WRITE_BYTES_TYPE_ID: i32 = 106;
/// `AeronCounters.ARCHIVE_RECORDER_TOTAL_WRITE_TIME_TYPE_ID`.
pub const ARCHIVE_RECORDER_TOTAL_WRITE_TIME_TYPE_ID: i32 = 107;
/// `AeronCounters.ARCHIVE_REPLAYER_MAX_READ_TIME_TYPE_ID`.
pub const ARCHIVE_REPLAYER_MAX_READ_TIME_TYPE_ID: i32 = 108;
/// `AeronCounters.ARCHIVE_REPLAYER_TOTAL_READ_BYTES_TYPE_ID`.
pub const ARCHIVE_REPLAYER_TOTAL_READ_BYTES_TYPE_ID: i32 = 109;
/// `AeronCounters.ARCHIVE_REPLAYER_TOTAL_READ_TIME_TYPE_ID`.
pub const ARCHIVE_REPLAYER_TOTAL_READ_TIME_TYPE_ID: i32 = 110;
/// `AeronCounters.ARCHIVE_RECORDING_SESSION_COUNT_TYPE_ID`.
pub const ARCHIVE_RECORDING_SESSION_COUNT_TYPE_ID: i32 = 111;
/// `AeronCounters.ARCHIVE_REPLAY_SESSION_COUNT_TYPE_ID`.
pub const ARCHIVE_REPLAY_SESSION_COUNT_TYPE_ID: i32 = 112;

/// `ArchiveCounters.ARCHIVE_ID_LABEL_SUFFIX`.
pub const ARCHIVE_ID_LABEL_SUFFIX: &str = " - archiveId=";

/// Human-readable counter names, matching `Archive.java`.
pub const ARCHIVE_ERRORS_NAME: &str = "Archive Errors";
pub const ARCHIVE_CONTROL_SESSIONS_NAME: &str = "Archive Control Sessions";
pub const ARCHIVE_RECORDING_SESSIONS_NAME: &str = "Archive Recording Sessions";
pub const ARCHIVE_REPLAY_SESSIONS_NAME: &str = "Archive Replay Sessions";
/// Timing-counter names, matching `Archive.java` exactly. The conductor
/// cycle-time names include the threading-mode suffix Java appends; we
/// run DEDICATED, so the suffix is `DEDICATED`.
pub const ARCHIVE_RECORDER_MAX_WRITE_TIME_NAME: &str = "archive-recorder max write time in ns";
pub const ARCHIVE_RECORDER_TOTAL_WRITE_BYTES_NAME: &str = "archive-recorder total write bytes";
pub const ARCHIVE_RECORDER_TOTAL_WRITE_TIME_NAME: &str = "archive-recorder total write time in ns";
pub const ARCHIVE_REPLAYER_MAX_READ_TIME_NAME: &str = "archive-replayer max read time in ns";
pub const ARCHIVE_REPLAYER_TOTAL_READ_BYTES_NAME: &str = "archive-replayer total read bytes";
pub const ARCHIVE_REPLAYER_TOTAL_READ_TIME_NAME: &str = "archive-replayer total read time in ns";

/// Conductor max-cycle-time label. Java: `"archive-conductor max cycle
/// time in ns: <ThreadingMode>"`.
pub fn conductor_max_cycle_time_name(threading_mode: &str) -> String {
    format!("archive-conductor max cycle time in ns: {}", threading_mode)
}

/// Conductor cycle-threshold-exceeded label. Java:
/// `"archive-conductor work cycle time exceeded count: threshold=<dur> <ThreadingMode>"`.
pub fn conductor_threshold_exceeded_name(threshold_ns: i64, threading_mode: &str) -> String {
    format!(
        "archive-conductor work cycle time exceeded count: threshold={}ns {}",
        threshold_ns, threading_mode
    )
}

/// Build the counter label exactly as Java does:
/// `"<name> - archiveId=<archiveId>"`.
pub fn counter_label(name: &str, archive_id: i64) -> String {
    format!("{}{}{}", name, ARCHIVE_ID_LABEL_SUFFIX, archive_id)
}

/// Build the 8-byte little-endian key buffer holding `archiveId`,
/// matching `tempBuffer.putLong(0, archiveId)` (native-endian) +
/// `keyLength = SIZE_OF_LONG`.
pub fn encode_key(archive_id: i64) -> [u8; 8] {
    archive_id.to_le_bytes()
}

/// Decode an 8-byte archive-id key (inverse of [`encode_key`]).
pub fn decode_key(buf: &[u8]) -> Option<i64> {
    let arr: [u8; 8] = buf.get(..8)?.try_into().ok()?;
    Some(i64::from_le_bytes(arr))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn type_ids_match_java() {
        assert_eq!(ARCHIVE_ERROR_COUNT_TYPE_ID, 101);
        assert_eq!(ARCHIVE_CONTROL_SESSIONS_TYPE_ID, 102);
        assert_eq!(ARCHIVE_RECORDING_SESSION_COUNT_TYPE_ID, 111);
        assert_eq!(ARCHIVE_REPLAY_SESSION_COUNT_TYPE_ID, 112);
    }

    #[test]
    fn label_matches_java_format() {
        assert_eq!(
            counter_label(ARCHIVE_CONTROL_SESSIONS_NAME, 42),
            "Archive Control Sessions - archiveId=42"
        );
        assert_eq!(
            counter_label(ARCHIVE_ERRORS_NAME, -1),
            "Archive Errors - archiveId=-1"
        );
    }

    #[test]
    fn key_roundtrip() {
        for id in [0i64, 1, -1, 42, i64::MAX, i64::MIN] {
            assert_eq!(decode_key(&encode_key(id)), Some(id));
        }
    }

    #[test]
    fn timing_type_ids_match_java() {
        assert_eq!(ARCHIVE_MAX_CYCLE_TIME_TYPE_ID, 103);
        assert_eq!(ARCHIVE_CYCLE_TIME_THRESHOLD_EXCEEDED_TYPE_ID, 104);
        assert_eq!(ARCHIVE_RECORDER_MAX_WRITE_TIME_TYPE_ID, 105);
        assert_eq!(ARCHIVE_RECORDER_TOTAL_WRITE_BYTES_TYPE_ID, 106);
        assert_eq!(ARCHIVE_RECORDER_TOTAL_WRITE_TIME_TYPE_ID, 107);
        assert_eq!(ARCHIVE_REPLAYER_MAX_READ_TIME_TYPE_ID, 108);
        assert_eq!(ARCHIVE_REPLAYER_TOTAL_READ_BYTES_TYPE_ID, 109);
        assert_eq!(ARCHIVE_REPLAYER_TOTAL_READ_TIME_TYPE_ID, 110);
    }

    #[test]
    fn conductor_labels_match_java_format() {
        assert_eq!(
            conductor_max_cycle_time_name("DEDICATED"),
            "archive-conductor max cycle time in ns: DEDICATED"
        );
        assert_eq!(
            conductor_threshold_exceeded_name(1_000_000, "DEDICATED"),
            "archive-conductor work cycle time exceeded count: threshold=1000000ns DEDICATED"
        );
    }

    #[test]
    fn recorder_replayer_names_match_java() {
        assert_eq!(
            ARCHIVE_RECORDER_MAX_WRITE_TIME_NAME,
            "archive-recorder max write time in ns"
        );
        assert_eq!(
            ARCHIVE_RECORDER_TOTAL_WRITE_BYTES_NAME,
            "archive-recorder total write bytes"
        );
        assert_eq!(
            ARCHIVE_RECORDER_TOTAL_WRITE_TIME_NAME,
            "archive-recorder total write time in ns"
        );
        assert_eq!(
            ARCHIVE_REPLAYER_MAX_READ_TIME_NAME,
            "archive-replayer max read time in ns"
        );
        assert_eq!(
            ARCHIVE_REPLAYER_TOTAL_READ_BYTES_NAME,
            "archive-replayer total read bytes"
        );
        assert_eq!(
            ARCHIVE_REPLAYER_TOTAL_READ_TIME_NAME,
            "archive-replayer total read time in ns"
        );
    }
}
