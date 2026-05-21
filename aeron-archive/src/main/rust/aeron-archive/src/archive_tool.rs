//! `ArchiveTool` — port of `io.aeron.archive.ArchiveTool`. CLI helpers for
//! inspecting an archive directory: catalog dump, mark file dump, recording
//! summary, count entries.

use std::path::Path;

use crate::catalog::{Catalog, SystemEpochClock};
use crate::error::{ArchiveError, ArchiveResult};
use crate::mark_file::ArchiveMarkFile;
use crate::version;

/// One line per recording, mirroring the Java `ArchiveTool dump` output.
pub fn dump_catalog(archive_dir: &Path) -> ArchiveResult<Vec<String>> {
    let catalog = Catalog::open(
        archive_dir,
        crate::catalog::DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    )?;
    let mut lines = Vec::new();
    lines.push(format!(
        "{} v={} entries={} nextRecordingId={}",
        archive_dir.display(),
        version::to_string(catalog.version()),
        catalog.entry_count(),
        catalog.next_recording_id()
    ));
    catalog.for_each(|_, header, descriptor| {
        lines.push(format!(
            "  recordingId={} state={:?} startPos={} stopPos={} sessionId={} streamId={} stripped={} original={} src={}",
            descriptor.recording_id,
            header.state,
            descriptor.start_position,
            descriptor.stop_position,
            descriptor.session_id,
            descriptor.stream_id,
            descriptor.stripped_channel,
            descriptor.original_channel,
            descriptor.source_identity,
        ));
    })?;
    Ok(lines)
}

/// Single-line summary for a specific recording id.
pub fn recording_summary_line(archive_dir: &Path, recording_id: i64) -> ArchiveResult<String> {
    let catalog = Catalog::open(
        archive_dir,
        crate::catalog::DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    )?;
    let mut out = None;
    catalog.for_entry(recording_id, |_, _, descriptor| {
        out = Some(format!(
            "recordingId={} startPos={} stopPos={} term={} segment={} mtu={} stream={} session={}",
            descriptor.recording_id,
            descriptor.start_position,
            descriptor.stop_position,
            descriptor.term_buffer_length,
            descriptor.segment_file_length,
            descriptor.mtu_length,
            descriptor.stream_id,
            descriptor.session_id,
        ));
    })?;
    out.ok_or_else(|| ArchiveError::unknown_recording(recording_id))
}

/// Number of valid descriptor entries in the catalog.
pub fn count_entries(archive_dir: &Path) -> ArchiveResult<usize> {
    let catalog = Catalog::open(
        archive_dir,
        crate::catalog::DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    )?;
    Ok(catalog.entry_count())
}

/// Read the archive's pid from the mark file.
pub fn read_pid(archive_dir: &Path) -> ArchiveResult<i64> {
    let mf = ArchiveMarkFile::open(archive_dir)?;
    Ok(mf.header()?.pid)
}

/// Show mark-file contents (multi-line).
pub fn dump_mark_file(archive_dir: &Path) -> ArchiveResult<Vec<String>> {
    let mf = ArchiveMarkFile::open(archive_dir)?;
    let h = mf.header()?;
    Ok(vec![
        format!("file={}", mf.path().display()),
        format!("version={}", version::to_string(h.version)),
        format!("pid={}", h.pid),
        format!("activityTimestampMs={}", mf.activity_timestamp()),
        format!("startTimestampMs={}", h.start_timestamp),
        format!("controlChannel={}", h.control_channel),
        format!("controlStreamId={}", h.control_stream_id),
        format!("localControlChannel={}", h.local_control_channel),
        format!("localControlStreamId={}", h.local_control_stream_id),
        format!("eventsChannel={}", h.events_channel),
        format!("eventsStreamId={}", h.events_stream_id),
        format!("aeronDirectory={}", h.aeron_directory),
        format!("archiveId={}", h.archive_id),
        format!("errorBufferLength={}", mf.error_buffer_length()),
    ])
}

/// Top-level CLI subcommand parser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Dump,
    CountEntries,
    Pid,
    MarkFile,
    RecordingSummary(i64),
}

pub fn parse_command(args: &[String]) -> Result<(std::path::PathBuf, Command), String> {
    if args.len() < 2 {
        return Err("usage: archive-tool <archive-dir> <subcommand> [args...]".into());
    }
    let archive_dir = std::path::PathBuf::from(&args[0]);
    let subcommand = args[1].as_str();
    let cmd = match subcommand {
        "dump" => Command::Dump,
        "count-entries" => Command::CountEntries,
        "pid" => Command::Pid,
        "mark-file" => Command::MarkFile,
        "recording-summary" => {
            if args.len() < 3 {
                return Err("recording-summary requires a recording id".into());
            }
            let id: i64 = args[2]
                .parse()
                .map_err(|_| format!("invalid recording id: {}", args[2]))?;
            Command::RecordingSummary(id)
        }
        other => return Err(format!("unknown subcommand: {}", other)),
    };
    Ok((archive_dir, cmd))
}

/// Run a parsed command, returning lines of output.
pub fn run(archive_dir: &Path, command: &Command) -> ArchiveResult<Vec<String>> {
    match command {
        Command::Dump => dump_catalog(archive_dir),
        Command::CountEntries => Ok(vec![format!("{}", count_entries(archive_dir)?)]),
        Command::Pid => Ok(vec![format!("{}", read_pid(archive_dir)?)]),
        Command::MarkFile => dump_mark_file(archive_dir),
        Command::RecordingSummary(id) => Ok(vec![recording_summary_line(archive_dir, *id)?]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn dump_catalog_lists_entries() {
        let dir = tempdir().unwrap();
        let mut c = Catalog::open(
            dir.path(),
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            None,
            0,
        )
        .unwrap();
        c.add_new_active_recording(
            0,
            100,
            0,
            64 * 1024 * 1024,
            64 * 1024,
            1408,
            7,
            42,
            "ch",
            "orig",
            "src",
        )
        .unwrap();
        drop(c);
        let lines = dump_catalog(dir.path()).unwrap();
        assert!(lines.len() >= 2);
        assert!(lines[0].contains("entries=1"));
        assert!(lines[1].contains("recordingId=0"));
    }

    #[test]
    fn count_entries_returns_size() {
        let dir = tempdir().unwrap();
        let mut c = Catalog::open(
            dir.path(),
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            None,
            0,
        )
        .unwrap();
        for i in 0..3 {
            c.add_new_active_recording(
                0,
                100 + i,
                0,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                10 + i as i32,
                20 + i as i32,
                "ch",
                "orig",
                "src",
            )
            .unwrap();
        }
        drop(c);
        let n = count_entries(dir.path()).unwrap();
        assert_eq!(n, 3);
    }

    #[test]
    fn parse_command_recognises_subcommands() {
        let args: Vec<String> = vec!["/x", "dump"].into_iter().map(String::from).collect();
        let (dir, cmd) = parse_command(&args).unwrap();
        assert_eq!(dir, std::path::PathBuf::from("/x"));
        assert_eq!(cmd, Command::Dump);

        let args: Vec<String> = vec!["/x", "recording-summary", "7"]
            .into_iter()
            .map(String::from)
            .collect();
        let (_, cmd) = parse_command(&args).unwrap();
        assert_eq!(cmd, Command::RecordingSummary(7));
    }

    #[test]
    fn recording_summary_unknown_returns_error() {
        let dir = tempdir().unwrap();
        // Open empty catalog
        Catalog::open(
            dir.path(),
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            None,
            0,
        )
        .unwrap()
        .close()
        .unwrap();
        let err = recording_summary_line(dir.path(), 99).unwrap_err();
        assert!(matches!(err, ArchiveError::Archive { .. }));
    }
}
