//! `ArchiveConductor` — port of `io.aeron.archive.ArchiveConductor`.
//!
//! Owns the long-lived state of the archive process: catalog, mark file,
//! recording subscriptions, active sessions. Drives session workers and
//! dispatches incoming requests to the appropriate handler.
//!
//! In the Java implementation this class also owns Aeron transport
//! resources (Subscriptions/Publications). In the Rust port, transport is
//! abstracted via traits — the conductor itself only orchestrates state.

use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::Arc;

use crate::catalog::{Catalog, SystemEpochClock};
use crate::context::ArchiveContext;
use crate::error::ArchiveResult;
use crate::mark_file::ArchiveMarkFile;
use crate::server::list_recording_subscriptions_session::RecordingSubscription;

/// Top-level handle for a running archive. Owns the catalog and mark file,
/// tracks recording subscriptions, and exposes hooks for sessions to call
/// back into.
pub struct ArchiveConductor {
    pub context: ArchiveContext,
    pub catalog: Mutex<Catalog>,
    pub mark_file: Mutex<Option<ArchiveMarkFile>>,
    /// Active recording subscriptions (subscription id → recording info).
    pub recording_subscriptions: Mutex<Vec<RecordingSubscription>>,
    /// Per-session liveness map. The conductor uses this to detect dead
    /// control sessions during its duty cycle.
    pub session_liveness_ms: Mutex<std::collections::HashMap<i64, i64>>,
    pub closed: Mutex<bool>,
}

impl ArchiveConductor {
    /// Create a new conductor from a context. Opens (or creates) the
    /// catalog and mark file. Mirrors `Archive::new` minus the agent
    /// runner setup.
    pub fn new(mut context: ArchiveContext) -> ArchiveResult<Arc<Self>> {
        context.conclude()?;
        // archive.dir.delete.on.start: wipe the archive directory before
        // opening the catalog. Operators set this for clean-start
        // deployments (test rigs, CI, ephemeral nodes). Match Java's
        // behaviour: only delete if the dir exists; never bail on
        // ENOENT.
        if context.archive_dir_delete_on_start && context.archive_dir.exists() {
            std::fs::remove_dir_all(&context.archive_dir)?;
        }
        let catalog = Catalog::open(
            &context.archive_dir,
            context.catalog_capacity,
            Box::new(SystemEpochClock),
            context.record_checksum(),
            context.catalog_file_sync_level,
        )?;

        // Mark file is created if missing.
        let mark_file_dir = context
            .mark_file_dir
            .clone()
            .unwrap_or_else(|| context.archive_dir.clone());
        let header = aeron_archive_codecs::mark::MarkFileHeader {
            version: crate::version::SEMANTIC_VERSION,
            activity_timestamp: 0,
            start_timestamp: now_ms(),
            pid: std::process::id() as i64,
            control_stream_id: context.control_stream_id,
            local_control_stream_id: context.local_control_stream_id,
            events_stream_id: context.recording_events_stream_id,
            header_length: crate::mark_file::HEADER_LENGTH as i32,
            error_buffer_length: context.error_buffer_length,
            archive_id: context.archive_id,
            control_channel: context.control_channel.clone(),
            local_control_channel: context.local_control_channel.clone(),
            events_channel: context.recording_events_channel.clone(),
            aeron_directory: context
                .aeron_directory
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_default(),
        };

        // Use the mark file dir; create one even if not strictly required
        // for tests so a tool can detect a "running" archive.
        // If creation fails (race / read-only etc.) we proceed without
        // a live mark file.
        let mark_file =
            ArchiveMarkFile::create(&mark_file_dir, header, context.error_buffer_length as usize)
                .ok();

        Ok(Arc::new(Self {
            context,
            catalog: Mutex::new(catalog),
            mark_file: Mutex::new(mark_file),
            recording_subscriptions: Mutex::new(Vec::new()),
            session_liveness_ms: Mutex::new(Default::default()),
            closed: Mutex::new(false),
        }))
    }

    pub fn archive_dir(&self) -> &std::path::Path {
        &self.context.archive_dir
    }

    pub fn mark_file_dir(&self) -> PathBuf {
        self.context
            .mark_file_dir
            .clone()
            .unwrap_or_else(|| self.context.archive_dir.clone())
    }

    pub fn add_recording_subscription(&self, sub: RecordingSubscription) {
        self.recording_subscriptions.lock().push(sub);
    }

    pub fn remove_recording_subscription(&self, subscription_id: i64) -> bool {
        let mut v = self.recording_subscriptions.lock();
        let before = v.len();
        v.retain(|s| s.subscription_id != subscription_id);
        v.len() != before
    }

    pub fn recording_subscriptions(&self) -> Vec<RecordingSubscription> {
        self.recording_subscriptions.lock().clone()
    }

    pub fn touch_session(&self, session_id: i64, now_ms: i64) {
        self.session_liveness_ms.lock().insert(session_id, now_ms);
    }

    pub fn session_liveness(&self, session_id: i64) -> Option<i64> {
        self.session_liveness_ms.lock().get(&session_id).copied()
    }

    /// Tick the conductor's per-cycle housekeeping: refresh mark file
    /// activity timestamp.
    pub fn duty_cycle(&self) -> ArchiveResult<()> {
        if let Some(mf) = self.mark_file.lock().as_ref() {
            mf.set_activity_timestamp(now_ms());
        }
        Ok(())
    }

    pub fn close(&self) {
        let mut closed = self.closed.lock();
        if *closed {
            return;
        }
        *closed = true;
        // Drop mark file (its Drop will sync).
        let _ = self.mark_file.lock().take();
    }
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn conductor_creates_catalog_and_mark_file() {
        let dir = tempdir().unwrap();
        let ctx = ArchiveContext {
            archive_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let c = ArchiveConductor::new(ctx).unwrap();
        assert_eq!(c.archive_dir(), dir.path());
        assert!(dir.path().join("archive.catalog").exists());
        assert!(dir.path().join("archive-mark.dat").exists());
        c.duty_cycle().unwrap();
        c.close();
    }

    #[test]
    fn conductor_tracks_subscriptions() {
        let dir = tempdir().unwrap();
        let ctx = ArchiveContext {
            archive_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let c = ArchiveConductor::new(ctx).unwrap();
        c.add_recording_subscription(RecordingSubscription {
            subscription_id: 1,
            stream_id: 7,
            stripped_channel: "aeron:udp".into(),
        });
        assert_eq!(c.recording_subscriptions().len(), 1);
        assert!(c.remove_recording_subscription(1));
        assert_eq!(c.recording_subscriptions().len(), 0);
    }

    #[test]
    fn archive_dir_delete_on_start_wipes_directory() {
        let dir = tempdir().unwrap();
        // Pre-populate with a sentinel file and a stale catalog.
        let stale = dir.path().join("stale.txt");
        std::fs::write(&stale, b"old data").unwrap();
        assert!(stale.exists());

        let ctx = ArchiveContext {
            archive_dir: dir.path().to_path_buf(),
            archive_dir_delete_on_start: true,
            ..Default::default()
        };
        let _c = ArchiveConductor::new(ctx).unwrap();
        // The pre-existing file is gone; the catalog has been
        // re-created in its place.
        assert!(!stale.exists(), "stale file should have been removed");
        assert!(dir.path().join("archive.catalog").exists());
    }

    #[test]
    fn conductor_tracks_session_liveness() {
        let dir = tempdir().unwrap();
        let ctx = ArchiveContext {
            archive_dir: dir.path().to_path_buf(),
            ..Default::default()
        };
        let c = ArchiveConductor::new(ctx).unwrap();
        c.touch_session(42, 1234);
        assert_eq!(c.session_liveness(42), Some(1234));
        c.touch_session(42, 5678);
        assert_eq!(c.session_liveness(42), Some(5678));
    }
}
