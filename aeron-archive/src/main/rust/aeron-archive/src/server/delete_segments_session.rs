//! `DeleteSegmentsSession` — port of
//! `io.aeron.archive.DeleteSegmentsSession`. Asynchronously deletes
//! detached segment files for a recording.

use std::path::PathBuf;

use crate::error::ArchiveResult;
use crate::server::session::Session;

pub struct DeleteSegmentsSession {
    session_id: i64,
    files: Vec<PathBuf>,
    next: usize,
    closed: bool,
}

impl DeleteSegmentsSession {
    pub fn new(session_id: i64, files: Vec<PathBuf>) -> Self {
        Self {
            session_id,
            files,
            next: 0,
            closed: false,
        }
    }

    /// Files awaiting deletion.
    pub fn pending(&self) -> &[PathBuf] {
        &self.files[self.next..]
    }
}

impl Session for DeleteSegmentsSession {
    fn session_id(&self) -> i64 {
        self.session_id
    }

    fn is_done(&self) -> bool {
        self.closed || self.next >= self.files.len()
    }

    fn do_work(&mut self) -> usize {
        if self.is_done() {
            return 0;
        }
        // Delete one file per duty cycle.
        let path = &self.files[self.next];
        let _ = std::fs::remove_file(path);
        self.next += 1;
        1
    }

    fn abort(&mut self, _reason: &str) {
        self.closed = true;
    }

    fn close(&mut self) {
        self.closed = true;
    }
}

/// Convenience helper: delete every detached segment for a recording from a
/// directory in one synchronous pass.
pub fn delete_detached_segments(
    archive_dir: &std::path::Path,
    recording_id: i64,
    new_start_position: i64,
    term_buffer_length: i32,
    segment_file_length: i32,
    start_position: i64,
) -> ArchiveResult<usize> {
    let cutoff = crate::segment::segment_file_base_position(
        start_position,
        new_start_position,
        term_buffer_length,
        segment_file_length,
    );
    let mut deleted = 0;
    for name in crate::catalog::list_segment_files(archive_dir, recording_id)? {
        let pos = crate::catalog::parse_segment_file_position(&name)?;
        if pos < cutoff {
            std::fs::remove_file(archive_dir.join(&name))?;
            deleted += 1;
        }
    }
    Ok(deleted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn deletes_one_file_per_duty_cycle() {
        let dir = tempdir().unwrap();
        let mut paths = vec![];
        for i in 0..3 {
            let p = dir.path().join(format!("file-{}.tmp", i));
            std::fs::write(&p, b"x").unwrap();
            paths.push(p);
        }
        let mut s = DeleteSegmentsSession::new(99, paths.clone());
        // 3 duty cycles, 3 files removed.
        for _ in 0..3 {
            s.do_work();
        }
        assert!(s.is_done());
        for p in &paths {
            assert!(!p.exists());
        }
    }

    #[test]
    fn detached_segment_helper() {
        let dir = tempdir().unwrap();
        // 4 segment files of length 1024 each (so segments at 0, 1024, 2048, 3072)
        for pos in [0, 1024, 2048, 3072] {
            std::fs::write(dir.path().join(format!("7-{}.rec", pos)), b"").unwrap();
        }
        // Detach the first two by setting new_start_position=2048.
        let n = delete_detached_segments(dir.path(), 7, 2048, 1024, 1024, 0).unwrap();
        assert_eq!(n, 2);
        assert!(!dir.path().join("7-0.rec").exists());
        assert!(!dir.path().join("7-1024.rec").exists());
        assert!(dir.path().join("7-2048.rec").exists());
        assert!(dir.path().join("7-3072.rec").exists());
    }
}
