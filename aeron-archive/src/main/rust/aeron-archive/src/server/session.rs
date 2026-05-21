//! Port of `Session` interface and `SessionWorker` driver loop.

use parking_lot::Mutex;
use std::sync::Arc;

/// FSM driven by repeated `do_work` calls. Mirrors `io.aeron.archive.Session`.
pub trait Session: Send {
    fn session_id(&self) -> i64;
    fn is_done(&self) -> bool;
    fn do_work(&mut self) -> usize;
    fn abort(&mut self, reason: &str);
    fn close(&mut self);
}

/// Manages a set of `Session` instances. Mirrors `SessionWorker` —
/// calls `do_work` on each session per duty cycle and removes done sessions.
pub struct SessionWorker<T: Session> {
    role_name: String,
    sessions: Vec<T>,
    closed: bool,
}

impl<T: Session> SessionWorker<T> {
    pub fn new<S: Into<String>>(role_name: S) -> Self {
        Self {
            role_name: role_name.into(),
            sessions: Vec::new(),
            closed: false,
        }
    }

    pub fn role_name(&self) -> &str {
        &self.role_name
    }

    pub fn add_session(&mut self, session: T) {
        self.sessions.push(session);
    }

    pub fn session_count(&self) -> usize {
        self.sessions.len()
    }

    pub fn do_work(&mut self) -> usize {
        if self.closed {
            return 0;
        }
        let mut work_count = 0;
        // Iterate from the end so swap-remove keeps order of unprocessed
        // sessions stable.
        let mut i = self.sessions.len();
        while i > 0 {
            i -= 1;
            work_count += self.sessions[i].do_work();
            if self.sessions[i].is_done() {
                let mut s = self.sessions.swap_remove(i);
                s.close();
            }
        }
        work_count
    }

    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        for s in &mut self.sessions {
            s.close();
        }
        self.sessions.clear();
    }

    /// Abort every session with the same `reason`. Useful in shutdown paths.
    pub fn abort_all(&mut self, reason: &str) {
        for s in &mut self.sessions {
            s.abort(reason);
        }
    }
}

impl<T: Session> Drop for SessionWorker<T> {
    fn drop(&mut self) {
        self.close();
    }
}

/// Shared, thread-safe counter — used by tests to spy on session state.
#[derive(Clone, Default)]
pub struct WorkCounter(Arc<Mutex<usize>>);

impl WorkCounter {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn increment(&self) {
        *self.0.lock() += 1;
    }
    pub fn value(&self) -> usize {
        *self.0.lock()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct CountingSession {
        id: i64,
        target: usize,
        steps: usize,
        closed: WorkCounter,
    }

    impl Session for CountingSession {
        fn session_id(&self) -> i64 {
            self.id
        }
        fn is_done(&self) -> bool {
            self.steps >= self.target
        }
        fn do_work(&mut self) -> usize {
            self.steps += 1;
            1
        }
        fn abort(&mut self, _reason: &str) {
            self.steps = self.target;
        }
        fn close(&mut self) {
            self.closed.increment();
        }
    }

    #[test]
    fn worker_runs_sessions_to_completion() {
        let closed = WorkCounter::new();
        let mut w = SessionWorker::<CountingSession>::new("test");
        w.add_session(CountingSession {
            id: 1,
            target: 3,
            steps: 0,
            closed: closed.clone(),
        });
        w.add_session(CountingSession {
            id: 2,
            target: 2,
            steps: 0,
            closed: closed.clone(),
        });

        assert_eq!(w.session_count(), 2);
        // First duty cycle: each runs once.
        assert_eq!(w.do_work(), 2);
        // Second cycle: session 2 finishes (target=2), session 1 still going.
        assert_eq!(w.do_work(), 2);
        assert_eq!(w.session_count(), 1);
        assert_eq!(closed.value(), 1);
        // Third cycle: session 1 finishes.
        assert_eq!(w.do_work(), 1);
        assert_eq!(w.session_count(), 0);
        assert_eq!(closed.value(), 2);
    }

    #[test]
    fn abort_all_finishes_sessions() {
        let closed = WorkCounter::new();
        let mut w = SessionWorker::<CountingSession>::new("test");
        w.add_session(CountingSession {
            id: 1,
            target: 1000,
            steps: 0,
            closed: closed.clone(),
        });
        w.abort_all("shutdown");
        // After abort, do_work should run once and clean it up.
        w.do_work();
        assert_eq!(w.session_count(), 0);
        assert_eq!(closed.value(), 1);
    }
}
