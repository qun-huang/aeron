//! `Counter` — abstract atomic i64 counter, modeled on Aeron's
//! `org.agrona.concurrent.status.AtomicCounter`.
//!
//! The archive uses counters to publish recording-position and replay-session
//! progress. In production they live in the Aeron CnC counter buffer; in
//! tests we use a plain `AtomicI64`.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

#[derive(Default)]
struct Inner {
    value: AtomicI64,
    closed: AtomicBool,
}

/// Cheaply cloneable handle to a shared atomic counter.
#[derive(Clone, Default)]
pub struct Counter(Arc<Inner>);

impl Counter {
    pub fn new() -> Self {
        Self(Arc::new(Inner::default()))
    }

    pub fn with_value(initial: i64) -> Self {
        let c = Self::new();
        c.set(initial);
        c
    }

    pub fn get(&self) -> i64 {
        self.0.value.load(Ordering::Acquire)
    }

    /// Plain (non-atomic) load semantics — matches agrona's `getPlain`.
    pub fn get_plain(&self) -> i64 {
        // On all targets we support this is equivalent to a relaxed load.
        self.0.value.load(Ordering::Relaxed)
    }

    pub fn set(&self, value: i64) {
        self.0.value.store(value, Ordering::Release)
    }

    pub fn set_plain(&self, value: i64) {
        self.0.value.store(value, Ordering::Relaxed)
    }

    pub fn add(&self, delta: i64) -> i64 {
        self.0.value.fetch_add(delta, Ordering::AcqRel) + delta
    }

    pub fn close(&self) {
        self.0.closed.store(true, Ordering::Release);
    }

    pub fn is_closed(&self) -> bool {
        self.0.closed.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counter_atomic_ops() {
        let c = Counter::new();
        assert_eq!(c.get(), 0);
        c.set(42);
        assert_eq!(c.get(), 42);
        assert_eq!(c.add(8), 50);
        assert!(!c.is_closed());
        c.close();
        assert!(c.is_closed());
    }

    #[test]
    fn counter_handle_shares_state() {
        let a = Counter::new();
        let b = a.clone();
        a.set(5);
        assert_eq!(b.get(), 5);
        b.add(10);
        assert_eq!(a.get(), 15);
    }
}
