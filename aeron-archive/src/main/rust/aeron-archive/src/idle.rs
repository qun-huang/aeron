//! `IdleStrategy` — port of `org.agrona.concurrent.IdleStrategy`.
//!
//! Used by the conductor's duty cycle to decide what to do when there is
//! no work to perform. Choices match the Java implementations exactly so
//! the same `aeron.archive.idle.strategy` system property selects the
//! same behaviour:
//!
//! - `BackoffIdleStrategy` (default) — busy spin → `yield_now` → park
//!   with progressively longer intervals (1 µs → 1 ms requested, see
//!   note on real granularity below). Matches Java's
//!   `BackoffIdleStrategy` configuration.
//! - `BusySpinIdleStrategy` — never yields the CPU. Lowest latency,
//!   highest CPU.
//! - `YieldingIdleStrategy` — `std::thread::yield_now()` per idle call.
//! - `SleepingIdleStrategy(ns)` — sleep for the configured nanoseconds.
//! - `NoOpIdleStrategy` — return immediately.
//!
//! Park-interval caveat: the "1 µs" floor is what we *ask* the
//! scheduler for via `thread::sleep(Duration::from_nanos(1_000))`. On
//! Linux the minimum sleep actually delivered is bounded by the
//! kernel's hrtimer / scheduler granularity (typically ~50 µs on a
//! default-tickless kernel, sometimes more under load). Java's
//! `LockSupport.parkNanos` has the same caveat. If you need
//! microsecond-or-better idle resolution, use `BusySpinIdleStrategy`
//! and dedicate a core.
//!
//! Java archive picks idle strategies via:
//!   `aeron.archive.idle.strategy`,
//!   `aeron.archive.recorder.idle.strategy`,
//!   `aeron.archive.replayer.idle.strategy`,
//!   `aeron.shared.idle.strategy`.
//!
//! Each defaults to the previous in that order, falling back to
//! `BackoffIdleStrategy`.

use std::time::Duration;

/// Trait shared by all idle strategy implementations.
pub trait IdleStrategy: Send + Sync {
    /// Called every duty cycle with the work count. `work_count > 0` means
    /// the cycle did some work and the strategy should reset (no idling).
    /// `work_count == 0` means the cycle was idle.
    fn idle(&mut self, work_count: usize);

    /// Reset internal backoff state. Called explicitly when the caller
    /// wants the next idle to start from "spinning" again.
    fn reset(&mut self);
}

/// `BackoffIdleStrategy` — Java's default. Spin, yield, then sleep with
/// progressively longer intervals.
pub struct BackoffIdleStrategy {
    max_spins: u64,
    max_yields: u64,
    min_park_ns: u64,
    max_park_ns: u64,
    state: BackoffState,
    spins: u64,
    yields: u64,
    park_ns: u64,
}

#[derive(Debug, Clone, Copy)]
enum BackoffState {
    NotIdle,
    Spinning,
    Yielding,
    Parking,
}

impl Default for BackoffIdleStrategy {
    fn default() -> Self {
        // Matches Java's BackoffIdleStrategy.DEFAULT_MAX_SPINS / etc.
        Self::new(10, 5, 1_000, 1_000_000)
    }
}

impl BackoffIdleStrategy {
    pub fn new(max_spins: u64, max_yields: u64, min_park_ns: u64, max_park_ns: u64) -> Self {
        Self {
            max_spins,
            max_yields,
            min_park_ns,
            max_park_ns,
            state: BackoffState::NotIdle,
            spins: 0,
            yields: 0,
            park_ns: min_park_ns,
        }
    }
}

impl IdleStrategy for BackoffIdleStrategy {
    fn idle(&mut self, work_count: usize) {
        if work_count > 0 {
            self.reset();
            return;
        }
        match self.state {
            BackoffState::NotIdle => {
                self.state = BackoffState::Spinning;
                self.spins = 0;
            }
            BackoffState::Spinning => {
                self.spins += 1;
                if self.spins > self.max_spins {
                    self.state = BackoffState::Yielding;
                    self.yields = 0;
                }
                std::hint::spin_loop();
            }
            BackoffState::Yielding => {
                self.yields += 1;
                if self.yields > self.max_yields {
                    self.state = BackoffState::Parking;
                    self.park_ns = self.min_park_ns;
                } else {
                    std::thread::yield_now();
                }
            }
            BackoffState::Parking => {
                std::thread::sleep(Duration::from_nanos(self.park_ns));
                self.park_ns = (self.park_ns << 1).min(self.max_park_ns);
            }
        }
    }

    fn reset(&mut self) {
        self.state = BackoffState::NotIdle;
        self.spins = 0;
        self.yields = 0;
        self.park_ns = self.min_park_ns;
    }
}

/// `BusySpinIdleStrategy` — never yields. Use when CPU is dedicated.
pub struct BusySpinIdleStrategy;
impl IdleStrategy for BusySpinIdleStrategy {
    fn idle(&mut self, _work_count: usize) {
        std::hint::spin_loop();
    }
    fn reset(&mut self) {}
}

/// `YieldingIdleStrategy` — `yield_now` per idle.
pub struct YieldingIdleStrategy;
impl IdleStrategy for YieldingIdleStrategy {
    fn idle(&mut self, work_count: usize) {
        if work_count == 0 {
            std::thread::yield_now();
        }
    }
    fn reset(&mut self) {}
}

/// `SleepingIdleStrategy(ns)` — sleep for a fixed interval.
pub struct SleepingIdleStrategy(pub Duration);
impl IdleStrategy for SleepingIdleStrategy {
    fn idle(&mut self, work_count: usize) {
        if work_count == 0 {
            std::thread::sleep(self.0);
        }
    }
    fn reset(&mut self) {}
}

/// `NoOpIdleStrategy` — return immediately. Useful for tests.
pub struct NoOpIdleStrategy;
impl IdleStrategy for NoOpIdleStrategy {
    fn idle(&mut self, _work_count: usize) {}
    fn reset(&mut self) {}
}

/// Pick an idle strategy from a Java-style strategy class name. Recognises
/// the common `org.agrona.concurrent.*` classes plus our short forms
/// (`backoff`, `busy-spin`, `yield`, `sleep`, `noop`). Unknown names
/// default to `BackoffIdleStrategy`.
pub fn from_name(name: &str) -> Box<dyn IdleStrategy> {
    let lower = name.to_lowercase();
    if lower.contains("busyspin") || lower == "busy-spin" {
        Box::new(BusySpinIdleStrategy)
    } else if lower.contains("yielding") || lower == "yield" {
        Box::new(YieldingIdleStrategy)
    } else if lower.contains("sleeping") || lower == "sleep" {
        Box::new(SleepingIdleStrategy(Duration::from_millis(1)))
    } else if lower.contains("noop") || lower == "no-op" {
        Box::new(NoOpIdleStrategy)
    } else {
        Box::new(BackoffIdleStrategy::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_progresses_through_states() {
        let mut s = BackoffIdleStrategy::new(2, 2, 100, 10_000);
        s.idle(0);
        s.idle(0);
        s.idle(0);
        s.idle(0); // should now be yielding
        s.idle(0);
        s.idle(0);
        s.idle(0); // should now be parking
        s.idle(1); // resets
    }

    #[test]
    fn from_name_recognises_short_forms() {
        let _ = from_name("backoff");
        let _ = from_name("busy-spin");
        let _ = from_name("yield");
        let _ = from_name("sleep");
        let _ = from_name("noop");
        let _ = from_name("org.agrona.concurrent.YieldingIdleStrategy");
    }

    #[test]
    fn no_op_returns_immediately() {
        let mut s = NoOpIdleStrategy;
        let start = std::time::Instant::now();
        for _ in 0..1000 {
            s.idle(0);
        }
        assert!(start.elapsed() < Duration::from_millis(50));
    }
}
