//! Server-side `Publication` abstraction — used by `RecordingEventsProxy`,
//! `ControlResponseProxy`, and replay senders to push frames out.

use parking_lot::Mutex;

/// Trait abstraction over Aeron's `Publication::offer`.
pub trait RecordingEventsPublication: Send + Sync {
    fn offer(&self, bytes: &[u8]) -> bool;
    /// Whether the publication has at least one acknowledging
    /// subscriber. Used by the conductor to know when a deferred
    /// response-mode connect reply can be sent. Default `true` so
    /// existing fixtures (which assume in-memory delivery) keep
    /// working.
    fn is_connected(&self) -> bool {
        true
    }
}

/// In-memory publication for tests — captures every offer.
#[derive(Default)]
pub struct MockPublication {
    inner: Mutex<Vec<Vec<u8>>>,
}

impl MockPublication {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn frames(&self) -> Vec<Vec<u8>> {
        self.inner.lock().clone()
    }

    pub fn frame_count(&self) -> usize {
        self.inner.lock().len()
    }

    pub fn last_frame(&self) -> Option<Vec<u8>> {
        self.inner.lock().last().cloned()
    }
}

impl RecordingEventsPublication for MockPublication {
    fn offer(&self, bytes: &[u8]) -> bool {
        self.inner.lock().push(bytes.to_vec());
        true
    }
}

/// Wraps a [`crate::client::transport::ControlPublication`] so it can be used
/// where a `RecordingEventsPublication` is expected (the two traits diverge
/// only on return type — Java archive code only cares about success/fail).
pub struct DispatchRecordingEventsPublication<P: crate::client::ControlPublication> {
    inner: P,
}

impl<P: crate::client::ControlPublication> DispatchRecordingEventsPublication<P> {
    pub fn new(inner: P) -> Self {
        Self { inner }
    }
}

impl<P: crate::client::ControlPublication + Send + Sync> RecordingEventsPublication
    for DispatchRecordingEventsPublication<P>
{
    fn offer(&self, bytes: &[u8]) -> bool {
        matches!(self.inner.offer(bytes), crate::client::OfferResult::Sent(_))
    }
    fn is_connected(&self) -> bool {
        self.inner.is_connected()
    }
}
