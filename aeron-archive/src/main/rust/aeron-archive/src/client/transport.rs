//! Transport abstraction used by `ArchiveProxy` and the pollers.
//!
//! In production the implementations are backed by a `rusteron-client`
//! `Publication`/`Subscription` (or, equivalently, FFI to the C
//! `aeron-client` library). Tests use the `Capture` types in this module.

use parking_lot::Mutex;

/// Outcome of a single offer/try-claim attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OfferResult {
    /// Bytes accepted; returned position from Aeron's `Publication.offer`.
    Sent(i64),
    /// Backpressured — caller should retry.
    BackPressured,
    /// Publication is closed.
    Closed,
    /// No subscribers attached yet.
    NotConnected,
    /// Admin action raced with the offer.
    AdminAction,
    /// Frame would exceed the maximum payload length.
    MaxPositionExceeded,
}

impl OfferResult {
    pub fn is_success(self) -> bool {
        matches!(self, OfferResult::Sent(_))
    }
}

/// A transport over which the archive proxy publishes its requests.
pub trait ControlPublication: Send + Sync {
    /// Try to offer `bytes`. Implementations are expected to be best-effort;
    /// callers retry on `BackPressured` etc.
    fn offer(&self, bytes: &[u8]) -> OfferResult;

    /// Maximum payload size in bytes (matches `Publication.maxPayloadLength`).
    fn max_payload_length(&self) -> usize {
        65504 // 64 KiB - frame header
    }

    /// Whether the publication has at least one subscriber that has
    /// acknowledged receipt (i.e. its `positionLimit > 0`).
    /// Synchronous fixtures return `true` so existing callers keep
    /// working; the rusteron-backed publication overrides this.
    fn is_connected(&self) -> bool {
        true
    }
}

/// A source of binary fragments to feed pollers (corresponds to the
/// `FragmentHandler` callback path in Java). Tests can implement it; in
/// production it wraps a `rusteron-client` `Subscription`.
pub trait FragmentSource: Send + Sync {
    /// Drain up to `fragment_limit` fragments, calling `handler(fragment)` for
    /// each. Returns the number of fragments consumed.
    fn poll<F: FnMut(&[u8])>(&self, fragment_limit: usize, handler: F) -> usize;

    /// Variant of `poll` that also surfaces the source-image
    /// correlation_id for each fragment (driver-allocated on the
    /// receiver side; identifies the publication_image the fragment
    /// arrived on). Default impl forwards to `poll` and uses
    /// `i64::MIN` as a "not known" sentinel so test fixtures keep
    /// working without changes.
    ///
    /// The Aeron archive needs this for `control-mode=response`
    /// replays: it must rewrite the replay channel's
    /// `response-correlation-id` to the archive-local image
    /// correlation_id before opening the response publication, or
    /// the driver's image lookup (Java + C) will fail with
    /// `image.correlationId not found`.
    fn poll_with_image_id<F: FnMut(&[u8], i64)>(
        &self,
        fragment_limit: usize,
        mut handler: F,
    ) -> usize {
        self.poll(fragment_limit, |b| handler(b, i64::MIN))
    }
}

/// In-memory `ControlPublication` for tests — captures every offered
/// payload.
#[derive(Default)]
pub struct CapturePublication {
    inner: Mutex<Vec<Vec<u8>>>,
}

impl CapturePublication {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn frames(&self) -> Vec<Vec<u8>> {
        self.inner.lock().clone()
    }

    pub fn last_frame(&self) -> Option<Vec<u8>> {
        self.inner.lock().last().cloned()
    }

    pub fn frame_count(&self) -> usize {
        self.inner.lock().len()
    }

    pub fn clear(&self) {
        self.inner.lock().clear();
    }
}

impl ControlPublication for CapturePublication {
    fn offer(&self, bytes: &[u8]) -> OfferResult {
        self.inner.lock().push(bytes.to_vec());
        OfferResult::Sent(bytes.len() as i64)
    }
}

/// In-memory `FragmentSource` for tests. Holds a queue of fragments and pops
/// from the front on `poll`.
#[derive(Default)]
pub struct ReplayFragmentSource {
    queue: Mutex<std::collections::VecDeque<Vec<u8>>>,
}

impl ReplayFragmentSource {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&self, bytes: Vec<u8>) {
        self.queue.lock().push_back(bytes);
    }

    pub fn extend<I: IntoIterator<Item = Vec<u8>>>(&self, frames: I) {
        let mut q = self.queue.lock();
        for f in frames {
            q.push_back(f);
        }
    }

    pub fn len(&self) -> usize {
        self.queue.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.lock().is_empty()
    }
}

impl FragmentSource for ReplayFragmentSource {
    fn poll<F: FnMut(&[u8])>(&self, fragment_limit: usize, mut handler: F) -> usize {
        let mut count = 0;
        let mut q = self.queue.lock();
        while count < fragment_limit {
            match q.pop_front() {
                Some(frame) => handler(&frame),
                None => break,
            }
            count += 1;
        }
        count
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capture_publication_records_offers() {
        let p = CapturePublication::new();
        let r = p.offer(&[1, 2, 3]);
        assert!(r.is_success());
        assert_eq!(p.frame_count(), 1);
        assert_eq!(p.last_frame().unwrap(), vec![1, 2, 3]);
    }

    #[test]
    fn replay_fragment_source_pops_in_order() {
        let s = ReplayFragmentSource::new();
        s.push(vec![1]);
        s.push(vec![2]);
        s.push(vec![3]);
        let mut received = vec![];
        let n = s.poll(10, |f| received.push(f.to_vec()));
        assert_eq!(n, 3);
        assert_eq!(received, vec![vec![1], vec![2], vec![3]]);
    }

    #[test]
    fn replay_fragment_source_respects_limit() {
        let s = ReplayFragmentSource::new();
        s.push(vec![1]);
        s.push(vec![2]);
        s.push(vec![3]);
        let n = s.poll(2, |_| {});
        assert_eq!(n, 2);
        assert_eq!(s.len(), 1);
    }
}
