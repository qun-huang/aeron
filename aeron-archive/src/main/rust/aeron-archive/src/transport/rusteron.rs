//! `rusteron-client`-backed implementations of `ControlPublication` and
//! `FragmentSource`.
//!
//! Compile with `--features rusteron-transport`. Requires a JDK and CMake at
//! build time because rusteron's `static` feature builds the C aeron-client
//! from source.

use parking_lot::Mutex;
use rusteron_client::{AeronPublication, AeronSubscription};

use crate::client::transport::{ControlPublication, FragmentSource, OfferResult};

/// Wraps a rusteron `AeronPublication` and exposes it as a
/// `ControlPublication`. Cloning is fine because `AeronPublication` is
/// reference-counted on the C side.
pub struct RusteronControlPublication {
    inner: AeronPublication,
}

impl RusteronControlPublication {
    pub fn new(publication: AeronPublication) -> Self {
        Self { inner: publication }
    }

    pub fn into_inner(self) -> AeronPublication {
        self.inner
    }

    pub fn inner(&self) -> &AeronPublication {
        &self.inner
    }
}

impl ControlPublication for RusteronControlPublication {
    fn offer(&self, bytes: &[u8]) -> OfferResult {
        // rusteron's `offer` returns `i64`: positive value = sent (new
        // position), negative value = condition code. The codes match Aeron
        // C client constants (`AERON_PUBLICATION_BACK_PRESSURED`, etc.).
        let result = self.inner.offer(
            bytes,
            rusteron_client::Handlers::no_reserved_value_supplier_handler(),
        );
        if result >= 0 {
            OfferResult::Sent(result)
        } else {
            // The exact Aeron C codes are: -1 NOT_CONNECTED, -2 BACK_PRESSURED,
            // -3 ADMIN_ACTION, -4 CLOSED, -5 MAX_POSITION_EXCEEDED.
            match result {
                -1 => OfferResult::NotConnected,
                -2 => OfferResult::BackPressured,
                -3 => OfferResult::AdminAction,
                -4 => OfferResult::Closed,
                -5 => OfferResult::MaxPositionExceeded,
                _ => OfferResult::AdminAction,
            }
        }
    }
}

/// Wraps a rusteron `AeronSubscription` and exposes it as a `FragmentSource`.
/// Internally synchronised so callers can hand the subscription to multiple
/// pollers without manual locking.
pub struct RusteronFragmentSource {
    inner: Mutex<AeronSubscription>,
}

impl RusteronFragmentSource {
    pub fn new(subscription: AeronSubscription) -> Self {
        Self {
            inner: Mutex::new(subscription),
        }
    }
}

impl FragmentSource for RusteronFragmentSource {
    fn poll<F: FnMut(&[u8])>(&self, fragment_limit: usize, mut handler: F) -> usize {
        let sub = self.inner.lock();
        // rusteron's `poll_once` returns `Result<i32, AeronCError>`. We
        // coerce errors to 0 so a transient subscription error doesn't
        // explode the caller; rusteron logs the underlying error itself.
        match sub.poll_once(
            |msg, _hdr| {
                handler(msg);
            },
            fragment_limit,
        ) {
            Ok(n) if n >= 0 => n as usize,
            _ => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusteron_client::{Aeron, AeronContext, IntoCString};
    use rusteron_media_driver::{AeronDriver, AeronDriverContext};
    use std::time::{Duration, Instant};

    /// End-to-end smoke test: spin up an embedded media driver, create a
    /// pub/sub pair, wrap them in our trait adapters, and round-trip a
    /// payload via the abstract API. This is the hello-world for plan §4.1.
    #[test]
    #[ignore = "requires a working aeron media driver build (run with --ignored)"]
    fn rusteron_round_trip() {
        let driver_ctx = AeronDriverContext::new().unwrap();
        driver_ctx.set_dir_delete_on_shutdown(true).unwrap();
        driver_ctx.set_dir_delete_on_start(true).unwrap();
        let dir = format!("/tmp/aeron-archive-rs-test-{}", Aeron::epoch_clock());
        driver_ctx.set_dir(&dir.into_c_string()).unwrap();
        let (stop, handle) = AeronDriver::launch_embedded(driver_ctx.clone(), false);

        let ctx = AeronContext::new().unwrap();
        ctx.set_dir(&driver_ctx.get_dir().into_c_string()).unwrap();
        let aeron = Aeron::new(&ctx).unwrap();
        aeron.start().unwrap();

        let channel = "aeron:ipc?term-length=64k".to_string();
        let stream_id = 1001;
        let pub_poller = aeron
            .async_add_publication(&channel.clone().into_c_string(), stream_id)
            .unwrap();
        let sub_poller = aeron
            .async_add_subscription(
                &channel.into_c_string(),
                stream_id,
                rusteron_client::Handlers::no_available_image_handler(),
                rusteron_client::Handlers::no_unavailable_image_handler(),
            )
            .unwrap();

        let mut publication = None;
        let mut subscription = None;
        let start = Instant::now();
        while start.elapsed() < Duration::from_secs(5) {
            if publication.is_none() {
                if let Ok(Some(p)) = pub_poller.poll() {
                    publication = Some(p);
                }
            }
            if subscription.is_none() {
                if let Ok(Some(s)) = sub_poller.poll() {
                    subscription = Some(s);
                }
            }
            if publication.is_some() && subscription.is_some() {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let publication = publication.expect("publication");
        let subscription = subscription.expect("subscription");

        let cp = RusteronControlPublication::new(publication);
        let fs = RusteronFragmentSource::new(subscription);

        // Wait for connection.
        let start = Instant::now();
        while !cp.inner().is_connected() && start.elapsed() < Duration::from_secs(2) {
            std::thread::sleep(Duration::from_millis(10));
        }

        // Round-trip a payload through the abstract trait surface.
        let payload = b"hello-archive-port";
        let mut sent = false;
        let send_start = Instant::now();
        while send_start.elapsed() < Duration::from_secs(2) {
            if matches!(cp.offer(payload), OfferResult::Sent(_)) {
                sent = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(sent, "could not send via rusteron transport adapter");

        let mut got = Vec::new();
        let read_start = Instant::now();
        while got.is_empty() && read_start.elapsed() < Duration::from_secs(2) {
            fs.poll(8, |bytes| got.extend_from_slice(bytes));
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(got, payload);

        drop(aeron);
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = handle.join();
    }
}
