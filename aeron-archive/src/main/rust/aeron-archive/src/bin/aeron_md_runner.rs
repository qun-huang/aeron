//! Test helper: runs a standalone `rusteron-media-driver` instance under
//! the `aeron.dir` passed as the first positional argument. Lives behind
//! the `rusteron-transport` feature only because it depends on the
//! rusteron media driver crate.
//!
//! Used by `tests/system_external_driver_throughput.rs` to spin up a
//! media driver in a separate process so the archive (also in its own
//! process) can attach to it via `aeron.archive.skip.embedded.driver=true`.
//! This mirrors the EEP deployment shape (separate `aeronmd` + archive)
//! more faithfully than embedding the driver in the test process.
//!
//! The runner exits cleanly on SIGTERM/SIGINT.

#[cfg(not(feature = "rusteron-transport"))]
fn main() {
    eprintln!(
        "aeron-md-runner requires the `rusteron-transport` feature; build with \
         cargo build --release --features aeron-archive/rusteron-transport"
    );
    std::process::exit(2);
}

#[cfg(feature = "rusteron-transport")]
fn main() {
    use rusteron_client::IntoCString;
    use rusteron_media_driver::{AeronDriver, AeronDriverContext};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    let _ = env_logger::try_init();
    let aeron_dir = std::env::args()
        .nth(1)
        .expect("usage: aeron-md-runner <aeron.dir>");

    let term_buffer_length = std::env::args()
        .nth(2)
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(64 * 1024);

    let ctx = AeronDriverContext::new().expect("AeronDriverContext::new");
    ctx.set_dir(&aeron_dir.clone().into_c_string())
        .expect("set_dir");
    let _ = ctx.set_dir_delete_on_start(true);
    let _ = ctx.set_dir_delete_on_shutdown(true);
    let _ = ctx.set_term_buffer_length(term_buffer_length);
    let _ = ctx.set_ipc_term_buffer_length(term_buffer_length);

    let running = Arc::new(AtomicBool::new(true));
    let r2 = running.clone();
    extern "C" fn handler(_: libc::c_int) {
        SHUTDOWN.store(true, Ordering::SeqCst);
    }
    unsafe {
        libc::signal(libc::SIGTERM, handler as libc::sighandler_t);
        libc::signal(libc::SIGINT, handler as libc::sighandler_t);
    }
    let _ = std::thread::spawn(move || {
        while !SHUTDOWN.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(50));
        }
        r2.store(false, Ordering::SeqCst);
    });

    let driver = AeronDriver::new(&ctx).expect("AeronDriver::new");
    driver.start(true).expect("driver.start");
    log::info!("aeron-md-runner: media driver started [dir={}]", aeron_dir);

    while running.load(Ordering::Acquire) {
        match driver.main_do_work() {
            Ok(work) => driver.main_idle_strategy(work),
            Err(_) => break,
        }
    }
    log::info!("aeron-md-runner: shutting down");
}

#[cfg(feature = "rusteron-transport")]
static SHUTDOWN: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
