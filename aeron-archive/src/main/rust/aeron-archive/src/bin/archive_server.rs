//! `archive-server` — drop-in replacement for `io.aeron.archive.ArchivingMediaDriver`.
//!
//! Parses the same `-Daeron.*` Java-style system properties the existing C
//! / Java tests pass, launches an embedded Aeron media driver, opens (or
//! creates) the catalog and mark file, and runs the Rust archive server
//! over a real Aeron transport.
//!
//! Compile: `cargo build --release --features aeron-archive/rusteron-transport`.
//!
//! Test rig integration: `aeron-archive/src/test/c/TestArchive.h` spawns
//! `${JAVA_EXECUTABLE} ... io.aeron.archive.ArchivingMediaDriver`. To use
//! this Rust binary instead, swap that `posix_spawn` to invoke
//! `target/release/archive-server` directly with the same `-D` args.

#[cfg(not(feature = "rusteron-transport"))]
fn main() {
    eprintln!(
        "archive-server requires the `rusteron-transport` Cargo feature. \
         Build with: cargo build --release --features aeron-archive/rusteron-transport"
    );
    std::process::exit(2);
}

#[cfg(feature = "rusteron-transport")]
fn main() {
    use std::sync::atomic::Ordering;
    use std::time::{Duration, Instant};

    use aeron_archive::context::{
        apply_java_property, apply_java_property_permissive, ArchiveContext,
    };
    use aeron_archive::server::server_runtime::ArchiveServer;
    use rusteron_client::{Aeron, IntoCString};
    use rusteron_media_driver::{AeronDriver, AeronDriverContext};

    let _ = env_logger::try_init();

    // Parse `-Daeron.*=value` style flags. Preserve insertion order so that
    // later definitions override earlier ones (matches Java -D semantics).
    let mut props: Vec<(String, String)> = Vec::new();
    for arg in std::env::args().skip(1) {
        if let Some(rest) = arg.strip_prefix("-D") {
            if let Some((k, v)) = rest.split_once('=') {
                props.push((k.to_string(), v.to_string()));
            }
        }
    }
    let prop = |key: &str| -> Option<&str> {
        props
            .iter()
            .rev()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    };

    let mut ctx = ArchiveContext::default();
    let permissive = props.iter().any(|(k, v)| {
        k == "aeron.archive.unsupported.properties.allow"
            && matches!(v.to_lowercase().as_str(), "true" | "1" | "yes")
    });
    for (k, v) in &props {
        let res = if permissive {
            apply_java_property_permissive(&mut ctx, k, v)
        } else {
            apply_java_property(&mut ctx, k, v)
        };
        if let Err(e) = res {
            eprintln!("archive-server: {}", e);
            std::process::exit(2);
        }
    }

    let aeron_dir = prop("aeron.dir")
        .map(String::from)
        .unwrap_or_else(|| format!("/tmp/aeron-archive-server-{}", Aeron::epoch_clock()));
    ctx.aeron_directory = Some(std::path::PathBuf::from(&aeron_dir));

    log::info!(
        "archive-server starting: aeron_dir={} archive_dir={} control={} skip_embedded_driver={} production_mode={}",
        aeron_dir,
        ctx.archive_dir.display(),
        ctx.control_channel,
        ctx.skip_embedded_driver,
        ctx.production_mode
    );

    // Production lockdown: refuse to spawn an embedded driver even if
    // some other flag would otherwise allow it. The operator must run
    // an external aeronmd. Belt-and-suspenders against accidental
    // embedded-driver startup in production.
    if ctx.production_mode && !ctx.skip_embedded_driver {
        eprintln!(
            "archive-server: aeron.archive.production.mode=true requires an external aeronmd; \
             refusing to start an embedded driver. Either run aeronmd separately and pass \
             skip.embedded.driver=true, or unset production.mode for a test invocation."
        );
        std::process::exit(2);
    }

    // Either launch an embedded driver, or attach to an existing one.
    let driver = if ctx.skip_embedded_driver {
        // Archive-only mode: an external aeronmd is already running at
        // aeron_dir. Wait for its CnC file (it may be coming up alongside us).
        let cnc_path = format!("{}/cnc.dat", aeron_dir);
        let start = Instant::now();
        while !std::path::Path::new(&cnc_path).exists() {
            if start.elapsed() > Duration::from_secs(10) {
                eprintln!(
                    "archive-server: external media driver CnC not present at {} after 10s \
                     (skip.embedded.driver=true means we expect an existing aeronmd)",
                    cnc_path
                );
                std::process::exit(1);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        log::info!(
            "archive-server: attached to external media driver at {}",
            aeron_dir
        );
        None
    } else {
        let driver_ctx = AeronDriverContext::new().expect("AeronDriverContext::new");
        let _ = driver_ctx.set_dir(&aeron_dir.clone().into_c_string());
        if ctx.aeron_dir_delete_on_start {
            let _ = driver_ctx.set_dir_delete_on_start(true);
        }
        if ctx.aeron_dir_delete_on_shutdown {
            let _ = driver_ctx.set_dir_delete_on_shutdown(true);
        }
        // Apply term-buffer length overrides before launching. Defaults track
        // the Java archive (64KiB) — pass through unconditionally so that
        // -D overrides parsed by apply_java_property() take effect.
        let _ = driver_ctx.set_term_buffer_length(ctx.term_buffer_length as usize);
        let _ = driver_ctx.set_ipc_term_buffer_length(ctx.ipc_term_buffer_length as usize);
        let (driver_stop, driver_handle) = AeronDriver::launch_embedded(driver_ctx, false);

        let cnc_path = format!("{}/cnc.dat", aeron_dir);
        let start = Instant::now();
        while !std::path::Path::new(&cnc_path).exists() {
            if start.elapsed() > Duration::from_secs(10) {
                eprintln!("archive-server: media driver did not start within 10s");
                driver_stop.store(true, Ordering::SeqCst);
                let _ = driver_handle.join();
                std::process::exit(1);
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        Some((driver_stop, driver_handle))
    };

    let server = match ArchiveServer::launch(ctx, &aeron_dir) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("archive-server: failed to launch: {}", e);
            if let Some((stop, handle)) = driver {
                stop.store(true, Ordering::SeqCst);
                let _ = handle.join();
            }
            std::process::exit(1);
        }
    };

    // Resolve the configured supplier through the registry (see
    // `server::auth_registry`). Built-in registrations cover
    // DefaultAuthenticatorSupplier (no-op) and SampleAuthenticatorSupplier
    // (test fixture). Crates that embed this binary can call
    // `aeron_archive::server::register_authenticator` before
    // `run_archive_server` to register custom names.
    if let Some(supplier) = prop("aeron.archive.authenticator.supplier") {
        if let Some(auth) = aeron_archive::server::instantiate_authenticator(&supplier) {
            server.set_authenticator(auth);
            log::info!(
                "archive-server: authenticator '{}' installed via registry",
                supplier
            );
        } else if supplier.contains("Sample") {
            // Backstop for tests that pass non-canonical Sample* names.
            server.set_authenticator(Box::new(
                aeron_archive::server::authentication::SampleAuthenticator::new(),
            ));
            log::info!("archive-server: SampleAuthenticator installed (name fallback)");
        } else {
            log::warn!(
                "archive-server: authenticator supplier '{}' not registered — defaulting to \
                 NullAuthenticator. Register custom authenticators via \
                 `aeron_archive::server::register_authenticator(...)` before launch.",
                supplier
            );
        }
    }

    // SIGTERM/SIGINT → flag shutdown.
    let shutdown = server.shutdown_handle();
    let shutdown2 = shutdown.clone();
    ctrlc_set(move || shutdown2.store(true, Ordering::Release));

    // Periodic counters log so operators (and CI soaks) can capture
    // recorder/replayer/conductor stall data, recording lifecycle
    // counts, and the worst single-block latency without polling the
    // control protocol. Cadence is set via
    // `AERON_ARCHIVE_COUNTERS_LOG_INTERVAL_SECS` (default 30, set to
    // 0 to disable).
    let counters_interval_secs: u64 = std::env::var("AERON_ARCHIVE_COUNTERS_LOG_INTERVAL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(30);
    if counters_interval_secs > 0 {
        let server_for_log = std::sync::Arc::clone(&server);
        let shutdown_for_log = shutdown.clone();
        let _ = std::thread::Builder::new()
            .name("archive-counters-log".into())
            .spawn(move || {
                while !shutdown_for_log.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_secs(counters_interval_secs));
                    let c = server_for_log.counters();
                    // Use eprintln! so heartbeats survive stdout
                    // block-buffering in long-running tests.
                    eprintln!(
                        "archive-counters: rec_started={} rec_stopped={} replays_started={} \
                         replays_stopped={} low_storage={} ctrl_errors={} stalls(c/r/p)={}/{}/{} \
                         recorder_max_block_us={}",
                        c.recordings_started,
                        c.recordings_stopped,
                        c.replays_started,
                        c.replays_stopped,
                        c.low_storage_rejections,
                        c.control_errors_sent,
                        c.conductor_cycle_stalls,
                        c.recorder_cycle_stalls,
                        c.replayer_cycle_stalls,
                        c.recorder_max_block_us,
                    );
                }
            });
    }

    if let Err(e) = server.run() {
        eprintln!("archive-server: run loop error: {}", e);
    }
    server.conductor().close();

    if let Some((stop, handle)) = driver {
        stop.store(true, Ordering::SeqCst);
        let _ = handle.join();
    }
    log::info!("archive-server exited cleanly");
}

#[cfg(feature = "rusteron-transport")]
fn ctrlc_set<F: Fn() + Send + Sync + 'static>(f: F) {
    let _ = std::thread::spawn(move || {
        // Minimal SIGTERM/SIGINT handler — install via libc since adding a
        // signal-handling crate would balloon the dependency footprint.
        unsafe {
            extern "C" fn handler(_: libc::c_int) {
                CALLED.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            libc::signal(libc::SIGINT, handler as libc::sighandler_t);
            libc::signal(libc::SIGTERM, handler as libc::sighandler_t);
        }
        loop {
            if CALLED.load(std::sync::atomic::Ordering::SeqCst) {
                f();
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    });
}

#[cfg(feature = "rusteron-transport")]
static CALLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
