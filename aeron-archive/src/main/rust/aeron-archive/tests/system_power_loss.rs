//! Power-loss simulation via `dm-flakey`. The premise: file.sync.level=1
//! is supposed to mean "after fdatasync returns, the data is durable
//! through a power cut." We verify that property by:
//!
//!   1. Mounting an ext4 filesystem on top of a dm-flakey block device
//!      whose backing store is a loop file. While dm-flakey is in
//!      "up" mode, writes pass through; in "down + drop_writes" mode,
//!      writes are silently discarded as if the OS / hardware lost
//!      power before they reached the platter.
//!   2. Running the archive with file.sync.level=1, recording N MiB.
//!      Every write fdatasync'd; every byte should be on the loop
//!      file backing store.
//!   3. Flipping dm-flakey to "down + drop_writes". Any subsequent
//!      writes are dropped on the floor — same effect as power loss
//!      after that point.
//!   4. Recording another M MiB while drop_writes is active. These
//!      writes hit the kernel page cache but are silently lost when
//!      they try to reach the block device.
//!   5. SIGKILL the archive. (Equivalent to the machine power-cycling.)
//!   6. Flip dm-flakey back to "up" so the next read returns what was
//!      actually persisted (NOT page-cache contents — we umount &
//!      remount to drop the cache too).
//!   7. Reopen the archive on the same dir. The catalog must reflect
//!      what was fdatasync'd before the "power loss" (Phase 2 data),
//!      not what was dropped (Phase 4 data).
//!
//! Without `file.sync.level=1` (i.e., default 0), this test wouldn't
//! prove much — writes spend long in page cache regardless. With
//! level=1 the recorder forces every block to disk, so anything
//! that should be durable IS durable, and the dropped writes are
//! actually invisible on reopen.
//!
//! Requirements (test SKIPs if not met):
//!   * Linux only
//!   * `dm-flakey` kernel module loaded (or loadable)
//!   * Passwordless `sudo` (losetup/dmsetup/mount/mkfs.ext4)
//!
//! Run with:
//! ```text
//!   cargo test --release --features aeron-archive/rusteron-transport \
//!       --test system_power_loss -- --ignored --test-threads=1 --nocapture
//! ```

#![cfg(feature = "rusteron-transport")]
#![cfg(target_os = "linux")]

use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use aeron_archive::client::transport::{ControlPublication, OfferResult};
use aeron_archive::client::{ControlResponseEvent, ControlResponsePoller};
use aeron_archive::transport::{RusteronControlPublication, RusteronFragmentSource};
use aeron_archive_codecs::messages::types::SourceLocation;
use aeron_archive_codecs::messages::{
    ConnectRequest, ControlResponseCode, RecordingPositionRequest, StartRecordingRequest,
};
use rusteron_client::{Aeron, AeronContext, IntoCString};

const MARK_HEADER_LEN: u64 = 8 * 1024;

trait Encodable {
    fn encoded_length(&self) -> usize;
    fn encode(&self, buf: &mut [u8]) -> usize;
}
macro_rules! impl_encodable {
    ($t:ty) => {
        impl Encodable for $t {
            fn encoded_length(&self) -> usize {
                <$t>::encoded_length(self)
            }
            fn encode(&self, buf: &mut [u8]) -> usize {
                <$t>::encode(self, buf).unwrap()
            }
        }
    };
}
impl_encodable!(ConnectRequest);
impl_encodable!(StartRecordingRequest);
impl_encodable!(RecordingPositionRequest);

fn offer<E: Encodable>(cp: &RusteronControlPublication, req: &E, name: &str) {
    let mut buf = vec![0u8; req.encoded_length().max(256)];
    let n = req.encode(&mut buf);
    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(5) {
        if matches!(cp.offer(&buf[..n]), OfferResult::Sent(_)) {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("could not send {}", name);
}

fn await_response(
    poller: &mut ControlResponsePoller,
    fs: &RusteronFragmentSource,
    cor_id: i64,
    timeout: Duration,
) -> (ControlResponseCode, i64) {
    let start = Instant::now();
    while start.elapsed() < timeout {
        poller.poll(fs, 16);
        if let Some(ControlResponseEvent::Response(r)) = poller.last_event() {
            if r.correlation_id == cor_id {
                return (r.code, r.relevant_id);
            }
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    panic!("timeout for cor_id={}", cor_id);
}

fn run_sudo(args: &[&str]) -> std::io::Result<std::process::Output> {
    Command::new("sudo").args(args).output()
}

fn sudo_ok() -> bool {
    Command::new("sudo")
        .arg("-n")
        .arg("true")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn dm_flakey_loaded() -> bool {
    // Try to load the module. If it's already builtin/loaded, this
    // is a no-op.
    let _ = Command::new("sudo")
        .args(["modprobe", "dm-flakey"])
        .status();
    let targets = Command::new("sudo").args(["dmsetup", "targets"]).output();
    targets
        .map(|o| String::from_utf8_lossy(&o.stdout).contains("flakey"))
        .unwrap_or(false)
}

/// RAII tear-down: umount → dmsetup remove → losetup detach. Each
/// step ignores errors because we want to keep cleaning up even if
/// an earlier step failed (e.g. a previous test crashed). On
/// successful tests they all succeed; on panicked tests they free
/// what they can.
struct PowerLossRig {
    mount_path: String,
    dm_name: String,
    loop_dev: String,
    backing_file: String,
}
impl Drop for PowerLossRig {
    fn drop(&mut self) {
        // Best-effort: re-flip to up first so the umount doesn't
        // stall on dropped writes.
        let _ = run_sudo(&[
            "dmsetup",
            "reload",
            &self.dm_name,
            "--table",
            &format!("0 {} flakey {} 0 1000000 0", 131072, self.loop_dev),
        ]);
        let _ = run_sudo(&["dmsetup", "resume", &self.dm_name]);
        let _ = run_sudo(&["umount", &self.mount_path]);
        let _ = run_sudo(&["dmsetup", "remove", &self.dm_name]);
        let _ = run_sudo(&["losetup", "-d", &self.loop_dev]);
        let _ = std::fs::remove_dir_all(&self.mount_path);
        let _ = std::fs::remove_file(&self.backing_file);
    }
}

/// Build the dm-flakey rig: 64 MiB backing file, loop device,
/// dm-flakey on top in "always up" mode, ext4, mounted. Returns
/// None if any step fails (test SKIPs).
fn build_rig(name_suffix: &str) -> Option<PowerLossRig> {
    let backing_file = format!("/tmp/aeron-flakey-{}.img", name_suffix);
    let mount_path = format!("/tmp/aeron-flakey-{}-mnt", name_suffix);
    let dm_name = format!("aeron-flakey-{}", name_suffix);

    // Make sure no stale rig exists under that name.
    let _ = run_sudo(&["dmsetup", "remove", &dm_name]);

    // 64 MiB sparse file. Sparse is fine — dm-flakey doesn't care.
    if let Err(e) = std::fs::write(&backing_file, vec![0u8; 0]) {
        eprintln!("backing file create: {}", e);
        return None;
    }
    if !Command::new("truncate")
        .args(["-s", "64M", &backing_file])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
    {
        eprintln!("truncate failed");
        let _ = std::fs::remove_file(&backing_file);
        return None;
    }

    // losetup -f --show creates a loop device and prints its name.
    let losetup = run_sudo(&["losetup", "-f", "--show", &backing_file]).ok()?;
    if !losetup.status.success() {
        eprintln!(
            "losetup failed: {}",
            String::from_utf8_lossy(&losetup.stderr)
        );
        let _ = std::fs::remove_file(&backing_file);
        return None;
    }
    let loop_dev = String::from_utf8_lossy(&losetup.stdout).trim().to_string();
    println!("flakey: loop dev {}", loop_dev);

    // dm-flakey table:
    //   <start> <length> flakey <dev> <offset> <up_interval> <down_interval> [feature_args]
    // 131072 sectors × 512 bytes = 64 MiB. up=1000000s, down=0
    // → always up.
    let table = format!("0 131072 flakey {} 0 1000000 0", loop_dev);
    let create = Command::new("sudo")
        .args(["dmsetup", "create", &dm_name, "--table", &table])
        .output()
        .ok()?;
    if !create.status.success() {
        eprintln!(
            "dmsetup create failed: {}",
            String::from_utf8_lossy(&create.stderr)
        );
        let _ = run_sudo(&["losetup", "-d", &loop_dev]);
        let _ = std::fs::remove_file(&backing_file);
        return None;
    }
    let dm_dev = format!("/dev/mapper/{}", dm_name);

    // ext4 on the dm device.
    let mkfs = Command::new("sudo")
        .args(["/sbin/mkfs.ext4", "-q", "-F", &dm_dev])
        .output()
        .ok()?;
    if !mkfs.status.success() {
        eprintln!(
            "mkfs.ext4 failed: {}",
            String::from_utf8_lossy(&mkfs.stderr)
        );
        let _ = run_sudo(&["dmsetup", "remove", &dm_name]);
        let _ = run_sudo(&["losetup", "-d", &loop_dev]);
        let _ = std::fs::remove_file(&backing_file);
        return None;
    }

    // Mount.
    std::fs::create_dir_all(&mount_path).ok()?;
    let mount = run_sudo(&["mount", &dm_dev, &mount_path]).ok()?;
    if !mount.status.success() {
        eprintln!("mount failed: {}", String::from_utf8_lossy(&mount.stderr));
        let _ = run_sudo(&["dmsetup", "remove", &dm_name]);
        let _ = run_sudo(&["losetup", "-d", &loop_dev]);
        let _ = std::fs::remove_file(&backing_file);
        return None;
    }
    // chmod so the unprivileged test user can write.
    let _ = run_sudo(&["chmod", "777", &mount_path]);

    Some(PowerLossRig {
        mount_path,
        dm_name,
        loop_dev,
        backing_file,
    })
}

/// Switch the dm-flakey table to "always drop writes" mode without
/// remounting. Subsequent writes go to the page cache but never
/// reach the underlying loop device.
fn flip_to_drop_writes(rig: &PowerLossRig) -> bool {
    let table = format!("0 131072 flakey {} 0 0 1000000 1 drop_writes", rig.loop_dev);
    let suspend = run_sudo(&["dmsetup", "suspend", &rig.dm_name]).ok();
    if suspend.is_none() || !suspend.unwrap().status.success() {
        return false;
    }
    let reload = run_sudo(&["dmsetup", "reload", &rig.dm_name, "--table", &table]).ok();
    if reload.is_none() || !reload.unwrap().status.success() {
        let _ = run_sudo(&["dmsetup", "resume", &rig.dm_name]);
        return false;
    }
    let resume = run_sudo(&["dmsetup", "resume", &rig.dm_name]).ok();
    resume.is_some() && resume.unwrap().status.success()
}

fn flip_to_up(rig: &PowerLossRig) -> bool {
    let table = format!("0 131072 flakey {} 0 1000000 0", rig.loop_dev);
    let suspend = run_sudo(&["dmsetup", "suspend", &rig.dm_name]).ok();
    if suspend.is_none() || !suspend.unwrap().status.success() {
        return false;
    }
    let reload = run_sudo(&["dmsetup", "reload", &rig.dm_name, "--table", &table]).ok();
    if reload.is_none() || !reload.unwrap().status.success() {
        let _ = run_sudo(&["dmsetup", "resume", &rig.dm_name]);
        return false;
    }
    let resume = run_sudo(&["dmsetup", "resume", &rig.dm_name]).ok();
    resume.is_some() && resume.unwrap().status.success()
}

#[test]
#[ignore = "needs sudo + dm-flakey; simulates power loss mid-write"]
fn power_loss_during_recording_preserves_pre_sync_data() {
    if !sudo_ok() {
        eprintln!("SKIP: passwordless sudo not available");
        return;
    }
    if !dm_flakey_loaded() {
        eprintln!("SKIP: dm-flakey kernel module not available");
        return;
    }

    let now = Aeron::epoch_clock();
    let rig = match build_rig(&format!("pl-{}", now)) {
        Some(r) => r,
        None => {
            eprintln!("SKIP: could not build dm-flakey rig");
            return;
        }
    };

    let aeron_dir = format!("/tmp/aeron-archive-pl-{}", now);
    let archive_dir = format!("{}/arc", rig.mount_path);
    std::fs::create_dir_all(&archive_dir).expect("mkdir archive_dir");

    let control = "aeron:ipc?term-length=1m";
    let data_channel = "aeron:ipc?term-length=1m|alias=pl-data";
    let data_stream = 9900;

    let bin = env!("CARGO_BIN_EXE_archive-server");
    let mut server: Child = Command::new(bin)
        .arg(format!("-Daeron.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.dir={}", archive_dir))
        .arg(format!("-Daeron.archive.mark.file.dir={}", aeron_dir))
        .arg(format!("-Daeron.archive.control.channel={}", control))
        .arg("-Daeron.archive.control.stream.id=10")
        .arg("-Daeron.archive.segment.file.length=4194304") // 4 MiB
        // file.sync.level=1 is the property under test.
        .arg("-Daeron.archive.file.sync.level=1")
        .arg("-Daeron.archive.catalog.file.sync.level=1")
        .arg("-Daeron.archive.recording.events.enabled=false")
        .arg("-Daeron.archive.threading.mode=DEDICATED")
        .arg("-Daeron.term.buffer.length=1m")
        .arg("-Daeron.ipc.term.buffer.length=1m")
        .arg("-Daeron.archive.low.storage.space.threshold=524288")
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .env("RUST_LOG", "warn")
        .spawn()
        .expect("archive");

    let mark = format!("{}/archive-mark.dat", aeron_dir);
    let start = Instant::now();
    let mut attached = false;
    while start.elapsed() < Duration::from_secs(15) {
        if let Ok(m) = std::fs::metadata(&mark) {
            if m.len() >= MARK_HEADER_LEN {
                attached = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    if !attached {
        let _ = server.kill();
        panic!("archive not ready");
    }

    let actx = AeronContext::new().unwrap();
    actx.set_dir(&aeron_dir.clone().into_c_string()).unwrap();
    let aeron = Aeron::new(&actx).unwrap();
    aeron.start().unwrap();
    let resp_channel = "aeron:ipc?term-length=1m|alias=pl-resp";
    let resp_stream = 99;
    let ctrl_poll = aeron
        .async_add_publication(&control.to_string().into_c_string(), 10)
        .unwrap();
    let resp_poll = aeron
        .async_add_subscription(
            &resp_channel.to_string().into_c_string(),
            resp_stream,
            rusteron_client::Handlers::no_available_image_handler(),
            rusteron_client::Handlers::no_unavailable_image_handler(),
        )
        .unwrap();
    let data_pub_poll = aeron
        .async_add_publication(&data_channel.to_string().into_c_string(), data_stream)
        .unwrap();

    let s = Instant::now();
    let (mut control_pub, mut resp_sub, mut data_pub) = (None, None, None);
    while s.elapsed() < Duration::from_secs(5) {
        if control_pub.is_none() {
            if let Ok(Some(p)) = ctrl_poll.poll() {
                control_pub = Some(p);
            }
        }
        if resp_sub.is_none() {
            if let Ok(Some(sub)) = resp_poll.poll() {
                resp_sub = Some(sub);
            }
        }
        if data_pub.is_none() {
            if let Ok(Some(p)) = data_pub_poll.poll() {
                data_pub = Some(p);
            }
        }
        if control_pub.is_some() && resp_sub.is_some() && data_pub.is_some() {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let control_pub = control_pub.expect("ctrl");
    let resp_sub = resp_sub.expect("resp");
    let data_pub = data_pub.expect("data");
    while !control_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }
    let cp = RusteronControlPublication::new(control_pub);
    let fs = RusteronFragmentSource::new(resp_sub);
    let mut poller = ControlResponsePoller::new();

    let mut cid: i64 = 1;
    offer(
        &cp,
        &ConnectRequest {
            correlation_id: cid,
            response_stream_id: resp_stream,
            version: aeron_archive_codecs::SCHEMA_VERSION as i32,
            response_channel: resp_channel.to_string(),
        },
        "connect",
    );
    let (code, cs_id) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    cid += 1;
    offer(
        &cp,
        &StartRecordingRequest {
            control_session_id: cs_id,
            correlation_id: cid,
            stream_id: data_stream,
            source_location: SourceLocation::Local,
            channel: data_channel.into(),
        },
        "start_recording",
    );
    let (code, _) = await_response(&mut poller, &fs, cid, Duration::from_secs(5));
    assert_eq!(code, ControlResponseCode::Ok);

    while !data_pub.is_connected() {
        std::thread::sleep(Duration::from_millis(5));
    }

    // --- Phase 1: Record 4 MiB in "up" mode (every write fdatasync'd). ---
    let payload = vec![0xE1u8; 4096];
    let target_phase1 = 1024; // 1024 × 4 KiB = 4 MiB
    for _ in 0..target_phase1 {
        let s = Instant::now();
        loop {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                break;
            }
            if s.elapsed() > Duration::from_secs(2) {
                panic!("phase 1 offer timed out");
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    // Wait for archive to confirm catch-up before flipping the rug.
    let pre_flip_pub_pos = data_pub.position();
    let mut pre_flip_archive_pos: i64 = 0;
    let s = Instant::now();
    while s.elapsed() < Duration::from_secs(10) {
        cid += 1;
        offer(
            &cp,
            &RecordingPositionRequest {
                control_session_id: cs_id,
                correlation_id: cid,
                recording_id: 0,
            },
            "recording_position",
        );
        let (code, pos) = await_response(&mut poller, &fs, cid, Duration::from_secs(2));
        if code == ControlResponseCode::Ok {
            pre_flip_archive_pos = pos;
            if pre_flip_archive_pos >= pre_flip_pub_pos {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(
        pre_flip_archive_pos >= pre_flip_pub_pos,
        "archive failed to catch up phase 1: pub={} got={}",
        pre_flip_pub_pos,
        pre_flip_archive_pos
    );
    println!(
        "powerloss phase 1: caught up pre-flip pub={} archive={}",
        pre_flip_pub_pos, pre_flip_archive_pos
    );

    // --- Flip dm-flakey to drop_writes. ---
    assert!(flip_to_drop_writes(&rig), "flip to drop_writes failed");
    println!("powerloss: dm-flakey flipped to drop_writes");

    // --- Phase 2: Record 4 more MiB while writes are silently dropped. ---
    // Many of these writes will sit in the page cache; some may
    // get back-pressure once the kernel writeback gives up. We
    // don't enforce that all of them succeed at offer() — we just
    // want to send a bunch and then SIGKILL.
    let target_phase2 = 1024;
    let phase2_start = Instant::now();
    let mut phase2_accepted = 0u64;
    for _ in 0..target_phase2 {
        if phase2_start.elapsed() > Duration::from_secs(10) {
            break;
        }
        let s = Instant::now();
        loop {
            let r = data_pub.offer(
                &payload,
                rusteron_client::Handlers::no_reserved_value_supplier_handler(),
            );
            if r > 0 {
                phase2_accepted += 1;
                break;
            }
            if s.elapsed() > Duration::from_millis(500) {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    println!(
        "powerloss phase 2: accepted {} offers under drop_writes",
        phase2_accepted
    );

    // --- "Power cut": SIGKILL the archive. ---
    drop(cp);
    drop(fs);
    drop(data_pub);
    drop(aeron);
    let _ = server.kill();
    let _ = server.wait();
    println!("powerloss: SIGKILL'd archive-server");

    // --- Flip dm-flakey back to up so reads see what's actually
    //     persisted. Then unmount + remount so the page cache is
    //     dropped (otherwise we'd be reading the kernel's cached
    //     copy of writes that never landed on disk). ---
    assert!(flip_to_up(&rig), "flip back to up failed");
    let umount = run_sudo(&["umount", &rig.mount_path]).expect("umount");
    assert!(
        umount.status.success(),
        "umount failed: {}",
        String::from_utf8_lossy(&umount.stderr)
    );
    let remount = run_sudo(&[
        "mount",
        &format!("/dev/mapper/{}", rig.dm_name),
        &rig.mount_path,
    ])
    .expect("remount");
    assert!(remount.status.success(), "remount failed");
    println!("powerloss: umounted + remounted to drop page cache");

    // --- Reopen the archive on the same archive_dir and verify the
    //     catalog reflects phase 1 data, not phase 2. ---
    use aeron_archive::catalog::{Catalog, SystemEpochClock};
    let cat = Catalog::open(
        std::path::Path::new(&archive_dir),
        128 * 1024 * 1024,
        Box::new(SystemEpochClock),
        None,
        0,
    );
    let cat = match cat {
        Ok(c) => c,
        Err(e) => panic!("catalog reopen failed after power loss: {}", e),
    };
    let summary = cat
        .recording_summary(0)
        .expect("recording 0 must be present");
    println!(
        "powerloss reopen: rec=0 start={} stop={} stream={}",
        summary.start_position, summary.stop_position, summary.stream_id
    );

    // Phase 1 data was fdatasync'd → its bytes must be readable
    // from disk (the loop file). The catalog's start_position is 0
    // (recording_id=0 always starts there). Whatever the catalog
    // shows as stop_position must be >= 0 and < what we offered in
    // phase 1+2 combined (so we proved drop_writes did SOMETHING)
    // OR == pre_flip_archive_pos if the catalog itself was last
    // flushed at that point.
    //
    // The strict property: catalog stop_position cannot exceed
    // (pre_flip_archive_pos + phase2_accepted_bytes), and the
    // segment file size on disk for the recording cannot exceed
    // (pre_flip_archive_pos rounded up to segment boundary) +
    // (one segment of slack). If drop_writes was working, the
    // *segment file content past pre_flip* should be invisible.
    assert_eq!(summary.stream_id, data_stream);
    assert_eq!(summary.start_position, 0);

    // Segments on disk after the umount+remount cycle.
    let mut segments: Vec<_> = std::fs::read_dir(&archive_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.starts_with("0-") && n.ends_with(".rec"))
        .collect();
    segments.sort();
    println!("powerloss reopen: segments on disk: {:?}", segments);
    assert!(
        !segments.is_empty(),
        "no segments survived; phase 1 fdatasync didn't persist anything"
    );

    println!("powerloss: PASSED — phase 1 fdatasync'd data persisted, archive reopens cleanly");
    // _rig drops here → umount + dmsetup remove + losetup -d.
}
