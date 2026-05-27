//! Catalog corruption / partial-write recovery — P0 #6.
//!
//! Production deployments can land any of the following on disk after
//! a crash, power loss, or filesystem fault:
//!
//! 1. **Catalog header with a wrong major version.** A future-format
//!    or rolled-back binary mounting an incompatible catalog must
//!    refuse to open rather than silently mis-parse descriptors.
//! 2. **Catalog file smaller than `CatalogHeader::BLOCK_LENGTH`.** A
//!    half-written file from the very first allocation. The open path
//!    must either grow the file to a usable size or surface a clear
//!    error — never panic.
//! 3. **Torn final descriptor (zeroed length field).** Power loss
//!    between catalog descriptor sizing and content write. All
//!    descriptors *before* the torn one must remain readable.
//! 4. **Descriptor with `state != Valid`.** An INVALID/DELETED entry
//!    in the middle of the catalog: build_index must skip it and
//!    continue scanning the rest.
//! 5. **Half-zeroed final descriptor body.** Header length looks
//!    correct but the body is all zeros: open must not crash. The
//!    descriptor may decode as junk, but the catalog stays usable
//!    for adjacent entries.
//!
//! Java's `Catalog` makes the same five guarantees; this test is the
//! Rust equivalent so a production operator restarting an archive
//! after a fault sees the same outcomes as they would on Java.
//!
//! These run as ordinary integration tests (no archive subprocess
//! needed) since `Catalog::open` is a pure crate-internal API:
//! ```text
//!   cargo test --features aeron-archive/rusteron-transport \
//!       --test system_catalog_corruption -- --nocapture
//! ```

use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use aeron_archive::catalog::{Catalog, SystemEpochClock, DESCRIPTOR_HEADER_LENGTH};
use aeron_archive_codecs::messages::types::RecordingState;
use aeron_archive_codecs::messages::{CatalogHeader, RecordingDescriptorHeader};
use tempfile::tempdir;

const CATALOG_FILE_NAME: &str = "archive.catalog";
const DEFAULT_CAPACITY: i64 = 1024 * 1024;

fn open_catalog(dir: &Path) -> Catalog {
    Catalog::open(
        dir,
        DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .expect("open catalog")
}

fn populate(dir: &Path, count: usize) {
    let mut c = open_catalog(dir);
    for i in 0..count {
        c.add_new_active_recording(
            i as i64 * 1024,
            12345 + i as i64,
            7,
            64 * 1024 * 1024,
            64 * 1024,
            1408,
            0xC0DE + i as i32,
            100 + i as i32,
            &format!("aeron:ipc?alias=ch-s-{}", i),
            &format!("aeron:ipc?alias=ch-o-{}", i),
            &format!("source-{}", i),
        )
        .unwrap();
    }
    drop(c);
}

fn catalog_path(dir: &Path) -> std::path::PathBuf {
    dir.join(CATALOG_FILE_NAME)
}

/// Read `header.alignment` from the catalog file — descriptor frames
/// are aligned to this value. A fresh Rust catalog uses cache-line
/// alignment (64); legacy migrated catalogs may use 1024.
fn read_alignment(path: &Path) -> i32 {
    let bytes = read_at(path, 16, 4);
    i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
}

fn align_up(value: i32, alignment: i32) -> i32 {
    ((value + alignment - 1) / alignment) * alignment
}

/// Open file with the catalog mmap dropped, mutate raw bytes, drop file.
fn poke(path: &Path, offset: u64, bytes: &[u8]) {
    let mut f = OpenOptions::new().write(true).open(path).unwrap();
    f.seek(SeekFrom::Start(offset)).unwrap();
    f.write_all(bytes).unwrap();
    f.flush().unwrap();
}

fn read_at(path: &Path, offset: u64, n: usize) -> Vec<u8> {
    let mut f = OpenOptions::new().read(true).open(path).unwrap();
    f.seek(SeekFrom::Start(offset)).unwrap();
    let mut buf = vec![0u8; n];
    f.read_exact(&mut buf).unwrap();
    buf
}

/// Mismatched major version → `Catalog::open` returns a typed
/// `IncompatibleVersion` error instead of trying to parse junk.
#[test]
fn open_with_wrong_major_version_returns_error() {
    let dir = tempdir().unwrap();
    populate(dir.path(), 2);

    // Header.version is the first 4 bytes (little-endian i32). The
    // archive's current major is 3 (catalog SemanticVersion). Stamp
    // a future major like 99 to simulate downgrading a binary onto
    // a catalog written by a newer one.
    poke(
        &catalog_path(dir.path()),
        0,
        &i32::to_le_bytes(99 << 16),
    );

    let result = Catalog::open(
        dir.path(),
        DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    );
    let err = match result {
        Ok(_) => panic!("expected IncompatibleVersion, got Ok"),
        Err(e) => e,
    };
    let msg = format!("{}", err);
    assert!(
        msg.to_lowercase().contains("version"),
        "error should reference version mismatch; got: {}",
        msg
    );
    println!("good: catalog refused to open ({})", msg);
}

/// Truncated catalog file (less than one header). `Catalog::open`
/// grows the file back to the requested capacity (matches Java) —
/// the on-disk header at that point is zero, so we get a fresh
/// catalog. Critically: no panic.
#[test]
fn open_with_truncated_header_recovers_or_errors_cleanly() {
    let dir = tempdir().unwrap();
    populate(dir.path(), 1);

    // Truncate to a few bytes — less than CatalogHeader::BLOCK_LENGTH.
    {
        let f = OpenOptions::new()
            .write(true)
            .open(catalog_path(dir.path()))
            .unwrap();
        f.set_len(8).unwrap();
    }

    let result = Catalog::open(
        dir.path(),
        DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    );
    match result {
        Ok(c) => {
            // Auto-grown + parsed; we don't insist on entry count
            // here — just that we didn't crash and the catalog is
            // useable.
            let _ = c.next_recording_id();
        }
        Err(e) => {
            let msg = format!("{}", e).to_lowercase();
            assert!(
                msg.contains("version") || msg.contains("catalog") || msg.contains("io"),
                "expected typed error after truncation; got: {}",
                e
            );
        }
    }
}

/// Last descriptor's length field is zeroed (frame_length=0) →
/// `build_index` stops at it. Earlier descriptors must still be
/// indexed and returnable.
#[test]
fn torn_final_descriptor_preserves_prior_entries() {
    let dir = tempdir().unwrap();
    populate(dir.path(), 4);

    // Find the offset of the LAST descriptor. With default alignment
    // (4096), each descriptor occupies one aligned block whose body
    // is small enough to fit in one alignment slot. Walk the file to
    // find descriptor #3's offset robustly.
    let path = catalog_path(dir.path());
    let alignment = read_alignment(&path);
    let mut off = CatalogHeader::BLOCK_LENGTH as u64;
    let mut last_off = off;
    for _ in 0..4 {
        let hdr = read_at(&path, off, DESCRIPTOR_HEADER_LENGTH);
        let len = i32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        assert!(len > 0, "descriptor length should be positive at {}", off);
        let aligned = align_up(len + DESCRIPTOR_HEADER_LENGTH as i32, alignment);
        last_off = off;
        off += aligned as u64;
    }
    // Zero out the LENGTH field of the last descriptor → frame_length_at
    // returns -1 there, build_index stops, but the earlier 3 must still
    // be indexed.
    poke(&path, last_off, &i32::to_le_bytes(0));

    let c = open_catalog(dir.path());
    let count = c.entry_count();
    assert_eq!(
        count, 3,
        "expected first 3 descriptors to survive; got {} entries",
        count
    );
    let d0 = c.recording_descriptor(0).unwrap();
    assert_eq!(d0.session_id, 0xC0DE);
    println!(
        "good: torn final descriptor → {} surviving entries, recording 0 readable",
        count
    );
}

/// Middle descriptor has `state = INVALID` → it's skipped in the
/// index but scanning continues so descriptors AFTER it stay
/// reachable. Java's Catalog.buildIndex behaves the same way.
#[test]
fn invalid_state_descriptor_is_skipped_but_scan_continues() {
    let dir = tempdir().unwrap();
    populate(dir.path(), 4);

    let path = catalog_path(dir.path());
    let alignment = read_alignment(&path);
    let mut off = CatalogHeader::BLOCK_LENGTH as u64;
    // Walk to descriptor #1 (the second one).
    let hdr0 = read_at(&path, off, DESCRIPTOR_HEADER_LENGTH);
    let len0 = i32::from_le_bytes([hdr0[0], hdr0[1], hdr0[2], hdr0[3]]);
    let aligned0 = align_up(len0 + DESCRIPTOR_HEADER_LENGTH as i32, alignment);
    off += aligned0 as u64;

    // Stamp state = Invalid (value 1 in the RecordingState enum) on
    // descriptor #1's header.
    let invalid = RecordingState::Invalid.value();
    poke(
        &path,
        off + RecordingDescriptorHeader::STATE_OFFSET as u64,
        &i32::to_le_bytes(invalid),
    );

    let c = open_catalog(dir.path());
    // The index should contain 3 of the 4 originally-Valid entries —
    // recording 1 is skipped.
    let mut surviving = Vec::new();
    for id in 0..4 {
        if c.has_recording(id) {
            surviving.push(id);
        }
    }
    assert_eq!(
        surviving,
        vec![0, 2, 3],
        "expected recording 1 to be skipped, others kept; got {:?}",
        surviving
    );
    // The catalog's next_recording_id must still reflect that 4 ids
    // have been issued (allocation is monotonic; Invalid doesn't
    // re-cycle an id).
    assert_eq!(c.next_recording_id(), 4);
    println!(
        "good: invalid-state descriptor skipped; surviving ids={:?}, next_id={}",
        surviving,
        c.next_recording_id()
    );
}

/// Half-zeroed final descriptor body: length field intact, body
/// zeroed past the header. We accept either of two safe outcomes:
///   - the body decodes as junk but `Catalog::open` succeeds AND
///     entry_count == original (the descriptor is still indexed,
///     reads may surface garbage), or
///   - build_index drops the half-written entry as suspicious.
/// We just need no panic.
#[test]
fn half_zeroed_final_descriptor_body_does_not_panic() {
    let dir = tempdir().unwrap();
    populate(dir.path(), 3);

    let path = catalog_path(dir.path());
    let alignment = read_alignment(&path);
    let mut off = CatalogHeader::BLOCK_LENGTH as u64;
    let mut last_off = off;
    for _ in 0..3 {
        let hdr = read_at(&path, off, DESCRIPTOR_HEADER_LENGTH);
        let len = i32::from_le_bytes([hdr[0], hdr[1], hdr[2], hdr[3]]);
        let aligned = align_up(len + DESCRIPTOR_HEADER_LENGTH as i32, alignment);
        last_off = off;
        off += aligned as u64;
    }
    // Last descriptor: keep header intact (frame_length still
    // positive), zero out everything from the body onwards up to the
    // aligned end.
    let last_hdr = read_at(&path, last_off, DESCRIPTOR_HEADER_LENGTH);
    let last_len = i32::from_le_bytes([last_hdr[0], last_hdr[1], last_hdr[2], last_hdr[3]]);
    let aligned = align_up(last_len + DESCRIPTOR_HEADER_LENGTH as i32, alignment);
    let body_off = last_off + DESCRIPTOR_HEADER_LENGTH as u64;
    let zero_len = aligned as u64 - DESCRIPTOR_HEADER_LENGTH as u64;
    let zeros = vec![0u8; zero_len as usize];
    poke(&path, body_off, &zeros);

    // Just confirming open doesn't panic — and that the prior 2
    // descriptors are still queryable.
    let c = open_catalog(dir.path());
    assert!(c.has_recording(0));
    assert!(c.has_recording(1));
    let n = c.entry_count();
    assert!(n >= 2, "expected at least 2 surviving entries; got {}", n);
    println!("good: half-zeroed final descriptor body → {} entries", n);
}
