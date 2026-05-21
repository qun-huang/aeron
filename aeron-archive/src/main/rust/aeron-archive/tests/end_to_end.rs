//! End-to-end integration test: catalog → writer → reader.
//!
//! Mirrors what `:aeron-archive:test --tests 'CatalogTest+RecordingWriterTest+ReplaySessionTest'`
//! covers on the Java side: a recording is created in the catalog, a stream
//! is written to segment files via `RecordingWriter`, the catalog is updated
//! to reflect the stop position, and then the recording is replayed back via
//! `RecordingReader`. Bytes round-trip exactly.

use aeron_archive::catalog::{Catalog, CatalogIndex, SystemEpochClock, DEFAULT_CAPACITY};
use aeron_archive::recording_reader::RecordingReader;
use aeron_archive::recording_writer::{build_data_frame, RecordingWriter};
use aeron_archive::server::{publication::MockPublication, RecordingEventsPublication};
use std::sync::Arc;
use tempfile::tempdir;

#[allow(dead_code)]
struct ArcPub(Arc<MockPublication>);
impl RecordingEventsPublication for ArcPub {
    fn offer(&self, b: &[u8]) -> bool {
        self.0.offer(b)
    }
}

#[test]
fn record_and_replay_round_trip() {
    let dir = tempdir().unwrap();
    let term = 64 * 1024;
    let segment = 256 * 1024;

    // 1. Create the catalog and add a recording metadata entry.
    let mut catalog = Catalog::open(
        dir.path(),
        DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .unwrap();
    let recording_id = catalog
        .add_new_active_recording(
            0,
            1_000_000,
            7,
            segment,
            term,
            1408,
            0xCAFE,
            42,
            "aeron:udp?endpoint=h:9999",
            "aeron:udp?endpoint=h:9999|alias=archive",
            "127.0.0.1:50000",
        )
        .unwrap();
    assert_eq!(recording_id, 0);
    assert_eq!(catalog.entry_count(), 1);

    // 2. Write some Aeron-style data frames into segment files.
    let mut writer = RecordingWriter::new(recording_id, 0, 0, term, segment, dir.path(), None, 0);
    writer.init().unwrap();

    let mut total_written: usize = 0;
    let payloads: Vec<Vec<u8>> = (0..16)
        .map(|i| {
            let mut p = vec![0u8; 256];
            p[0] = i as u8;
            p
        })
        .collect();
    for (i, p) in payloads.iter().enumerate() {
        let frame = build_data_frame(p, 0xCAFE, 0, (i * 256) as i32);
        writer.on_block(&frame, 0, frame.len(), 0xCAFE, 0).unwrap();
        total_written += frame.len();
    }
    let stop_position = writer.position();
    assert_eq!(stop_position as usize, total_written);
    writer.close().unwrap();

    // 3. Update the catalog with the stop position.
    catalog
        .recording_stopped(recording_id, stop_position, 1_000_001)
        .unwrap();
    assert_eq!(catalog.stop_position(recording_id).unwrap(), stop_position);

    // 4. Reopen the catalog from disk and verify state survives.
    drop(catalog);
    let catalog = Catalog::open(
        dir.path(),
        DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .unwrap();
    assert_eq!(catalog.entry_count(), 1);
    let summary = catalog.recording_summary(recording_id).unwrap();
    assert_eq!(summary.stop_position, stop_position);
    assert_eq!(summary.session_id, 0xCAFE);
    assert_eq!(summary.stream_id, 42);
    assert_eq!(summary.term_buffer_length, term);
    assert_eq!(summary.segment_file_length, segment);

    // 5. Replay every byte back via RecordingReader.
    let mut reader = RecordingReader::open(
        recording_id,
        dir.path(),
        summary.start_position,
        summary.stop_position,
        summary.start_position,
        summary.term_buffer_length,
        summary.segment_file_length,
    )
    .unwrap();
    let mut replayed = Vec::new();
    let mut buf = vec![0u8; 4096];
    loop {
        let n = reader.read(&mut buf).unwrap();
        if n == 0 {
            break;
        }
        replayed.extend_from_slice(&buf[..n]);
    }
    assert_eq!(replayed.len(), stop_position as usize);

    // Verify each frame's payload made it through.
    for (i, p) in payloads.iter().enumerate() {
        let frame_off = i * (32 + 256);
        let payload_off = frame_off + 32;
        assert_eq!(&replayed[payload_off..payload_off + p.len()], p.as_slice());
    }
}

#[test]
fn list_recordings_against_catalog() {
    use aeron_archive::server::{ControlResponseProxy, ListRecordingsSession};

    let dir = tempdir().unwrap();
    let mut catalog = Catalog::open(
        dir.path(),
        DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .unwrap();
    for i in 0..7 {
        catalog
            .add_new_active_recording(
                0,
                100 + i,
                0,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                10 + i as i32,
                20 + i as i32,
                "ch",
                "orig",
                "src",
            )
            .unwrap();
    }
    assert_eq!(catalog.entry_count(), 7);

    let pub_ = Arc::new(MockPublication::new());
    let mut proxy = ControlResponseProxy::new(ArcPub(pub_.clone()));
    let mut sess = ListRecordingsSession::new(1, 99, 2, 4, &catalog, &mut proxy);
    sess.run().unwrap();
    let frames = pub_.frames();
    let descriptor_id = aeron_archive::codecs::messages::RecordingDescriptor::TEMPLATE_ID;
    let descriptor_count = frames
        .iter()
        .filter(|f| {
            aeron_archive::codecs::header::MessageHeaderDecoder::wrap(
                aeron_archive::codecs::buffer::Slice::new(f),
                0,
            )
            .template_id()
                == descriptor_id
        })
        .count();
    assert_eq!(descriptor_count, 4);
}

#[test]
fn catalog_index_used_for_lookup() {
    let dir = tempdir().unwrap();
    let mut catalog = Catalog::open(
        dir.path(),
        DEFAULT_CAPACITY,
        Box::new(SystemEpochClock),
        None,
        0,
    )
    .unwrap();
    let mut ids = Vec::new();
    for i in 0..50 {
        ids.push(
            catalog
                .add_new_active_recording(
                    0,
                    100 + i,
                    0,
                    64 * 1024 * 1024,
                    64 * 1024,
                    1408,
                    i as i32,
                    1,
                    "a",
                    "b",
                    "c",
                )
                .unwrap(),
        );
    }
    let index: &CatalogIndex = catalog.index();
    assert_eq!(index.size(), 50);
    for &id in &ids {
        let off = index.recording_offset(id).unwrap();
        assert!(off >= 0);
    }
}
