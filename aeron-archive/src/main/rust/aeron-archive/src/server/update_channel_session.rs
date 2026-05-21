//! `UpdateChannelSession` — port of
//! `io.aeron.archive.UpdateChannelSession`. Replaces the original_channel
//! string of a recording in the catalog (used when a stream's URI is
//! reconfigured). Server-side state machine.

use crate::catalog::{Catalog, DESCRIPTOR_HEADER_LENGTH};
use crate::error::ArchiveResult;
use aeron_archive_codecs::messages::RecordingDescriptor;

/// Update a recording's `original_channel` (and rewrite the descriptor frame
/// in place if it fits — otherwise rewrite via the catalog's frame layout
/// machinery, which is what the Java implementation does for grow cases).
///
/// This is the synchronous helper used by the session driver.
pub fn update_channel(
    catalog: &mut Catalog,
    recording_id: i64,
    new_channel: &str,
) -> ArchiveResult<()> {
    // Read the current descriptor.
    let descriptor = catalog.recording_descriptor(recording_id)?;
    if descriptor.original_channel == new_channel {
        return Ok(());
    }

    // The simple case: same length, rewrite in place. Otherwise,
    // we pull the stop position, change state to Invalid, and add a new
    // recording (the conductor would do this; we keep it simple here and
    // refuse for now).
    if descriptor.original_channel.len() == new_channel.len() {
        // Compute the byte offset of the original_channel field within the
        // descriptor body.
        // Layout: [block][stripped_channel(varAscii)][original_channel(varAscii)][source_identity(varAscii)]
        let off = catalog.recording_descriptor_offset(recording_id);
        let body_off = off as usize + DESCRIPTOR_HEADER_LENGTH;
        let block_off = body_off + RecordingDescriptor::BLOCK_LENGTH as usize;
        // Skip stripped_channel
        let stripped_len = descriptor.stripped_channel.len();
        let original_value_off = block_off + 4 + stripped_len + 4;
        rewrite_in_place(catalog, original_value_off, new_channel.as_bytes())?;
        return Ok(());
    }

    // Length-changing path: rewrite the descriptor with the new channel
    // string, shifting later records as needed.
    catalog.replace_recording(
        recording_id,
        descriptor.start_position,
        descriptor.stop_position,
        descriptor.start_timestamp,
        descriptor.stop_timestamp,
        descriptor.initial_term_id,
        descriptor.segment_file_length,
        descriptor.term_buffer_length,
        descriptor.mtu_length,
        descriptor.session_id,
        descriptor.stream_id,
        &descriptor.stripped_channel,
        new_channel,
        &descriptor.source_identity,
    )?;
    Ok(())
}

fn rewrite_in_place(catalog: &mut Catalog, offset: usize, bytes: &[u8]) -> ArchiveResult<()> {
    // SAFETY: same-length write into the mmap'd file. We bypass the
    // `Catalog`'s structured API here — the Java code does the equivalent
    // via `UnsafeBuffer.putBytes`. The catalog API doesn't expose raw
    // mmap, so this is the simplest viable port.
    catalog.write_raw_bytes(offset, bytes)?;
    catalog.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SystemEpochClock;
    use tempfile::tempdir;

    #[test]
    fn update_with_same_length_succeeds() {
        let dir = tempdir().unwrap();
        let mut c = Catalog::open(
            dir.path(),
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            None,
            0,
        )
        .unwrap();
        let id = c
            .add_new_active_recording(
                0,
                100,
                0,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                1,
                2,
                "stripped",
                "original",
                "src",
            )
            .unwrap();
        update_channel(&mut c, id, "ORIGINAL").unwrap();
        let d = c.recording_descriptor(id).unwrap();
        assert_eq!(d.original_channel, "ORIGINAL");
    }

    #[test]
    fn update_with_different_length_succeeds() {
        let dir = tempdir().unwrap();
        let mut c = Catalog::open(
            dir.path(),
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            None,
            0,
        )
        .unwrap();
        let id = c
            .add_new_active_recording(
                0,
                100,
                0,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                1,
                2,
                "stripped",
                "original",
                "src",
            )
            .unwrap();
        // Add a second recording so we exercise the right-shift path.
        let id2 = c
            .add_new_active_recording(
                0,
                100,
                0,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                1,
                2,
                "x",
                "y",
                "z",
            )
            .unwrap();
        update_channel(&mut c, id, "much longer original channel").unwrap();
        let d = c.recording_descriptor(id).unwrap();
        assert_eq!(d.original_channel, "much longer original channel");
        // The second recording should still be reachable.
        let d2 = c.recording_descriptor(id2).unwrap();
        assert_eq!(d2.original_channel, "y");
    }

    #[test]
    fn update_with_shorter_length_succeeds() {
        let dir = tempdir().unwrap();
        let mut c = Catalog::open(
            dir.path(),
            crate::catalog::DEFAULT_CAPACITY,
            Box::new(SystemEpochClock),
            None,
            0,
        )
        .unwrap();
        let id = c
            .add_new_active_recording(
                0,
                100,
                0,
                64 * 1024 * 1024,
                64 * 1024,
                1408,
                1,
                2,
                "stripped",
                "much-longer-original-channel-string",
                "src",
            )
            .unwrap();
        update_channel(&mut c, id, "short").unwrap();
        let d = c.recording_descriptor(id).unwrap();
        assert_eq!(d.original_channel, "short");
    }
}
