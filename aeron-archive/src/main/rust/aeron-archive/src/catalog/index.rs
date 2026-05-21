//! `CatalogIndex` — maps recording id to its descriptor offset in the
//! catalog file. Direct port of `io.aeron.archive.CatalogIndex`.
//!
//! Layout: a flat `Vec<i64>` of `[recordingId, offset, recordingId, offset, ...]`.
//! Insertions must be monotonically increasing in `recordingId`.

use crate::error::{ArchiveError, ArchiveResult};

const DEFAULT_INDEX_SIZE: usize = 10;

/// Sentinel for "not found" / "absent". Matches `CatalogIndex.NULL_VALUE`.
pub const NULL_VALUE: i64 = -1;

#[derive(Debug)]
pub struct CatalogIndex {
    index: Vec<i64>,
    count: usize,
}

impl Default for CatalogIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl CatalogIndex {
    pub fn new() -> Self {
        Self {
            index: vec![0i64; DEFAULT_INDEX_SIZE * 2],
            count: 0,
        }
    }

    /// Add a mapping. `recording_id` must be strictly greater than the last
    /// one added.
    pub fn add(
        &mut self,
        recording_id: i64,
        recording_descriptor_offset: i64,
    ) -> ArchiveResult<()> {
        ensure_positive("recordingId", recording_id)?;
        ensure_positive("recordingDescriptorOffset", recording_descriptor_offset)?;

        let next_position = self.count * 2;
        if next_position > 0 && recording_id <= self.index[next_position - 2] {
            return Err(ArchiveError::NonMonotonicRecordingId {
                recording_id,
                last: self.index[next_position - 2],
            });
        }

        if next_position == self.index.len() {
            self.expand();
        }

        self.index[next_position] = recording_id;
        self.index[next_position + 1] = recording_descriptor_offset;
        self.count += 1;
        Ok(())
    }

    /// Remove a recording id from the index. Returns the offset that was
    /// associated with it, or `NULL_VALUE` if not found.
    pub fn remove(&mut self, recording_id: i64) -> ArchiveResult<i64> {
        ensure_positive("recordingId", recording_id)?;
        let last = self.last_position();
        let pos = find(&self.index, recording_id, last);
        if pos < 0 {
            return Ok(NULL_VALUE);
        }
        let pos = pos as usize;
        let offset = self.index[pos + 1];
        self.count -= 1;
        // Shift left
        let mut i = pos;
        while (i as isize) < last {
            self.index[i] = self.index[i + 2];
            self.index[i + 1] = self.index[i + 3];
            i += 2;
        }
        // Reset last
        self.index[last as usize] = 0;
        self.index[last as usize + 1] = 0;
        Ok(offset)
    }

    /// Look up the offset for a recording id.
    pub fn recording_offset(&self, recording_id: i64) -> ArchiveResult<i64> {
        ensure_positive("recordingId", recording_id)?;
        let last = self.last_position();
        let pos = find(&self.index, recording_id, last);
        if pos < 0 {
            return Ok(NULL_VALUE);
        }
        Ok(self.index[pos as usize + 1])
    }

    pub fn size(&self) -> usize {
        self.count
    }

    /// Position of the last entry (`-2` if empty). Matches Java semantics.
    pub fn last_position(&self) -> isize {
        (self.count as isize) * 2 - 2
    }

    /// Direct access to the underlying array (used by `Catalog::find_last`).
    pub fn index(&self) -> &[i64] {
        &self.index
    }

    /// Direct mutable access (used internally by `Catalog::replace_recording`
    /// to fix up offsets after shifting frames during a replace).
    #[allow(dead_code)]
    pub(crate) fn index_mut(&mut self) -> &mut [i64] {
        &mut self.index
    }

    fn expand(&mut self) {
        let length = self.index.len();
        let entries = length / 2;
        let new_length = (entries + entries / 2) * 2;
        self.index.resize(new_length, 0);
    }
}

fn ensure_positive(name: &'static str, value: i64) -> ArchiveResult<()> {
    if value < 0 {
        Err(ArchiveError::NegativeValue { name, value })
    } else {
        Ok(())
    }
}

/// Interpolation search returning the position of `recordingId` in `index`
/// or `-1` if not found. Mirrors the Java implementation.
pub fn find(index: &[i64], recording_id: i64, last_position: isize) -> isize {
    if last_position > 0
        && recording_id >= index[0]
        && recording_id <= index[last_position as usize]
    {
        let span = index[last_position as usize] - index[0];
        let mut position = if span == 0 {
            0
        } else {
            (((recording_id - index[0]) as i128 * last_position as i128) / span as i128) as isize
        };
        if position & 1 != 0 {
            position += 1;
        }

        if position < 0 {
            position = 0;
        }
        if position > last_position {
            position = last_position;
        }

        if recording_id == index[position as usize] {
            return position;
        } else if recording_id > index[position as usize] {
            let mut i = position + 2;
            while i <= last_position {
                let id = index[i as usize];
                if recording_id == id {
                    return i;
                } else if id > recording_id {
                    break;
                }
                i += 2;
            }
        } else {
            let mut i = position - 2;
            while i >= 0 {
                let id = index[i as usize];
                if recording_id == id {
                    return i;
                } else if id < recording_id {
                    break;
                }
                i -= 2;
            }
        }
    } else if last_position == 0 && recording_id == index[0] {
        return 0;
    }
    -1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn add_lookup_remove() {
        let mut idx = CatalogIndex::new();
        idx.add(1, 100).unwrap();
        idx.add(2, 200).unwrap();
        idx.add(7, 700).unwrap();
        assert_eq!(idx.size(), 3);
        assert_eq!(idx.recording_offset(1).unwrap(), 100);
        assert_eq!(idx.recording_offset(2).unwrap(), 200);
        assert_eq!(idx.recording_offset(7).unwrap(), 700);
        assert_eq!(idx.recording_offset(3).unwrap(), NULL_VALUE);

        let removed = idx.remove(2).unwrap();
        assert_eq!(removed, 200);
        assert_eq!(idx.size(), 2);
        assert_eq!(idx.recording_offset(2).unwrap(), NULL_VALUE);
        assert_eq!(idx.recording_offset(7).unwrap(), 700);
    }

    #[test]
    fn rejects_non_monotonic() {
        let mut idx = CatalogIndex::new();
        idx.add(2, 100).unwrap();
        let err = idx.add(1, 200).unwrap_err();
        assert!(matches!(err, ArchiveError::NonMonotonicRecordingId { .. }));
        let err = idx.add(2, 200).unwrap_err();
        assert!(matches!(err, ArchiveError::NonMonotonicRecordingId { .. }));
    }

    #[test]
    fn rejects_negative_values() {
        let mut idx = CatalogIndex::new();
        assert!(idx.add(-1, 100).is_err());
        assert!(idx.add(1, -1).is_err());
    }

    #[test]
    fn expands_on_overflow() {
        let mut idx = CatalogIndex::new();
        for i in 0..100 {
            idx.add(i, i * 1024).unwrap();
        }
        assert_eq!(idx.size(), 100);
        for i in 0..100 {
            assert_eq!(idx.recording_offset(i).unwrap(), i * 1024);
        }
    }

    #[test]
    fn find_returns_minus_one_for_missing() {
        let mut idx = CatalogIndex::new();
        idx.add(10, 100).unwrap();
        idx.add(20, 200).unwrap();
        assert_eq!(idx.recording_offset(15).unwrap(), NULL_VALUE);
        assert_eq!(idx.recording_offset(5).unwrap(), NULL_VALUE);
        assert_eq!(idx.recording_offset(25).unwrap(), NULL_VALUE);
    }

    #[test]
    fn last_position_empty_is_negative() {
        let idx = CatalogIndex::new();
        assert_eq!(idx.last_position(), -2);
    }
}
