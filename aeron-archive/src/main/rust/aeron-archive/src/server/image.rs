//! Image-block source — abstraction over Aeron's `Image::block_poll`.
//!
//! In production `Image::block_poll(handler, block_length_limit)` invokes
//! `handler.on_block(termBuffer, termOffset, length, sessionId, termId)` for
//! each contiguous block of frames. We model that here as a trait + closure.

/// Callback shape matching `BlockHandler::onBlock` from Java.
pub type BlockHandlerFn<'a> = &'a mut dyn FnMut(&[u8], usize, usize, i32, i32);

/// Trait abstraction over Aeron's `Image`.
pub trait ImageBlockSource {
    /// Try to consume one block. Returns the number of bytes consumed (0
    /// means nothing to consume right now).
    fn block_poll(&mut self, block_length_limit: usize, handler: BlockHandlerFn<'_>) -> usize;

    /// Position at which this image started.
    fn join_position(&self) -> i64;

    /// Aeron `Image::position()` — current consumed position.
    fn position(&self) -> i64;

    /// Term length, in bytes.
    fn term_buffer_length(&self) -> i32;

    /// Whether the image is closed (publisher gone, etc.).
    fn is_closed(&self) -> bool;

    /// Whether the publication has ended (`Image.isEndOfStream()`).
    fn is_end_of_stream(&self) -> bool;

    fn session_id(&self) -> i32;
}

/// In-memory `ImageBlockSource` for tests. Supplies a queue of pre-built
/// blocks that are handed out one at a time.
pub struct MockImage {
    join_position: i64,
    position: i64,
    term_length: i32,
    session_id: i32,
    blocks: std::collections::VecDeque<Vec<u8>>,
    closed: bool,
    end_of_stream: bool,
}

impl MockImage {
    pub fn new(join_position: i64, term_length: i32, session_id: i32) -> Self {
        Self {
            join_position,
            position: join_position,
            term_length,
            session_id,
            blocks: std::collections::VecDeque::new(),
            closed: false,
            end_of_stream: false,
        }
    }

    pub fn push_block(&mut self, block: Vec<u8>) {
        self.blocks.push_back(block);
    }

    pub fn close(&mut self) {
        self.closed = true;
    }

    pub fn end_of_stream(&mut self) {
        self.end_of_stream = true;
    }

    pub fn pending_block_count(&self) -> usize {
        self.blocks.len()
    }
}

impl ImageBlockSource for MockImage {
    fn block_poll(&mut self, _block_length_limit: usize, handler: BlockHandlerFn<'_>) -> usize {
        if let Some(block) = self.blocks.pop_front() {
            let len = block.len();
            handler(&block, 0, len, self.session_id, 0);
            self.position += len as i64;
            len
        } else {
            0
        }
    }

    fn join_position(&self) -> i64 {
        self.join_position
    }

    fn position(&self) -> i64 {
        self.position
    }

    fn term_buffer_length(&self) -> i32 {
        self.term_length
    }

    fn is_closed(&self) -> bool {
        self.closed
    }

    fn is_end_of_stream(&self) -> bool {
        self.end_of_stream
    }

    fn session_id(&self) -> i32 {
        self.session_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mock_image_emits_blocks_in_order() {
        let mut img = MockImage::new(0, 64 * 1024, 7);
        img.push_block(vec![1, 2, 3]);
        img.push_block(vec![4, 5]);
        let mut received: Vec<Vec<u8>> = vec![];
        let n = img.block_poll(1024, &mut |buf, off, len, sid, _tid| {
            assert_eq!(off, 0);
            assert_eq!(sid, 7);
            received.push(buf[..len].to_vec());
        });
        assert_eq!(n, 3);
        assert_eq!(img.position(), 3);
        let n = img.block_poll(1024, &mut |buf, off, len, _, _| {
            received.push(buf[off..off + len].to_vec());
        });
        assert_eq!(n, 2);
        assert_eq!(img.position(), 5);
        assert_eq!(received, vec![vec![1, 2, 3], vec![4, 5]]);
    }

    #[test]
    fn empty_image_returns_zero() {
        let mut img = MockImage::new(0, 1024, 0);
        let n = img.block_poll(1024, &mut |_, _, _, _, _| {});
        assert_eq!(n, 0);
    }
}
