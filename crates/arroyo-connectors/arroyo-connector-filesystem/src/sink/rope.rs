//! Buffers for file data that never copy it after it is first written.
//!
//! [`ByteRope`] is a sequence of immutable, reference-counted chunks. Splitting it, cloning it,
//! and turning it into a [`PutPayload`] for upload all share the chunks instead of copying them.
//!
//! [`ChunkedBuffer`] is the [`Write`] target that the format writers serialize into. It fills
//! chunks of bounded capacity and seals them into a rope. Unlike a growing `BytesMut`, it never
//! moves data that has been written, and a snapshot of its contents (which is what a checkpoint
//! stores) is just a list of references to its chunks.

use bytes::{Bytes, BytesMut};
use object_store::PutPayload;
use std::collections::VecDeque;
use std::io::Write;
use std::mem;

/// Capacity of a [`ChunkedBuffer`]'s first chunk. Each later chunk doubles the capacity, up to
/// [`MAX_CHUNK_BYTES`], so that buffers for small files stay small.
const MIN_CHUNK_BYTES: usize = 64 * 1024;
const MAX_CHUNK_BYTES: usize = 1024 * 1024;

/// An immutable sequence of bytes stored as a list of shared chunks
#[derive(Debug, Clone, Default)]
pub struct ByteRope {
    // invariant: no chunk is empty
    chunks: VecDeque<Bytes>,
    len: usize,
}

impl ByteRope {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn push(&mut self, chunk: Bytes) {
        if !chunk.is_empty() {
            self.len += chunk.len();
            self.chunks.push_back(chunk);
        }
    }

    pub fn append(&mut self, other: ByteRope) {
        self.len += other.len;
        self.chunks.extend(other.chunks);
    }

    pub fn chunks(&self) -> impl Iterator<Item = &Bytes> {
        self.chunks.iter()
    }

    /// Removes and returns the first `at` bytes, leaving the rest in `self`. The two ropes share
    /// the chunk that straddles `at`.
    ///
    /// Panics if `at > self.len()`.
    pub fn split_to(&mut self, at: usize) -> ByteRope {
        assert!(
            at <= self.len,
            "split_to out of bounds: {at} > {}",
            self.len
        );

        let mut head = ByteRope::new();
        while head.len < at {
            let mut chunk = self
                .chunks
                .pop_front()
                .expect("rope length is the sum of its chunk lengths");
            let remaining = at - head.len;
            if chunk.len() > remaining {
                head.push(chunk.split_to(remaining));
                self.chunks.push_front(chunk);
            } else {
                head.push(chunk);
            }
        }
        self.len -= at;
        head
    }

    /// Splits the rope into consecutive pieces of `part_size` bytes; the last piece holds the
    /// remainder, and may be smaller. An empty rope produces no pieces.
    pub fn split_into_parts(mut self, part_size: usize) -> Vec<ByteRope> {
        assert!(part_size > 0, "part size must be positive");
        let mut parts = Vec::with_capacity(self.len.div_ceil(part_size));
        while self.len > part_size {
            parts.push(self.split_to(part_size));
        }
        if !self.is_empty() {
            parts.push(self);
        }
        parts
    }

    /// Returns the contents as one contiguous buffer. This only copies if there is more than
    /// one chunk.
    pub fn to_bytes(&self) -> Bytes {
        match self.chunks.len() {
            0 => Bytes::new(),
            1 => self.chunks[0].clone(),
            _ => {
                let mut buf = BytesMut::with_capacity(self.len);
                for chunk in &self.chunks {
                    buf.extend_from_slice(chunk);
                }
                buf.freeze()
            }
        }
    }
}

impl From<Bytes> for ByteRope {
    fn from(chunk: Bytes) -> Self {
        let mut rope = ByteRope::new();
        rope.push(chunk);
        rope
    }
}

impl From<Vec<u8>> for ByteRope {
    fn from(data: Vec<u8>) -> Self {
        Bytes::from(data).into()
    }
}

impl FromIterator<Bytes> for ByteRope {
    fn from_iter<T: IntoIterator<Item = Bytes>>(iter: T) -> Self {
        let mut rope = ByteRope::new();
        for chunk in iter {
            rope.push(chunk);
        }
        rope
    }
}

impl IntoIterator for ByteRope {
    type Item = Bytes;
    type IntoIter = std::collections::vec_deque::IntoIter<Bytes>;

    fn into_iter(self) -> Self::IntoIter {
        self.chunks.into_iter()
    }
}

impl From<ByteRope> for PutPayload {
    fn from(rope: ByteRope) -> Self {
        rope.chunks.into_iter().collect()
    }
}

/// An append-only buffer that writes into chunks of bounded capacity and seals them into a
/// [`ByteRope`]. Each byte written is copied exactly once, into a chunk; after that, reading the
/// buffer (via [`Self::snapshot`]) or removing data from its front (via [`Self::split_to`] or
/// [`Self::take`]) shares the chunks.
#[derive(Debug)]
pub struct ChunkedBuffer {
    sealed: ByteRope,
    /// The chunk currently being written to; its spare capacity is used before a new chunk is
    /// allocated
    active: BytesMut,
    next_chunk_capacity: usize,
}

impl Default for ChunkedBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl ChunkedBuffer {
    pub fn new() -> Self {
        Self {
            sealed: ByteRope::new(),
            active: BytesMut::new(),
            next_chunk_capacity: MIN_CHUNK_BYTES,
        }
    }

    pub fn len(&self) -> usize {
        self.sealed.len() + self.active.len()
    }

    pub fn extend_from_slice(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let spare = self.active.capacity() - self.active.len();
            if spare == 0 {
                self.seal();
                // a write bigger than a chunk gets a chunk of its own size, so it isn't split
                // across chunks for no reason
                self.active = BytesMut::with_capacity(self.next_chunk_capacity.max(data.len()));
                self.next_chunk_capacity = (self.next_chunk_capacity * 2).min(MAX_CHUNK_BYTES);
                continue;
            }

            let n = spare.min(data.len());
            // fits in the spare capacity, so this never reallocates
            self.active.extend_from_slice(&data[..n]);
            data = &data[n..];
        }
    }

    /// Moves the data in the active chunk into the sealed rope. The active chunk keeps its spare
    /// capacity (sharing the allocation with the sealed data), so later writes still use it.
    fn seal(&mut self) {
        if !self.active.is_empty() {
            self.sealed.push(self.active.split().freeze());
        }
    }

    /// Removes and returns the first `at` bytes.
    ///
    /// Panics if `at > self.len()`.
    pub fn split_to(&mut self, at: usize) -> ByteRope {
        if at > self.sealed.len() {
            self.seal();
        }
        self.sealed.split_to(at)
    }

    /// Returns the current contents, without removing them.
    pub fn snapshot(&mut self) -> ByteRope {
        self.seal();
        self.sealed.clone()
    }

    /// Removes and returns all of the contents.
    pub fn take(&mut self) -> ByteRope {
        self.seal();
        mem::take(&mut self.sealed)
    }
}

impl Write for ChunkedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    fn rope_of(chunks: &[&[u8]]) -> ByteRope {
        chunks.iter().map(|c| Bytes::copy_from_slice(c)).collect()
    }

    #[test]
    fn split_to_across_chunks() {
        let mut rope = rope_of(&[b"abc", b"", b"defg", b"h"]);
        assert_eq!(rope.len(), 8);
        assert_eq!(rope.chunks().count(), 3, "empty chunks are dropped");

        let head = rope.split_to(5);
        assert_eq!(head.to_bytes(), &b"abcde"[..]);
        assert_eq!(rope.to_bytes(), &b"fgh"[..]);
        assert_eq!(rope.len(), 3);

        assert!(rope.split_to(0).is_empty());
        assert_eq!(rope.split_to(3).to_bytes(), &b"fgh"[..]);
        assert!(rope.is_empty());
        assert_eq!(rope.chunks().count(), 0);
    }

    #[test]
    fn split_into_parts() {
        let rope = rope_of(&[&[0, 1], &[2, 3, 4, 5, 6], &[7, 8, 9]]);
        let parts: Vec<_> = rope
            .split_into_parts(3)
            .into_iter()
            .map(|p| p.to_bytes())
            .collect();
        assert_eq!(parts, vec![&[0, 1, 2][..], &[3, 4, 5], &[6, 7, 8], &[9]]);

        let parts = rope_of(&[&[0, 1, 2, 3, 4, 5]]).split_into_parts(3);
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[1].to_bytes(), &[3, 4, 5][..]);

        assert_eq!(rope_of(&[&[1, 2]]).split_into_parts(10).len(), 1);
        assert!(ByteRope::new().split_into_parts(10).is_empty());
    }

    #[test]
    fn chunked_buffer_round_trips_writes_of_any_size() {
        let input = data(5 * MAX_CHUNK_BYTES + 12345);
        let mut buf = ChunkedBuffer::new();
        // a mix of small writes and writes bigger than a chunk
        let mut written = 0;
        for size in [1, 7, MIN_CHUNK_BYTES - 3, 100, 2 * MAX_CHUNK_BYTES, 3]
            .into_iter()
            .cycle()
        {
            let end = (written + size).min(input.len());
            buf.write_all(&input[written..end]).unwrap();
            written = end;
            if written == input.len() {
                break;
            }
        }

        assert_eq!(buf.len(), input.len());
        let rope = buf.take();
        assert_eq!(buf.len(), 0);
        assert_eq!(rope.to_bytes(), input);
        assert!(
            rope.chunks().count() > 1,
            "data should be spread across chunks"
        );
    }

    #[test]
    fn chunked_buffer_snapshot_split_and_take() {
        let input = data(300_000);
        let mut buf = ChunkedBuffer::new();
        buf.write_all(&input[..1000]).unwrap();

        // a snapshot doesn't remove data, and later writes continue in the same allocation
        let snapshot = buf.snapshot();
        assert_eq!(snapshot.to_bytes(), &input[..1000]);
        assert_eq!(buf.len(), 1000);
        buf.write_all(&input[1000..]).unwrap();
        assert_eq!(
            snapshot.len(),
            1000,
            "snapshot is unaffected by later writes"
        );

        // split from the front, including data still in the active chunk
        let head = buf.split_to(200_000);
        assert_eq!(head.to_bytes(), &input[..200_000]);
        assert_eq!(buf.len(), 100_000);

        let rest = buf.take();
        assert_eq!(rest.to_bytes(), &input[200_000..]);
        assert_eq!(buf.len(), 0);
        assert!(buf.snapshot().is_empty());

        // still usable after take
        buf.write_all(b"more").unwrap();
        assert_eq!(buf.take().to_bytes(), &b"more"[..]);
    }
}
