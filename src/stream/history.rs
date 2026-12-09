//! One stream's event history: each frame stored once, as the SSE bytes subscribers receive,
//! packed into shared arenas; ids are positions, so a resume is a slice. See "The event history"
//! in docs/architecture.md.

use bytes::{Bytes, BytesMut};

use super::sse;

/// The first arena of a stream: a short answer fits in it.
const MIN_ARENA: usize = 4 * 1024;
/// Arenas double up to this size.
const MAX_ARENA: usize = 64 * 1024;
/// A frame larger than this that does not fit the arena gets an allocation of its own, so an
/// abandoned arena wastes at most this much.
const OWN_ALLOCATION: usize = MAX_ARENA / 8;

/// What a stored frame costs beyond its bytes: its view in the index, twice over since the index
/// grows by doubling (64 bytes).
pub const SLOT_BYTES: u64 = 2 * std::mem::size_of::<Bytes>() as u64;

#[derive(Default)]
pub struct EventHistory {
    /// Frame `n` (1-based id) is `frames[n - 1]`. Empty once the frames are dropped.
    frames: Vec<Bytes>,
    /// Where the next frames are written: the spare capacity of the current arena.
    arena: BytesMut,
    /// The capacity of the next arena.
    next_arena: usize,
    /// What the frames held cost in memory, as [`EventHistory::cost`] counts it.
    bytes: u64,
    /// How many frames the stream received, which is also the id of the last one.
    last_id: u64,
    /// The bytes of every frame ever appended, dropped ones included.
    written: u64,
}

impl EventHistory {
    pub fn new() -> Self {
        Self {
            next_arena: MIN_ARENA,
            ..Self::default()
        }
    }

    pub fn last_id(&self) -> u64 {
        self.last_id
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn written(&self) -> u64 {
        self.written
    }

    /// What the next frame, of `encoded_len` SSE bytes, costs: its slot, and the allocation it
    /// needs when it does not fit the arena, a whole new arena included.
    pub fn cost(&self, encoded_len: usize) -> u64 {
        self.allocation(encoded_len) as u64 + SLOT_BYTES
    }

    /// The bytes the next frame allocates: none when it fits the arena, its own when it is larger
    /// than [`OWN_ALLOCATION`], else the next arena.
    fn allocation(&self, encoded_len: usize) -> usize {
        if self.arena.capacity() - self.arena.len() >= encoded_len {
            0
        } else if encoded_len > OWN_ALLOCATION {
            encoded_len
        } else {
            self.next_arena.max(encoded_len)
        }
    }

    /// The length the next frame will have once encoded, to check limits before appending it.
    pub fn next_len(&self, event: &str, data: &str) -> usize {
        sse::frame_len(self.last_id + 1, event, data)
    }

    /// Appends the next frame, `encoded_len` being [`EventHistory::next_len`] for it.
    pub fn push(&mut self, event: &str, data: &str, encoded_len: usize) {
        let allocation = self.allocation(encoded_len);
        self.bytes += allocation as u64 + SLOT_BYTES;
        self.last_id += 1;
        let frame = if allocation == 0 {
            write(&mut self.arena, self.last_id, event, data)
        } else if encoded_len > OWN_ALLOCATION {
            write(
                &mut BytesMut::with_capacity(allocation),
                self.last_id,
                event,
                data,
            )
        } else {
            // The old arena is freed once its last frame is.
            self.arena = BytesMut::with_capacity(allocation);
            self.next_arena = (self.next_arena * 2).min(MAX_ARENA);
            write(&mut self.arena, self.last_id, event, data)
        };
        debug_assert_eq!(frame.len(), encoded_len);
        self.written += encoded_len as u64;
        self.frames.push(frame);
    }

    /// The frames after `cursor`, the number of frames a reader has: `since(0)` is every frame,
    /// `since(last_id)` none.
    pub fn since(&self, cursor: u64) -> &[Bytes] {
        let from = (cursor as usize).min(self.frames.len());
        &self.frames[from..]
    }

    /// The bytes of the frames after `cursor`, counted up to `limit` at most.
    pub fn pending_bytes(&self, cursor: u64, limit: usize) -> usize {
        let mut total = 0;
        for frame in self.since(cursor) {
            total += frame.len();
            if total >= limit {
                break;
            }
        }
        total
    }

    /// Drops the frames and their arenas, keeping the last id. Returns what they cost.
    pub fn clear(&mut self) -> u64 {
        let freed = self.bytes;
        self.frames = Vec::new();
        self.arena = BytesMut::new();
        self.bytes = 0;
        freed
    }
}

/// Writes a frame into `arena`'s spare capacity and returns it as a frozen view: the arena keeps
/// the rest of its capacity for the next frame, and is never copied or reallocated.
fn write(arena: &mut BytesMut, id: u64, event: &str, data: &str) -> Bytes {
    sse::write_frame(arena, id, event, data);
    arena.split().freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn append(history: &mut EventHistory, event: &str, data: &str) -> Bytes {
        let len = history.next_len(event, data);
        history.push(event, data, len);
        history.since(history.last_id() - 1)[0].clone()
    }

    #[test]
    fn ids_are_positions() {
        let mut h = EventHistory::new();
        for i in 1..=1000u64 {
            let frame = append(&mut h, "token", &format!("t{i}"));
            assert_eq!(frame, sse::frame(i, "token", &format!("t{i}")));
        }
        assert_eq!(h.last_id(), 1000);
        assert_eq!(h.since(0).len(), 1000);
        assert_eq!(h.since(997).len(), 3);
        assert_eq!(h.since(997)[0], sse::frame(998, "token", "t998"));
        assert!(h.since(1000).is_empty());
        assert!(h.since(5000).is_empty());
    }

    #[test]
    fn frames_share_arenas() {
        let mut h = EventHistory::new();
        let a = append(&mut h, "message", "a");
        let b = append(&mut h, "message", "b");
        // Back to back in one allocation.
        assert_eq!(a.as_ptr() as usize + a.len(), b.as_ptr() as usize);
        // A large frame gets an allocation of its own, and the arena takes the next small one.
        let big = "x".repeat(200_000);
        let frame = append(&mut h, "message", &big);
        assert_eq!(frame, sse::frame(3, "message", &big));
        let c = append(&mut h, "message", "c");
        assert_eq!(&c[..], b"id: 4\ndata: c\n\n");
        assert_eq!(b.as_ptr() as usize + b.len(), c.as_ptr() as usize);
    }

    #[test]
    fn counts_each_allocation_when_it_is_made_and_clears() {
        let mut h = EventHistory::new();
        // The first frame opens the first arena, the next ones fit in it.
        assert_eq!(
            h.cost(h.next_len("message", "hello")),
            MIN_ARENA as u64 + SLOT_BYTES
        );
        append(&mut h, "message", "hello");
        assert_eq!(h.cost(h.next_len("message", "again")), SLOT_BYTES);
        append(&mut h, "message", "again");
        let big = "x".repeat(20_000);
        let len = h.next_len("message", &big);
        assert_eq!(h.cost(len), len as u64 + SLOT_BYTES);
        append(&mut h, "message", &big);
        // A small frame that does not fit any more opens the next arena, twice as large.
        let rest = "y".repeat(MIN_ARENA);
        assert_eq!(
            h.cost(h.next_len("message", &rest)),
            2 * MIN_ARENA as u64 + SLOT_BYTES
        );
        append(&mut h, "message", &rest);
        let total = (MIN_ARENA + len + 2 * MIN_ARENA) as u64 + 4 * SLOT_BYTES;
        assert_eq!(h.bytes(), total);
        assert_eq!(h.clear(), total);
        assert_eq!(h.bytes(), 0);
        assert_eq!(h.last_id(), 4);
        assert!(h.since(0).is_empty());
    }

    #[test]
    fn frames_outlive_the_history() {
        let mut h = EventHistory::new();
        let frame = append(&mut h, "message", "kept");
        h.clear();
        drop(h);
        assert_eq!(&frame[..], b"id: 1\ndata: kept\n\n");
    }
}
