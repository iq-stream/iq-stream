//! Gzip for event streams (`Content-Encoding: gzip`), without a compressor per subscriber. Every
//! subscriber served on a thread shares its compressor: before each write, the compressor is reset
//! and given the last bytes that subscriber was sent, so the write can refer back to them and
//! carry only what is new. A subscriber's writes, end to end, are one gzip stream (RFC 1952).

use std::cell::RefCell;
use std::pin::Pin;
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use flate2::{Compress, Compression, Crc, FlushCompress};
use http_body::{Body, Frame};

use crate::stream::SubscriberBody;

/// Deflate, with no file name, no time and no system.
const HEADER: [u8; 10] = [0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff];
/// The empty block that ends a deflate stream.
const LAST_BLOCK: [u8; 2] = [0x03, 0x00];
/// How much of what a subscriber was sent a write may refer back to. A frame mostly repeats the
/// one before it, so a kilobyte finds nearly all there is to find, and costs the compressor little
/// to take in before every write.
const REMEMBERED: usize = 1024;

thread_local! {
    /// This thread's compressor, and the buffer it writes to.
    static DEFLATE: RefCell<(Compress, Vec<u8>)> =
        RefCell::new((Compress::new(Compression::fast(), false), Vec::new()));
}

/// A subscriber's events, gzipped for a client that accepts it.
pub(super) struct Events {
    body: SubscriberBody,
    gzip: Option<Gzip>,
}

impl Events {
    pub(super) fn new(body: SubscriberBody, gzipped: bool) -> Self {
        Self {
            body,
            gzip: gzipped.then(Gzip::default),
        }
    }
}

impl Body for Events {
    type Data = Bytes;
    type Error = <SubscriberBody as Body>::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        let frame = ready!(Pin::new(&mut this.body).poll_frame(cx));
        let Some(gzip) = &mut this.gzip else {
            return Poll::Ready(frame);
        };
        Poll::Ready(match frame {
            Some(frame) => Some(frame.map(|frame| frame.map_data(|chunk| gzip.write(&chunk)))),
            // The events ended: so does the gzip stream, once.
            None => this.gzip.take().map(|gzip| Ok(Frame::data(gzip.end()))),
        })
    }
}

/// One subscriber's gzip stream.
#[derive(Default)]
struct Gzip {
    /// The last bytes sent, [`REMEMBERED`] at most.
    recent: Vec<u8>,
    /// The checksum and the length of everything sent, which end the stream.
    checksum: Crc,
}

impl Gzip {
    /// The next bytes of the stream: `chunk` compressed, whole, so that the client can read it as
    /// soon as it arrives.
    fn write(&mut self, chunk: &[u8]) -> Bytes {
        let compressed = DEFLATE.with_borrow_mut(|(deflate, out)| {
            out.clear();
            let nothing_sent = self.recent.is_empty();
            if nothing_sent {
                out.extend_from_slice(&HEADER);
            }
            deflate.reset();
            deflate
                .set_dictionary(&self.recent)
                .expect("a compressor just reset takes a dictionary");
            let mut rest = chunk;
            loop {
                // Room first: deflate has written a whole flush only once it leaves some.
                out.reserve(rest.len() + 64);
                let taken = deflate.total_in();
                deflate
                    .compress_vec(rest, out, FlushCompress::Sync)
                    .expect("deflate takes any bytes");
                rest = &rest[(deflate.total_in() - taken) as usize..];
                if out.len() < out.capacity() {
                    break Bytes::copy_from_slice(out);
                }
            }
        });
        self.checksum.update(chunk);
        self.remember(chunk);
        compressed
    }

    /// Keeps the end of what was sent, for the next write to refer back to.
    fn remember(&mut self, chunk: &[u8]) {
        let kept = REMEMBERED
            .saturating_sub(chunk.len())
            .min(self.recent.len());
        self.recent.drain(..self.recent.len() - kept);
        self.recent
            .extend_from_slice(&chunk[chunk.len().saturating_sub(REMEMBERED)..]);
    }

    /// The end of the stream: a last, empty block, then the checksum and the length of
    /// everything sent.
    fn end(self) -> Bytes {
        let checksum = self.checksum.sum().to_le_bytes();
        let length = self.checksum.amount().to_le_bytes();
        Bytes::from([&LAST_BLOCK[..], &checksum, &length].concat())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};

    use flate2::{read, write};

    use super::*;

    fn token(id: usize) -> Vec<u8> {
        let event =
            r#"{"type":"TEXT_MESSAGE_CONTENT","messageId":"0b6f1c2e-4e1b-4c7a","delta":" a"}"#;
        format!("id: {id}\ndata: {event}\n\n").into_bytes()
    }

    /// Bytes no compressor can shrink.
    fn noise(len: usize) -> Vec<u8> {
        let mut state = 0x9e37_79b9_u32;
        let next = || {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state as u8
        };
        std::iter::repeat_with(next).take(len).collect()
    }

    /// What a gzip reader gets from a whole stream, having checked its checksum and length.
    fn gunzip(stream: &[u8]) -> Vec<u8> {
        let mut text = Vec::new();
        read::GzDecoder::new(stream).read_to_end(&mut text).unwrap();
        text
    }

    #[test]
    fn writes_put_end_to_end_are_one_gzip_stream() {
        // Shorter and longer than what a write may refer back to, and more than the buffer holds.
        let chunks = [
            b"retry: 2000\n\n".to_vec(),
            token(1),
            token(2),
            (3..60).flat_map(token).collect(),
            token(60),
            noise(200_000),
            token(61),
            b": ping\n\n".to_vec(),
            token(62),
        ];
        let mut gzip = Gzip::default();
        let mut stream = Vec::new();
        for chunk in &chunks {
            stream.extend_from_slice(&gzip.write(chunk));
        }
        stream.extend_from_slice(&gzip.end());
        assert_eq!(gunzip(&stream), chunks.concat());
    }

    #[test]
    fn a_write_can_be_read_before_the_next_one_comes() {
        let mut gzip = Gzip::default();
        let mut reader = write::GzDecoder::new(Vec::new());
        let mut sent = Vec::new();
        for id in 1..=50 {
            reader.write_all(&gzip.write(&token(id))).unwrap();
            reader.flush().unwrap();
            sent.extend_from_slice(&token(id));
            assert_eq!(reader.get_ref(), &sent, "after frame {id}");
        }
    }

    #[test]
    fn a_frame_like_the_ones_before_it_costs_a_fraction_of_its_size() {
        let mut gzip = Gzip::default();
        gzip.write(&token(1));
        let (plain, compressed): (usize, usize) = (2..=200)
            .map(|id| (token(id).len(), gzip.write(&token(id)).len()))
            .fold((0, 0), |sum, sizes| (sum.0 + sizes.0, sum.1 + sizes.1));
        assert!(
            compressed * 5 < plain,
            "{compressed} bytes for {plain} of frames"
        );
    }

    #[test]
    fn subscribers_sharing_a_thread_do_not_mix_their_streams() {
        let (mut one, mut other) = (Gzip::default(), Gzip::default());
        let (mut first, mut second) = (Vec::new(), Vec::new());
        for id in 1..=20 {
            first.extend_from_slice(&one.write(&token(id)));
            second.extend_from_slice(&other.write(&noise(id * 50)));
        }
        first.extend_from_slice(&one.end());
        second.extend_from_slice(&other.end());
        assert_eq!(gunzip(&first), (1..=20).flat_map(token).collect::<Vec<_>>());
        assert_eq!(
            gunzip(&second),
            (1..=20).flat_map(|id| noise(id * 50)).collect::<Vec<_>>()
        );
    }
}
