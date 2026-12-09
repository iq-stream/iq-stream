//! Server-Sent Events as subscribers receive them: the publisher's frames, and the transport's
//! retry field, heartbeats and `iq:…` control events, a name no frame can have since a frame's
//! event name has no colon (see docs/transport-protocol.md).

use bytes::{BufMut, Bytes, BytesMut};

use super::Ending;

/// The heartbeat, a comment `EventSource` ignores.
pub const PING: &[u8] = b": ping\n\n";

/// The id of every terminal control event. A subscriber that received one reconnects with it,
/// and gets `204`, the signal for `EventSource` to stop.
pub const CLOSED_ID: &str = "closed";

/// The event name `EventSource` gives a frame without one: such a frame carries no `event:` line.
pub const DEFAULT_EVENT: &str = "message";

/// `retry: <ms>`, the first thing every subscriber receives.
pub fn retry_field(ms: u64) -> Bytes {
    Bytes::from(format!("retry: {ms}\n\n"))
}

/// The exact length of a frame once encoded by [`write_frame`].
pub fn frame_len(id: u64, event: &str, data: &str) -> usize {
    let mut len = b"id: ".len() + decimal_len(id) + 1;
    if event != DEFAULT_EVENT {
        len += b"event: ".len() + event.len() + 1;
    }
    // One `data: ` line per line of `data`: a CR, an LF or a CRLF ends a line, and is not sent.
    let bytes = data.as_bytes();
    let mut lines = 1;
    let mut breaks = 0;
    let mut skip_lf_at = usize::MAX;
    for at in memchr::memchr2_iter(b'\r', b'\n', bytes) {
        if at == skip_lf_at {
            breaks += 1;
            continue;
        }
        lines += 1;
        breaks += 1;
        if bytes[at] == b'\r' && bytes.get(at + 1) == Some(&b'\n') {
            skip_lf_at = at + 1;
        }
    }
    len + lines * b"data: \n".len() + (bytes.len() - breaks) + 1
}

/// Writes a frame: `id:`, then `event:` unless it is the default, then one `data:` line per line
/// of `data`, which the browser joins back together with LF, then the blank line that ends it.
/// SSE cannot carry a CR, so CR, LF and CRLF all arrive as LF.
pub fn write_frame(out: &mut BytesMut, id: u64, event: &str, data: &str) {
    out.put_slice(b"id: ");
    put_decimal(out, id);
    out.put_u8(b'\n');
    if event != DEFAULT_EVENT {
        out.put_slice(b"event: ");
        out.put_slice(event.as_bytes());
        out.put_u8(b'\n');
    }
    let bytes = data.as_bytes();
    let mut start = 0;
    let mut skip_lf_at = usize::MAX;
    for at in memchr::memchr2_iter(b'\r', b'\n', bytes) {
        if at == skip_lf_at {
            start = at + 1;
            continue;
        }
        out.put_slice(b"data: ");
        out.put_slice(&bytes[start..at]);
        out.put_u8(b'\n');
        if bytes[at] == b'\r' && bytes.get(at + 1) == Some(&b'\n') {
            skip_lf_at = at + 1;
        }
        start = at + 1;
    }
    out.put_slice(b"data: ");
    out.put_slice(&bytes[start..]);
    out.put_slice(b"\n\n");
}

/// A frame encoded on its own.
#[cfg(test)]
pub fn frame(id: u64, event: &str, data: &str) -> Bytes {
    let mut out = BytesMut::with_capacity(frame_len(id, event, data));
    write_frame(&mut out, id, event, data);
    out.freeze()
}

/// The terminal event of a closed stream: `iq:end`, or `iq:fail` with its reason.
pub fn terminal(ending: &Ending) -> Bytes {
    match ending.reason {
        None => control("iq:end", &format!("{{\"lastEventId\":{}}}", ending.last_id)),
        Some(reason) => control(
            "iq:fail",
            &format!(
                "{{\"reason\":\"{}\",\"lastEventId\":{}}}",
                reason.as_str(),
                ending.last_id
            ),
        ),
    }
}

/// `iq:gone`: the stream is over, and frames the subscriber has not received no longer exist.
/// `None` for a stream the server has no record of.
pub fn gone(ending: Option<&Ending>) -> Bytes {
    let data = match ending {
        None => "{\"outcome\":\"unknown\"}".to_string(),
        Some(Ending {
            reason: None,
            last_id,
        }) => format!("{{\"outcome\":\"end\",\"lastEventId\":{last_id}}}"),
        Some(Ending {
            reason: Some(reason),
            last_id,
        }) => {
            format!(
                "{{\"outcome\":\"fail\",\"reason\":\"{}\",\"lastEventId\":{last_id}}}",
                reason.as_str()
            )
        }
    };
    control("iq:gone", &data)
}

fn control(event: &str, data: &str) -> Bytes {
    Bytes::from(format!("id: {CLOSED_ID}\nevent: {event}\ndata: {data}\n\n"))
}

fn decimal_len(mut n: u64) -> usize {
    let mut len = 1;
    while n >= 10 {
        n /= 10;
        len += 1;
    }
    len
}

fn put_decimal(out: &mut BytesMut, mut n: u64) {
    let mut digits = [0u8; 20];
    let mut at = digits.len();
    loop {
        at -= 1;
        digits[at] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.put_slice(&digits[at..]);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::Reason;

    fn encoded(id: u64, event: &str, data: &str) -> String {
        let bytes = frame(id, event, data);
        assert_eq!(
            bytes.len(),
            frame_len(id, event, data),
            "frame_len of {data:?}"
        );
        String::from_utf8(bytes.to_vec()).unwrap()
    }

    #[test]
    fn encodes_frames() {
        assert_eq!(encoded(1, "message", "Hello"), "id: 1\ndata: Hello\n\n");
        assert_eq!(
            encoded(42, "token", "Hi"),
            "id: 42\nevent: token\ndata: Hi\n\n"
        );
        assert_eq!(encoded(7, "message", ""), "id: 7\ndata: \n\n");
        assert_eq!(
            encoded(10, "message", "a\nb"),
            "id: 10\ndata: a\ndata: b\n\n"
        );
        assert_eq!(
            encoded(10, "message", "a\r\nb\rc\n"),
            "id: 10\ndata: a\ndata: b\ndata: c\ndata: \n\n"
        );
        assert_eq!(
            encoded(3, "message", "\r\n\r\n"),
            "id: 3\ndata: \ndata: \ndata: \n\n"
        );
        assert_eq!(
            encoded(3, "message", "\n\r"),
            "id: 3\ndata: \ndata: \ndata: \n\n"
        );
        assert_eq!(
            encoded(u64::MAX, "x", "é"),
            format!("id: {}\nevent: x\ndata: é\n\n", u64::MAX)
        );
    }

    #[test]
    fn encodes_control_events() {
        let end = Ending {
            reason: None,
            last_id: 42,
        };
        let fail = Ending {
            reason: Some(Reason::MaxDuration),
            last_id: 3,
        };
        assert_eq!(
            &terminal(&end)[..],
            b"id: closed\nevent: iq:end\ndata: {\"lastEventId\":42}\n\n"
        );
        assert_eq!(
            &terminal(&fail)[..],
            b"id: closed\nevent: iq:fail\ndata: {\"reason\":\"max_duration\",\"lastEventId\":3}\n\n"
        );
        assert_eq!(
            &gone(None)[..],
            b"id: closed\nevent: iq:gone\ndata: {\"outcome\":\"unknown\"}\n\n"
        );
        assert_eq!(
            &gone(Some(&end))[..],
            b"id: closed\nevent: iq:gone\ndata: {\"outcome\":\"end\",\"lastEventId\":42}\n\n"
        );
        assert_eq!(
            &gone(Some(&fail))[..],
            b"id: closed\nevent: iq:gone\ndata: {\"outcome\":\"fail\",\"reason\":\"max_duration\",\"lastEventId\":3}\n\n"
        );
    }
}
