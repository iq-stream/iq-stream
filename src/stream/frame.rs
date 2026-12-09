//! The lines of a publish body, NDJSON: `{"data":"…"}` or `{"event":"…","data":"…"}` frames,
//! which the server relays without reading them, `{"close":"end"}` or `{"close":"fail"}`, which
//! ends the stream, and empty lines, which are keepalives (see docs/transport-protocol.md).

use std::borrow::Cow;
use std::ops::ControlFlow;

use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
pub enum Line<'a> {
    Empty,
    /// A frame: its SSE event name (`message` when the line has none) and its data.
    Frame {
        event: Cow<'a, str>,
        data: Cow<'a, str>,
    },
    /// A close line: `true` when the stream finished, `false` when it failed.
    Close(bool),
    Invalid,
}

#[derive(Deserialize)]
struct Raw<'a> {
    #[serde(borrow)]
    event: Option<Cow<'a, str>>,
    #[serde(borrow)]
    data: Option<Cow<'a, str>>,
    #[serde(borrow)]
    close: Option<Cow<'a, str>>,
}

/// Parses one line, its line break removed. Bytes that are not UTF-8 become U+FFFD, and so does
/// half of an escaped emoji (`"\ud83d"`, which a backend writes when it cuts its text in the
/// middle of one): one bad character never fails a stream.
pub fn parse_line(line: &[u8]) -> Line<'_> {
    if line.is_empty() {
        return Line::Empty;
    }
    match std::str::from_utf8(line) {
        Ok(text) => parse_repairing(text),
        Err(_) => owned(parse_repairing(&String::from_utf8_lossy(line))),
    }
}

fn parse_repairing(text: &str) -> Line<'_> {
    match parse(text) {
        Line::Invalid if text.contains("\\u") => owned(parse(&repair_surrogates(text))),
        parsed => parsed,
    }
}

fn owned(line: Line<'_>) -> Line<'static> {
    match line {
        Line::Frame { event, data } => Line::Frame {
            event: Cow::Owned(event.into_owned()),
            data: Cow::Owned(data.into_owned()),
        },
        Line::Close(end) => Line::Close(end),
        Line::Empty => Line::Empty,
        Line::Invalid => Line::Invalid,
    }
}

/// Rewrites each `\uD800`-`\uDFFF` escape that is not half of a high-low pair as U+FFFD. An escape
/// counts only after an even number of backslashes: in `\\ud83d` the backslash is the escaped one.
fn repair_surrogates(text: &str) -> String {
    let unit = |at: usize| {
        text.get(at..at + 4)
            .and_then(|hex| u16::from_str_radix(hex, 16).ok())
    };
    let bytes = text.as_bytes();
    let (mut out, mut i, mut copied) = (String::with_capacity(text.len()), 0, 0);
    while i < bytes.len() {
        if bytes[i] != b'\\' {
            i += 1;
            continue;
        }
        match (bytes.get(i + 1), unit(i + 2)) {
            (Some(b'u'), Some(0xD800..=0xDBFF))
                if text.get(i + 6..i + 8) == Some("\\u")
                    && unit(i + 8).is_some_and(|low| (0xDC00..=0xDFFF).contains(&low)) =>
            {
                i += 12;
            }
            (Some(b'u'), Some(0xD800..=0xDFFF)) => {
                out.push_str(&text[copied..i]);
                out.push('\u{FFFD}');
                i += 6;
                copied = i;
            }
            _ => i += 2,
        }
    }
    out.push_str(&text[copied..]);
    out
}

fn parse(text: &str) -> Line<'_> {
    let Ok(raw) = serde_json::from_str::<Raw>(text) else {
        return Line::Invalid;
    };
    match (raw.close, raw.data) {
        (Some(close), None) if close == "end" || close == "fail" => Line::Close(close == "end"),
        (None, Some(data)) => match raw.event {
            None => Line::Frame {
                event: Cow::Borrowed("message"),
                data,
            },
            Some(event) if is_event_name(&event) => Line::Frame { event, data },
            Some(_) => Line::Invalid,
        },
        _ => Line::Invalid,
    }
}

/// `^[A-Za-z0-9_.-]{1,64}$`: no colon, so a frame can never pass for the server's own `iq:` events.
fn is_event_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// Splits a body into lines as it arrives, refusing a line longer than `max_bytes` even before its
/// newline arrives. The LF, and the CR of a CRLF, do not count.
pub struct LineSplitter {
    max_bytes: usize,
    partial: Vec<u8>,
    overflow: bool,
}

impl LineSplitter {
    pub fn new(max_bytes: usize) -> Self {
        Self {
            max_bytes,
            partial: Vec::new(),
            overflow: false,
        }
    }

    /// Whether a line went past the limit: splitting stopped there for good.
    pub fn overflowed(&self) -> bool {
        self.overflow
    }

    /// Calls `on_line` for each line `chunk` completes, until it breaks or a line overflows. A
    /// line the chunk leaves incomplete waits for the next one.
    pub fn feed<B>(
        &mut self,
        chunk: &[u8],
        mut on_line: impl FnMut(&[u8]) -> ControlFlow<B>,
    ) -> ControlFlow<B> {
        if self.overflow {
            return ControlFlow::Continue(());
        }
        let mut start = 0;
        for newline in memchr::memchr_iter(b'\n', chunk) {
            let segment = &chunk[start..newline];
            start = newline + 1;
            // The usual case, a whole line inside the chunk, is read in place.
            let line = if self.partial.is_empty() {
                strip_cr(segment)
            } else {
                self.partial.extend_from_slice(segment);
                strip_cr(&self.partial)
            };
            if line.len() > self.max_bytes {
                self.overflow = true;
                return ControlFlow::Continue(());
            }
            let flow = on_line(line);
            self.partial.clear();
            flow?;
        }
        self.partial.extend_from_slice(&chunk[start..]);
        // One byte past the limit is allowed only while it may be the CR of a CRLF.
        let (len, max) = (self.partial.len(), self.max_bytes.saturating_add(1));
        if len > max || (len == max && self.partial[len - 1] != b'\r') {
            self.overflow = true;
        }
        ControlFlow::Continue(())
    }
}

fn strip_cr(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r").unwrap_or(line)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(event: &str, data: &str) -> Line<'static> {
        Line::Frame {
            event: Cow::Owned(event.into()),
            data: Cow::Owned(data.into()),
        }
    }

    #[test]
    fn parses_lines() {
        assert_eq!(parse_line(b""), Line::Empty);
        assert_eq!(parse_line(br#"{"data":"hi"}"#), frame("message", "hi"));
        assert_eq!(
            parse_line(br#"{"event":"token","data":"a\"b","x":1}"#),
            frame("token", "a\"b")
        );
        assert_eq!(
            parse_line(b"{\"data\":\"a\xffb\"}"),
            frame("message", "a\u{FFFD}b")
        );
        assert_eq!(
            parse_line(br#"{"data":"a\ud83d"}"#),
            frame("message", "a\u{FFFD}")
        );
        assert_eq!(
            parse_line(br#"{"data":"\ud83d\ude00\\ud83d"}"#),
            frame("message", "\u{1F600}\\ud83d")
        );
        assert_eq!(parse_line(br#"{"close":"end"}"#), Line::Close(true));
        assert_eq!(parse_line(br#"{"close":"fail"}"#), Line::Close(false));
        for invalid in [
            &br#"{"close":"end","data":"x"}"#[..],
            br#"{"close":"later"}"#,
            br#"{"event":"iq:end","data":"x"}"#,
            br#"{"data":1}"#,
            br#"{}"#,
            br#"[1]"#,
            b" ",
        ] {
            assert_eq!(
                parse_line(invalid),
                Line::Invalid,
                "{}",
                String::from_utf8_lossy(invalid)
            );
        }
    }

    fn lines(splitter: &mut LineSplitter, chunk: &[u8]) -> Vec<String> {
        let mut out = Vec::new();
        let _ = splitter.feed::<()>(chunk, |line| {
            out.push(String::from_utf8_lossy(line).into_owned());
            ControlFlow::Continue(())
        });
        out
    }

    #[test]
    fn splits_lines_across_chunks() {
        let mut s = LineSplitter::new(100);
        assert_eq!(lines(&mut s, b"a\nb\r\nc"), ["a", "b"]);
        assert_eq!(lines(&mut s, b"d\n\n"), ["cd", ""]);
        assert_eq!(lines(&mut s, b"tail"), Vec::<String>::new());
        assert_eq!(lines(&mut s, b"\n"), ["tail"]);
    }

    #[test]
    fn enforces_the_limit() {
        let mut s = LineSplitter::new(3);
        assert_eq!(lines(&mut s, b"abc\r"), Vec::<String>::new());
        assert_eq!(lines(&mut s, b"\n"), ["abc"]);
        assert_eq!(lines(&mut s, b"ab"), Vec::<String>::new());
        assert_eq!(lines(&mut s, b"cd"), Vec::<String>::new());
        assert!(s.overflowed());
        assert_eq!(lines(&mut s, b"\nok\n"), Vec::<String>::new());
        let mut unlimited = LineSplitter::new(usize::MAX);
        assert_eq!(lines(&mut unlimited, b"{\"data\":"), Vec::<String>::new());
        assert!(!unlimited.overflowed());
    }
}
