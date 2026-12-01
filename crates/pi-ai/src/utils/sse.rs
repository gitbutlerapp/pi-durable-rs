//! Port of packages/ai/src/utils/sse.ts at upstream 0b251093e.
//!
//! Deviation: `TextDecoder` with `{ stream: true }` is [`SseDecoder`]'s own UTF-8 decoding. It keeps an incomplete
//! sequence at the end of a chunk for the next one and replaces invalid bytes with U+FFFD, one per maximal invalid
//! subpart, as the WHATWG decoder does. With the default `ignoreBOM: false`, the decoder drops a U+FEFF that is the
//! first character of the stream, and the stream starts again after `end`, as a `decode()` without `stream` resets
//! the decoder. Lines are scanned in bytes: CR, LF and `:` are ASCII, so byte offsets find the
//! same lines as upstream's UTF-16 offsets.

use serde::{Deserialize, Serialize};

/// One server-sent event: its `event` field, its `data` lines joined by "\n", and its raw lines for diagnostics.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerSentEvent {
    pub event: Option<String>,
    pub data: String,
    pub raw: Vec<String>,
}

/// Decodes server-sent events from a UTF-8 byte stream. Lines end with LF, CRLF or CR, and a blank line ends an
/// event. Only new text is scanned, and an incomplete line is read once when it ends, so a large event arriving in
/// many chunks costs time linear in its size.
#[derive(Clone, Debug, Default)]
pub struct SseDecoder {
    /// Bytes of an incomplete UTF-8 sequence at the end of the last chunk.
    pending_bytes: Vec<u8>,
    /// The decoder's "do not flush" flag: the last decode streamed, so the next one continues the same stream.
    do_not_flush: bool,
    /// The decoder's "BOM seen" flag: the first character of the stream was decoded, so a later U+FEFF is text.
    bom_seen: bool,
    /// The incomplete last line.
    pending_line: String,
    /// The last text ended with CR, so a leading LF of the next text completes that CRLF.
    skip_leading_lf: bool,
    event: Option<String>,
    data: Vec<String>,
    raw: Vec<String>,
}

impl SseDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Takes the next bytes and returns the events they complete.
    pub fn push(&mut self, bytes: &[u8]) -> Vec<ServerSentEvent> {
        let text = self.decode_utf8(bytes, true);
        self.decode_text(&text)
    }

    /// Ends the stream and returns the remaining events, including a last one the stream ended without a blank line.
    pub fn end(&mut self) -> Vec<ServerSentEvent> {
        let text = self.decode_utf8(&[], false);
        let mut events = self.decode_text(&text);
        if !self.pending_line.is_empty() {
            let line = std::mem::take(&mut self.pending_line);
            self.decode_line(&line);
        }
        self.pending_line.clear();
        self.skip_leading_lf = false;
        let last = self.flush();
        if let Some(last) = last {
            events.push(last);
        }
        events
    }

    /// `TextDecoder.decode(bytes, { stream })`: the text of the complete sequences, keeping an incomplete one at the
    /// end for the next call while streaming.
    fn decode_utf8(&mut self, bytes: &[u8], stream: bool) -> String {
        if !self.do_not_flush {
            self.pending_bytes.clear();
            self.bom_seen = false;
        }
        self.do_not_flush = stream;
        let mut input = std::mem::take(&mut self.pending_bytes);
        input.extend_from_slice(bytes);
        let mut text = String::with_capacity(input.len());
        let mut rest = input.as_slice();
        loop {
            match std::str::from_utf8(rest) {
                Ok(valid) => {
                    text.push_str(valid);
                    break;
                }
                Err(error) => {
                    let (valid, after) = rest.split_at(error.valid_up_to());
                    // The prefix was just checked to be valid UTF-8.
                    text.push_str(std::str::from_utf8(valid).unwrap_or_default());
                    match error.error_len() {
                        Some(len) => {
                            text.push(char::REPLACEMENT_CHARACTER);
                            rest = &after[len..];
                        }
                        None if stream => {
                            self.pending_bytes = after.to_vec();
                            break;
                        }
                        None => {
                            text.push(char::REPLACEMENT_CHARACTER);
                            break;
                        }
                    }
                }
            }
        }
        if !self.bom_seen && !text.is_empty() {
            self.bom_seen = true;
            if text.starts_with('\u{feff}') {
                text.drain(..'\u{feff}'.len_utf8());
            }
        }
        text
    }

    fn decode_text(&mut self, text: &str) -> Vec<ServerSentEvent> {
        let mut events = Vec::new();
        let bytes = text.as_bytes();
        let mut start = if self.skip_leading_lf && text.starts_with('\n') {
            1
        } else {
            0
        };
        if !text.is_empty() {
            self.skip_leading_lf = false;
        }
        let mut i = start;
        while i < bytes.len() {
            let char = bytes[i];
            if char != b'\r' && char != b'\n' {
                i += 1;
                continue;
            }
            let line = format!("{}{}", self.pending_line, &text[start..i]);
            if let Some(event) = self.decode_line(&line) {
                events.push(event);
            }
            self.pending_line.clear();
            if char == b'\r' {
                if i + 1 == bytes.len() {
                    self.skip_leading_lf = true;
                } else if bytes[i + 1] == b'\n' {
                    i += 1;
                }
            }
            start = i + 1;
            i += 1;
        }
        self.pending_line.push_str(&text[start.min(text.len())..]);
        events
    }

    fn decode_line(&mut self, line: &str) -> Option<ServerSentEvent> {
        if line.is_empty() {
            return self.flush();
        }
        self.raw.push(line.to_owned());
        if line.starts_with(':') {
            return None;
        }
        let (field, mut value) = match line.find(':') {
            None => (line, ""),
            Some(colon) => (&line[..colon], &line[colon + 1..]),
        };
        if let Some(stripped) = value.strip_prefix(' ') {
            value = stripped;
        }
        if field == "event" {
            self.event = Some(value.to_owned());
        } else if field == "data" {
            self.data.push(value.to_owned());
        }
        None
    }

    fn flush(&mut self) -> Option<ServerSentEvent> {
        // `!this.event`: no event field, or an empty one.
        if self.event.as_deref().is_none_or(str::is_empty) && self.data.is_empty() {
            self.event = None;
            self.raw.clear();
            return None;
        }
        let event = ServerSentEvent {
            event: self.event.take(),
            data: self.data.join("\n"),
            raw: std::mem::take(&mut self.raw),
        };
        self.data.clear();
        Some(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replaces_invalid_bytes_and_keeps_split_sequences() {
        let mut decoder = SseDecoder::new();
        let bytes = "data: é\n\n".as_bytes();
        assert!(decoder.push(&bytes[..7]).is_empty());
        assert_eq!(decoder.push(&bytes[7..])[0].data, "é");
        let events = decoder.push(b"data: \xff\n\n");
        assert_eq!(events[0].data, "\u{fffd}");
    }

    #[test]
    fn drops_a_byte_order_mark_only_at_the_start_of_the_stream() {
        let mut decoder = SseDecoder::new();
        assert!(decoder.push(b"\xef").is_empty());
        let events = decoder.push(b"\xbb\xbfevent: a\n\n");
        assert_eq!(
            events[0].event.as_deref(),
            Some("a"),
            "a BOM split across chunks is dropped"
        );
        let mut decoder = SseDecoder::new();
        let events = decoder.push(b"\xef\xbb\xbfevent: a\ndata: \xef\xbb\xbf1\n\n");
        assert_eq!(events[0].event.as_deref(), Some("a"));
        assert_eq!(events[0].data, "\u{feff}1");
        let events = decoder.push(b"\xef\xbb\xbfdata: 2\n\n");
        assert!(
            events.is_empty(),
            "a BOM after the start is text: {events:?}"
        );
        assert!(decoder.end().is_empty());
        let events = decoder.push(b"\xef\xbb\xbfdata: 3\n\n");
        assert_eq!(events[0].data, "3");
    }
}
