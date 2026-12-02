//! `TextDecoder` for UTF-8, as the WHATWG Encoding Standard defines it (https://encoding.spec.whatwg.org/).
//!
//! Each invalid or truncated sequence becomes one U+FFFD by the standard's error rules (one per "maximal subpart"),
//! and `decode(bytes, true)` holds back the bytes of a character that later bytes may still complete: a valid lead
//! byte and the valid continuation bytes after it. Only the UTF-8 decoder exists, and only in replacement mode; the
//! ported code creates no other.
//!
//! Node's `TextDecoder` with BOM handling (`ignoreBOM: false`, the default) differs from the standard when the
//! first decoded text of a stream comes from bytes held back by an earlier call: it drops a U+FEFF that starts in
//! the same call (bytes `E2 82` then `AC EF BB BF` give "€" in Node, "€\u{feff}" by the standard). This decoder
//! follows the standard. Upstream code that relies on exact results creates its decoders with `ignoreBOM: true`
//! (packages/durable/src/env/decode.ts says why).

/// U+FFFD, what the decoder emits for each invalid or truncated sequence.
const REPLACEMENT: char = '\u{fffd}';

/// The options of `new TextDecoder("utf-8", options)`; `fatal` is always false.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TextDecoderOptions {
    /// Keep a byte-order mark at the start of a stream as U+FEFF instead of dropping it.
    pub ignore_bom: bool,
}

/// A UTF-8 `TextDecoder`. `decode(bytes, { stream: true })` is `decode(bytes, true)`, and `decode()` is
/// `decode(&[], false)`.
#[derive(Debug, Clone, Default)]
pub struct TextDecoder {
    ignore_bom: bool,
    /// The standard's "BOM seen" flag: the stream's first code point was decoded.
    bom_seen: bool,
    /// The standard's "do not flush" flag: the last call streamed, so this one continues its stream.
    do_not_flush: bool,
    utf8: Utf8Decoder,
}

impl TextDecoder {
    /// `new TextDecoder("utf-8", options)`; `TextDecoder::default()` is `new TextDecoder()`.
    pub fn new(options: TextDecoderOptions) -> Self {
        Self {
            ignore_bom: options.ignore_bom,
            ..Self::default()
        }
    }

    /// Text for `bytes`. With `stream`, an incomplete character at the end is held back for the next call; without
    /// it, the input ends here: a held back sequence becomes U+FFFD, and the next call starts a new stream.
    pub fn decode(&mut self, bytes: &[u8], stream: bool) -> String {
        if !self.do_not_flush {
            self.utf8 = Utf8Decoder::default();
            self.bom_seen = false;
        }
        self.do_not_flush = stream;
        let mut text = String::with_capacity(bytes.len());
        self.utf8.decode(bytes, &mut text);
        if !stream {
            self.utf8.end(&mut text);
        }
        if !self.ignore_bom && !self.bom_seen && !text.is_empty() {
            self.bom_seen = true;
            if text.starts_with('\u{feff}') {
                text.drain(..'\u{feff}'.len_utf8());
            }
        }
        text
    }
}

/// The standard's UTF-8 decoder state.
#[derive(Debug, Clone)]
struct Utf8Decoder {
    code_point: u32,
    bytes_seen: u8,
    bytes_needed: u8,
    lower_boundary: u8,
    upper_boundary: u8,
}

impl Default for Utf8Decoder {
    fn default() -> Self {
        Self {
            code_point: 0,
            bytes_seen: 0,
            bytes_needed: 0,
            lower_boundary: 0x80,
            upper_boundary: 0xbf,
        }
    }
}

impl Utf8Decoder {
    fn decode(&mut self, bytes: &[u8], text: &mut String) {
        let mut index = 0;
        while index < bytes.len() {
            if self.bytes_needed == 0 {
                // Between characters, copy the longest valid prefix at once.
                let rest = &bytes[index..];
                let valid_up_to = match std::str::from_utf8(rest) {
                    Ok(_) => rest.len(),
                    Err(error) => error.valid_up_to(),
                };
                // The prefix up to `valid_up_to` is valid UTF-8 by definition.
                text.push_str(std::str::from_utf8(&rest[..valid_up_to]).unwrap_or_default());
                index += valid_up_to;
                if index == bytes.len() {
                    break;
                }
            }
            if self.step(bytes[index], text) {
                index += 1;
            }
        }
    }

    /// The end of the queue: a sequence still waiting for bytes is an error.
    fn end(&mut self, text: &mut String) {
        if self.bytes_needed != 0 {
            *self = Self::default();
            text.push(REPLACEMENT);
        }
    }

    /// The UTF-8 decoder's handler for one byte. Returns false when the byte must be processed again because it
    /// ended an invalid sequence without belonging to it.
    fn step(&mut self, byte: u8, text: &mut String) -> bool {
        if self.bytes_needed == 0 {
            match byte {
                0x00..=0x7f => text.push(char::from(byte)),
                0xc2..=0xdf => {
                    self.bytes_needed = 1;
                    self.code_point = u32::from(byte & 0x1f);
                }
                0xe0..=0xef => {
                    if byte == 0xe0 {
                        self.lower_boundary = 0xa0;
                    }
                    if byte == 0xed {
                        self.upper_boundary = 0x9f;
                    }
                    self.bytes_needed = 2;
                    self.code_point = u32::from(byte & 0x0f);
                }
                0xf0..=0xf4 => {
                    if byte == 0xf0 {
                        self.lower_boundary = 0x90;
                    }
                    if byte == 0xf4 {
                        self.upper_boundary = 0x8f;
                    }
                    self.bytes_needed = 3;
                    self.code_point = u32::from(byte & 0x07);
                }
                _ => text.push(REPLACEMENT),
            }
            return true;
        }
        if byte < self.lower_boundary || byte > self.upper_boundary {
            *self = Self::default();
            text.push(REPLACEMENT);
            return false;
        }
        self.lower_boundary = 0x80;
        self.upper_boundary = 0xbf;
        self.code_point = (self.code_point << 6) | u32::from(byte & 0x3f);
        self.bytes_seen += 1;
        if self.bytes_seen == self.bytes_needed {
            // The boundaries above admit only scalar values: no surrogates, nothing past U+10FFFF.
            text.push(char::from_u32(self.code_point).unwrap_or(REPLACEMENT));
            *self = Self::default();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde::Deserialize;

    use super::*;

    /// One run recorded from Node's `TextDecoder` by `data/record_text_decoder.mjs`.
    #[derive(Deserialize)]
    struct Recorded {
        #[serde(rename = "ignoreBOM")]
        ignore_bom: bool,
        /// Hex bytes of each `decode(chunk, { stream: true })`; a final `decode()` follows.
        chunks: Vec<String>,
        outputs: Vec<String>,
    }

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
            .collect()
    }

    fn run(options: TextDecoderOptions, chunks: &[&[u8]]) -> Vec<String> {
        let mut decoder = TextDecoder::new(options);
        let mut outputs: Vec<String> = chunks
            .iter()
            .map(|chunk| decoder.decode(chunk, true))
            .collect();
        outputs.push(decoder.decode(&[], false));
        outputs
    }

    #[test]
    fn matches_recorded_node_text_decoder_at_every_split() {
        let recorded: Vec<Recorded> =
            serde_json::from_str(include_str!("../data/text_decoder.json")).expect("recording");
        assert!(recorded.len() > 1000);
        for case in &recorded {
            let chunks: Vec<Vec<u8>> = case.chunks.iter().map(|chunk| hex(chunk)).collect();
            let chunks: Vec<&[u8]> = chunks.iter().map(Vec::as_slice).collect();
            let options = TextDecoderOptions {
                ignore_bom: case.ignore_bom,
            };
            assert_eq!(
                run(options, &chunks),
                case.outputs,
                "ignoreBOM {} chunks {:?}",
                case.ignore_bom,
                case.chunks
            );
        }
    }

    #[test]
    fn holds_back_a_lone_lead_byte_of_every_length() {
        let options = TextDecoderOptions { ignore_bom: true };
        for character in ["\u{e9}", "\u{905}", "\u{1f600}"] {
            let bytes = character.as_bytes();
            assert_eq!(
                run(options, &[&bytes[..1], &bytes[1..]]),
                ["", character, ""]
            );
        }
        let mut decoder = TextDecoder::new(options);
        assert_eq!(decoder.decode(&[0xe2, 0x82], true), "");
        assert_eq!(decoder.decode(&[0xac], true), "\u{20ac}");
        assert_eq!(decoder.decode(&[0xe2], true), "");
        assert_eq!(decoder.decode(&[], false), "\u{fffd}");
    }

    #[test]
    fn replaces_maximal_subparts() {
        let bytes = [0x61, 0xf0, 0x9f, 0x62, 0xed, 0xa0, 0x80, 0xff, 0xe2, 0x82];
        assert_eq!(
            TextDecoder::default().decode(&bytes, false),
            String::from_utf8_lossy(&bytes)
        );
    }

    #[test]
    fn drops_a_byte_order_mark_only_at_the_start_of_each_stream() {
        let bom: &[u8] = &[0xef, 0xbb, 0xbf];
        let mut decoder = TextDecoder::default();
        assert_eq!(decoder.decode(&[0xef, 0xbb], true), "");
        assert_eq!(decoder.decode(&[0xbf, 0x61], true), "a");
        assert_eq!(decoder.decode(bom, false), "\u{feff}");
        // A decode without `stream` ended that stream, so the next one starts with its own mark.
        assert_eq!(decoder.decode(bom, false), "");
        let mut ignoring = TextDecoder::new(TextDecoderOptions { ignore_bom: true });
        assert_eq!(ignoring.decode(bom, false), "\u{feff}");
    }

    #[test]
    fn keeps_a_byte_order_mark_after_the_first_character_as_the_standard_does() {
        // Node drops this U+FEFF; the standard keeps it, as the first code point of the stream is the euro sign.
        assert_eq!(
            run(
                TextDecoderOptions::default(),
                &[&[0xe2, 0x82], &[0xac, 0xef, 0xbb, 0xbf]]
            ),
            ["", "\u{20ac}\u{feff}", ""]
        );
    }
}
