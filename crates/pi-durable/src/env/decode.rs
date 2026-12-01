//! Port of packages/durable/src/env/decode.ts at upstream 0b251093e.
//!
//! Decoding that matches `new TextDecoder().decode(bytes)` of the whole input when the input arrives in pieces. Node's
//! streaming decoder with BOM handling can drop a U+FEFF that follows a chunk boundary, not only a leading byte-order
//! mark, so these decoders turn BOM handling off and drop a leading mark themselves.
//!
//! Deviations from upstream:
//! - JavaScript's `TextDecoder` is a global. Rust has none, so [`TextDecoder`] here is the WHATWG UTF-8 decoder with
//!   `ignoreBOM: true`, the only configuration upstream creates: each invalid or truncated sequence becomes one U+FFFD
//!   by the standard's "maximal subpart" rule, and nothing is dropped.
//! - `decode(bytes, { stream: true })` is `decode(bytes, true)`, and `decode()` is `decode(&[], false)`.

/// U+FFFD, what the decoder emits for each invalid or truncated sequence.
const REPLACEMENT: char = '\u{fffd}';

/// The WHATWG UTF-8 decoder, as `new TextDecoder("utf-8", { ignoreBOM: true })`.
#[derive(Debug, Clone)]
pub struct TextDecoder {
    code_point: u32,
    bytes_seen: u8,
    bytes_needed: u8,
    lower_boundary: u8,
    upper_boundary: u8,
}

impl Default for TextDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl TextDecoder {
    pub fn new() -> Self {
        Self {
            code_point: 0,
            bytes_seen: 0,
            bytes_needed: 0,
            lower_boundary: 0x80,
            upper_boundary: 0xbf,
        }
    }

    /// Text for `bytes`. With `stream`, an incomplete character at the end is held back for the next call; without
    /// it, the input ends here, a held back sequence becomes U+FFFD and the decoder starts over.
    pub fn decode(&mut self, bytes: &[u8], stream: bool) -> String {
        let mut text = String::with_capacity(bytes.len());
        let mut index = 0;
        while index < bytes.len() {
            if self.bytes_needed == 0 {
                // Between characters, copy the longest valid prefix at once.
                let rest = &bytes[index..];
                let valid = match std::str::from_utf8(rest) {
                    Ok(valid) => valid,
                    Err(error) => {
                        // The prefix up to `valid_up_to` is valid UTF-8 by definition.
                        std::str::from_utf8(&rest[..error.valid_up_to()]).unwrap_or_default()
                    }
                };
                text.push_str(valid);
                index += valid.len();
                if index == bytes.len() {
                    break;
                }
            }
            if self.step(bytes[index], &mut text) {
                index += 1;
            }
        }
        if !stream && self.bytes_needed != 0 {
            self.reset();
            text.push(REPLACEMENT);
        }
        text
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
            self.reset();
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
            self.reset();
        }
        true
    }

    fn reset(&mut self) {
        *self = Self::new();
    }
}

/// A streaming decoder for a byte range; callers that start at the beginning of a file skip a leading mark themselves.
pub fn range_decoder() -> TextDecoder {
    TextDecoder::new()
}

/// Whether decoding the whole input drops its first three bytes as a byte-order mark.
pub fn starts_with_bom(first_bytes: &[u8]) -> bool {
    first_bytes.starts_with(&[0xef, 0xbb, 0xbf])
}

/// Decodes one stream chunk by chunk exactly like decoding all of it at once.
#[derive(Debug, Clone, Default)]
pub struct StreamDecoder {
    decoder: TextDecoder,
    started: bool,
}

impl StreamDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Text for `bytes`, holding back an incomplete character; without `bytes`, the end of the stream.
    pub fn decode(&mut self, bytes: Option<&[u8]>) -> String {
        let text = match bytes {
            None => self.decoder.decode(&[], false),
            Some(bytes) => self.decoder.decode(bytes, true),
        };
        if self.started || text.is_empty() {
            return text;
        }
        self.started = true;
        // U+FEFF encodes only as EF BB BF, so a leading U+FEFF is exactly a byte-order mark at the stream's start.
        match text.strip_prefix('\u{feff}') {
            Some(rest) => rest.to_owned(),
            None => text,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn replaces_maximal_subparts_like_whatwg() {
        let bytes = [0x61, 0xf0, 0x9f, 0x62, 0xed, 0xa0, 0x80, 0xff, 0xe2, 0x82];
        assert_eq!(
            TextDecoder::new().decode(&bytes, false),
            String::from_utf8_lossy(&bytes)
        );
    }

    #[test]
    fn holds_back_a_split_character_while_streaming() {
        let mut decoder = range_decoder();
        assert_eq!(decoder.decode(&[0xe2, 0x82], true), "");
        assert_eq!(decoder.decode(&[0xac], true), "\u{20ac}");
        assert_eq!(decoder.decode(&[0xe2], true), "");
        assert_eq!(decoder.decode(&[], false), "\u{fffd}");
    }
}
