//! Port of packages/durable/src/env/decode.ts at upstream 0b251093e.
//!
//! Decoding that matches `new TextDecoder().decode(bytes)` of the whole input when the input arrives in pieces. Node's
//! streaming decoder with BOM handling can drop a U+FEFF that follows a chunk boundary, not only a leading byte-order
//! mark, so these decoders turn BOM handling off and drop a leading mark themselves.
//!
//! Deviation from upstream: JavaScript's `TextDecoder` is a global. Rust has none, so [`TextDecoder`] is
//! `pi_js::TextDecoder`, a port of Node's UTF-8 decoder; upstream creates it only with `ignoreBOM: true`.

pub use pi_js::TextDecoder;
use pi_js::TextDecoderOptions;

/// A streaming decoder for a byte range; callers that start at the beginning of a file skip a leading mark themselves.
pub fn range_decoder() -> TextDecoder {
    TextDecoder::new(TextDecoderOptions { ignore_bom: true })
}

/// Whether decoding the whole input drops its first three bytes as a byte-order mark.
pub fn starts_with_bom(first_bytes: &[u8]) -> bool {
    first_bytes.starts_with(&[0xef, 0xbb, 0xbf])
}

/// Decodes one stream chunk by chunk exactly like decoding all of it at once.
#[derive(Debug, Clone)]
pub struct StreamDecoder {
    decoder: TextDecoder,
    started: bool,
}

impl Default for StreamDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamDecoder {
    pub fn new() -> Self {
        Self {
            decoder: range_decoder(),
            started: false,
        }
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
    fn holds_back_a_split_character_while_streaming() {
        let mut decoder = range_decoder();
        assert_eq!(decoder.decode(&[0xe2, 0x82], true), "");
        assert_eq!(decoder.decode(&[0xac], true), "\u{20ac}");
        assert_eq!(decoder.decode(&[0xe2], true), "");
        assert_eq!(decoder.decode(&[], false), "\u{fffd}");
    }

    #[test]
    fn stream_decoder_drops_only_a_leading_byte_order_mark() {
        let mut decoder = StreamDecoder::new();
        assert_eq!(decoder.decode(Some(&[0xef, 0xbb])), "");
        assert_eq!(decoder.decode(Some(&[0xbf, 0x61, 0xe2, 0x82])), "a");
        assert_eq!(
            decoder.decode(Some(&[0xac, 0xef, 0xbb, 0xbf])),
            "\u{20ac}\u{feff}"
        );
        assert_eq!(decoder.decode(None), "");
    }
}
