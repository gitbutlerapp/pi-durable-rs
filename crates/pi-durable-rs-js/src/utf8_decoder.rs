//! A streaming UTF-8 decoder that returns the text of each chunk as a `String`.
//!
//! An incomplete character at the end of a chunk is held back until the next chunk completes it. Each invalid or
//! truncated sequence becomes one U+FFFD per maximal subpart, as the WHATWG Encoding Standard says.

use std::fmt;

use encoding_rs::{Decoder, UTF_8};

/// A streaming UTF-8 decoder, as JavaScript's `TextDecoder` with `{ stream: true }`: [`Utf8Decoder::decode`] each
/// chunk, then [`Utf8Decoder::finish`] once the stream ends.
pub struct Utf8Decoder {
    decoder: Decoder,
    drop_bom: bool,
}

impl Utf8Decoder {
    /// Drops a byte-order mark at the start of the stream.
    pub fn new() -> Utf8Decoder {
        Utf8Decoder {
            decoder: new_decoder(true),
            drop_bom: true,
        }
    }

    /// Keeps a byte-order mark at the start of the stream as U+FEFF.
    pub fn keeping_bom() -> Utf8Decoder {
        Utf8Decoder {
            decoder: new_decoder(false),
            drop_bom: false,
        }
    }

    /// The text of `bytes`, without an incomplete character at the end, which waits for the next call.
    pub fn decode(&mut self, bytes: &[u8]) -> String {
        self.decode_to_string(bytes, false)
    }

    /// Ends the stream: an incomplete character held back becomes U+FFFD. The next call starts a new stream.
    pub fn finish(&mut self) -> String {
        let text = self.decode_to_string(&[], true);
        self.decoder = new_decoder(self.drop_bom);
        text
    }

    fn decode_to_string(&mut self, bytes: &[u8], last: bool) -> String {
        let capacity = self
            .decoder
            .max_utf8_buffer_length(bytes.len())
            .expect("a slice's length fits in usize after conversion");
        let mut text = String::with_capacity(capacity);
        let (_, read, _) = self.decoder.decode_to_string(bytes, &mut text, last);
        debug_assert_eq!(read, bytes.len());
        text
    }
}

impl Default for Utf8Decoder {
    fn default() -> Utf8Decoder {
        Utf8Decoder::new()
    }
}

impl fmt::Debug for Utf8Decoder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Utf8Decoder")
            .field("drop_bom", &self.drop_bom)
            .finish_non_exhaustive()
    }
}

fn new_decoder(drop_bom: bool) -> Decoder {
    if drop_bom {
        UTF_8.new_decoder_with_bom_removal()
    } else {
        UTF_8.new_decoder_without_bom_handling()
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde::Deserialize;

    use super::*;

    /// One run recorded from Node's `TextDecoder`.
    #[derive(Deserialize)]
    struct Recorded {
        #[serde(rename = "ignoreBOM")]
        ignore_bom: bool,
        /// Hex bytes of each streaming decode; the end of the stream follows.
        chunks: Vec<String>,
        outputs: Vec<String>,
    }

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
            .collect()
    }

    fn run(mut decoder: Utf8Decoder, chunks: &[Vec<u8>]) -> Vec<String> {
        let mut outputs: Vec<String> = chunks.iter().map(|chunk| decoder.decode(chunk)).collect();
        outputs.push(decoder.finish());
        outputs
    }

    fn recorded() -> Vec<Recorded> {
        serde_json::from_str(include_str!("../data/text_decoder.json")).expect("recording")
    }

    /// With BOM handling off, every chunk gives the same text as Node's `TextDecoder`.
    #[test]
    fn matches_recorded_node_text_decoder_at_every_split_keeping_the_bom() {
        let recorded: Vec<Recorded> = recorded()
            .into_iter()
            .filter(|case| case.ignore_bom)
            .collect();
        assert!(recorded.len() > 1000);
        for case in &recorded {
            let chunks: Vec<Vec<u8>> = case.chunks.iter().map(|chunk| hex(chunk)).collect();
            assert_eq!(
                run(Utf8Decoder::keeping_bom(), &chunks),
                case.outputs,
                "chunks {:?}",
                case.chunks
            );
        }
    }

    /// Node drops a byte-order mark after a character held back at the start, which the standard keeps, so these
    /// runs check the whole text against decoding the whole input at once.
    #[test]
    fn decodes_recorded_splits_like_the_whole_input_dropping_the_bom() {
        let recorded: Vec<Recorded> = recorded()
            .into_iter()
            .filter(|case| !case.ignore_bom)
            .collect();
        assert!(recorded.len() > 1000);
        for case in &recorded {
            let chunks: Vec<Vec<u8>> = case.chunks.iter().map(|chunk| hex(chunk)).collect();
            let input = chunks.concat();
            let whole =
                String::from_utf8_lossy(input.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(&input));
            assert_eq!(
                run(Utf8Decoder::new(), &chunks).concat(),
                whole,
                "chunks {:?}",
                case.chunks
            );
        }
    }

    #[test]
    fn holds_back_a_split_character() {
        let mut decoder = Utf8Decoder::keeping_bom();
        assert_eq!(decoder.decode(&[0xe2, 0x82]), "");
        assert_eq!(decoder.decode(&[0xac]), "\u{20ac}");
    }

    #[test]
    fn an_incomplete_character_at_the_end_becomes_a_replacement_character() {
        let mut decoder = Utf8Decoder::keeping_bom();
        assert_eq!(decoder.decode(&[0x61, 0xe2]), "a");
        assert_eq!(decoder.finish(), "\u{fffd}");
    }

    #[test]
    fn replaces_each_maximal_subpart() {
        let bytes = [0x61, 0xf0, 0x9f, 0x62, 0xed, 0xa0, 0x80, 0xff, 0xe2, 0x82];
        let mut decoder = Utf8Decoder::new();
        let text = decoder.decode(&bytes) + &decoder.finish();
        assert_eq!(text, String::from_utf8_lossy(&bytes));
    }

    #[test]
    fn drops_a_byte_order_mark_split_across_chunks_at_the_start() {
        let mut decoder = Utf8Decoder::new();
        assert_eq!(decoder.decode(&[0xef, 0xbb]), "");
        assert_eq!(decoder.decode(&[0xbf, 0x61]), "a");
    }

    #[test]
    fn keeps_a_byte_order_mark_after_the_start() {
        let mut decoder = Utf8Decoder::new();
        assert_eq!(decoder.decode(&[0xe2, 0x82]), "");
        assert_eq!(
            decoder.decode(&[0xac, 0xef, 0xbb, 0xbf]),
            "\u{20ac}\u{feff}"
        );
    }

    #[test]
    fn finishing_starts_a_new_stream() {
        let mut decoder = Utf8Decoder::new();
        assert_eq!(decoder.decode(&[0xef, 0xbb, 0xbf, 0x61]), "a");
        assert_eq!(decoder.finish(), "");
        assert_eq!(decoder.decode(&[0xef, 0xbb, 0xbf, 0x62]), "b");
    }

    #[test]
    fn keeping_bom_keeps_a_leading_byte_order_mark() {
        let mut decoder = Utf8Decoder::keeping_bom();
        assert_eq!(decoder.decode(&[0xef, 0xbb, 0xbf, 0x61]), "\u{feff}a");
    }
}
