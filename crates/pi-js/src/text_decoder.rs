//! `TextDecoder` for UTF-8, as Node computes it (Node 24, `lib/internal/encoding.js` and
//! `lib/internal/encoding/util.js`). Upstream runs on Node, so this follows Node where it differs from the WHATWG
//! Encoding Standard (https://encoding.spec.whatwg.org/).
//!
//! Node decodes each call's complete bytes at once and holds back, between streaming calls, the bytes at the end that
//! later bytes may still complete into one character (`unfinishedBytesUtf8`). Each invalid or truncated sequence
//! becomes one U+FFFD, one per "maximal subpart", as the standard says. Only the UTF-8 decoder exists, and only in
//! replacement mode; the ported code creates no other.
//!
//! Node differs from the standard with BOM handling (`ignoreBOM: false`, the default) when the first decoded text of
//! a stream comes from held back bytes. The call that completes them decodes them apart from the rest of its bytes,
//! and drops a byte-order mark at the start of each part: bytes `E2 82` then `AC EF BB BF` give "€" in Node,
//! "€\u{feff}" by the standard. Upstream code that relies on exact results creates its decoders with
//! `ignoreBOM: true` (packages/durable/src/env/decode.ts says why).

use std::borrow::Cow;

/// The bytes of a byte-order mark, U+FEFF in UTF-8.
const BOM: [u8; 3] = [0xef, 0xbb, 0xbf];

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
    /// `kIgnoreBOM`.
    ignore_bom: bool,
    /// `kBOMSeen`: a streaming call of this stream decoded bytes, so later calls keep a leading U+FEFF.
    bom_seen: bool,
    /// `kChunk`: the bytes at the end of the last streaming call that later bytes may complete into one character.
    chunk: Option<Vec<u8>>,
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
    pub fn decode(&mut self, input: &[u8], stream: bool) -> String {
        let ignore_bom = self.ignore_bom || self.bom_seen;
        if !stream {
            self.bom_seen = false;
            if self.chunk.is_none() {
                return decode_utf8(input, ignore_bom);
            }
        }

        let mut u = Cow::Borrowed(input);
        if u.is_empty() && stream {
            return String::new(); // no state change
        }
        let mut prefix = None;
        if let Some(chunk) = self.chunk.take() {
            let merged = merge_prefix_utf8(&u, &chunk);
            if u.len() < 3 {
                u = Cow::Owned(merged); // Might be unfinished, but fully consumed old u
            } else {
                // Stops at complete chunk
                let add = merged.len() - chunk.len();
                if add > 0 {
                    u = Cow::Borrowed(&input[add..]);
                }
                prefix = Some(merged);
            }
        }

        if stream {
            let trail = unfinished_bytes_utf8(&u);
            if trail > 0 {
                let end = u.len() - trail;
                self.chunk = Some(u[end..].to_vec());
                if prefix.is_none() && trail == u.len() {
                    return String::new(); // No further state change
                }
                u = match u {
                    Cow::Borrowed(bytes) => Cow::Borrowed(&bytes[..end]),
                    Cow::Owned(mut bytes) => {
                        bytes.truncate(end);
                        Cow::Owned(bytes)
                    }
                };
            }
        }

        // Node passes `ignoreBom || prefix` for the second part, but its binding reads only `true` as true, so a held
        // back prefix doesn't stop the second part from dropping a leading mark.
        let mut res = prefix
            .map(|prefix| decode_utf8(&prefix, ignore_bom))
            .unwrap_or_default();
        res += &decode_utf8(&u, ignore_bom);
        // We don't get here if we had no complete data to process, and we don't want BOM processing after that if
        // streaming
        if stream {
            self.bom_seen = true;
        }
        res
    }
}

/// `decodeUTF8(bytes, ignoreBom, false)` of Node's encoding binding: drops leading byte-order mark bytes unless
/// `ignore_bom`, then decodes the rest at once, one U+FFFD per maximal subpart, as `String::from_utf8_lossy` does.
fn decode_utf8(bytes: &[u8], ignore_bom: bool) -> String {
    let bytes = match bytes.strip_prefix(&BOM) {
        Some(rest) if !ignore_bom => rest,
        _ => bytes,
    };
    String::from_utf8_lossy(bytes).into_owned()
}

/// `unfinishedBytesUtf8(data, data.length)`: how many of the last bytes of `data` (0 to 3) don't form a code point
/// yet but can be part of a single code point with more data.
fn unfinished_bytes_utf8(data: &[u8]) -> usize {
    let len = data.len();
    let mut pos = 0;
    while pos < 2 && pos < len && (data[len - pos - 1] & 0xc0) == 0x80 {
        pos += 1; // Go back 0-2 trailing bytes
    }
    if pos == len {
        return 0; // no space for lead
    }
    let lead = data[len - pos - 1];
    if !(0xc2..=0xf4).contains(&lead) {
        return 0; // not a lead
    }
    if pos == 0 {
        return 1; // Nothing to recheck, we have only lead, return it. 2-byte must return here
    }
    if lead < 0xe0 || (lead < 0xf0 && pos >= 2) {
        return 0; // 2-byte, or 3-byte or less and we already have 2 trailing
    }
    let lower = match lead {
        0xf0 => 0x90,
        0xe0 => 0xa0,
        _ => 0x80,
    };
    let upper = match lead {
        0xf4 => 0x8f,
        0xed => 0x9f,
        _ => 0xbf,
    };
    let next = data[len - pos];
    if (lower..=upper).contains(&next) {
        pos + 1
    } else {
        0
    }
}

/// `mergePrefixUtf8(data, chunk)`: `chunk` followed by bytes of `data`. When `data` has 3 bytes or more, only as many
/// as end the held back character or show it invalid, so the result has no unfinished bytes; otherwise all of `data`.
fn merge_prefix_utf8(data: &[u8], chunk: &[u8]) -> Vec<u8> {
    if data.is_empty() {
        return chunk.to_vec();
    }
    if data.len() < 3 {
        // No reason to bruteforce offsets, also it's possible this doesn't yet end the sequence
        return [chunk, data].concat();
    }

    // Slice off a small portion of data into prefix chunk so we can decode them separately
    let temp = [chunk, &data[..3]].concat(); // We have 1-3 bytes and need 1-3 more bytes

    // Stop at the first offset where unfinished bytes reaches 0 or fits into data
    for i in 1..=3 {
        let unfinished = unfinished_bytes_utf8(&temp[..chunk.len() + i]); // 0-3
        if unfinished <= i {
            // Always reachable at 3, but we still need 'unfinished' value for it
            let add = i - unfinished; // 0-3
            return temp[..chunk.len() + add].to_vec();
        }
    }

    // Unreachable: unfinished_bytes_utf8 returns at most 3.
    temp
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
    fn drops_a_byte_order_mark_after_held_back_bytes_as_node_does() {
        // The standard keeps this U+FEFF, as the first code point of the stream is the euro sign.
        assert_eq!(
            run(
                TextDecoderOptions::default(),
                &[&[0xe2, 0x82], &[0xac, 0xef, 0xbb, 0xbf]]
            ),
            ["", "\u{20ac}", ""]
        );
        assert_eq!(
            run(
                TextDecoderOptions { ignore_bom: true },
                &[&[0xe2, 0x82], &[0xac, 0xef, 0xbb, 0xbf]]
            ),
            ["", "\u{20ac}\u{feff}", ""]
        );
    }
}
