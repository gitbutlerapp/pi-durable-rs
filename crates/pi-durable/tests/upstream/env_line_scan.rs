//! Port of packages/durable/test/env-line-scan.test.ts at upstream 0b251093e.
//!
//! `new TextDecoder(...).decode(bytes)` of a whole input, the reference these cases compare against, is
//! `String::from_utf8_lossy`, which replaces invalid sequences by the same "maximal subpart" rule as the WHATWG
//! decoder, with a leading U+FEFF dropped unless `ignoreBOM` is set.

use pi_durable::env::StreamDecoder;
use pi_durable::env::line_scan::LineScanner;

/// Upstream's mulberry32 generator, in the same 32-bit arithmetic.
fn random(seed: u32) -> impl FnMut() -> f64 {
    let mut state = seed;
    move || {
        state = state.wrapping_add(0x6d2b79f5);
        let mut t = state;
        t = (t ^ (t >> 15)).wrapping_mul(t | 1);
        t ^= t.wrapping_add((t ^ (t >> 7)).wrapping_mul(t | 61));
        f64::from(t ^ (t >> 14)) / 4_294_967_296.0
    }
}

// Newlines, ASCII, a byte-order mark, valid multi-byte sequences, and bytes that form invalid or truncated sequences.
const PIECES: &[&[u8]] = &[
    &[0x0a],
    &[0x0a],
    &[0x61],
    &[0x62, 0x63],
    &[0xef, 0xbb, 0xbf],
    &[0xc3, 0xa9],
    &[0xe2, 0x82, 0xac],
    &[0xf0, 0x9f, 0x98, 0x80],
    &[0xe2, 0x82],
    &[0xff],
    &[0x80],
    &[0xf0, 0x9f],
    &[0x0d, 0x0a],
];

/// `Math.floor(next() * n)` as an index.
fn pick(next: &mut impl FnMut() -> f64, n: usize) -> usize {
    (next() * n as f64).floor() as usize
}

fn random_file(next: &mut impl FnMut() -> f64) -> Vec<u8> {
    let mut bytes = Vec::new();
    let pieces = pick(next, 60);
    for _ in 0..pieces {
        bytes.extend_from_slice(PIECES[pick(next, PIECES.len())]);
    }
    bytes
}

/// `new TextDecoder("utf-8", { ignoreBOM }).decode(bytes)`.
fn text_decode(bytes: &[u8], ignore_bom: bool) -> String {
    let text = String::from_utf8_lossy(bytes).into_owned();
    match text.strip_prefix('\u{feff}') {
        Some(rest) if !ignore_bom => rest.to_owned(),
        _ => text,
    }
}

/// `Uint8Array.prototype.subarray` with non-negative bounds: clamped, empty when `to <= from`.
fn subarray(bytes: &[u8], from: usize, to: usize) -> &[u8] {
    let to = to.min(bytes.len());
    let from = from.min(to);
    &bytes[from..to]
}

fn utf8(text: &str) -> u64 {
    text.len() as u64
}

mod streamdecoder {
    use super::*;

    // Node's streaming TextDecoder with BOM handling dropped this U+FEFF, which follows an invalid sequence.
    #[test]
    fn keeps_a_u_feff_that_does_not_start_the_stream() {
        let bytes = [0xe2, 0x82, 0xef, 0xbb, 0xbf, 0x61];
        let mut decoder = StreamDecoder::new();
        let mut text: String = bytes
            .iter()
            .map(|byte| decoder.decode(Some(&[*byte])))
            .collect();
        text += &decoder.decode(None);
        assert_eq!(text, text_decode(&bytes, false));
        assert_eq!(text, "\u{fffd}\u{feff}a");
    }

    #[test]
    fn decodes_any_chunking_like_decoding_the_whole_stream() {
        for seed in 1..=5000 {
            let mut next = random(seed);
            let bytes = random_file(&mut next);
            let mut decoder = StreamDecoder::new();
            let mut text = String::new();
            let mut offset = 0;
            while offset < bytes.len() {
                let size = 1 + pick(&mut next, 7);
                text += &decoder.decode(Some(subarray(&bytes, offset, offset + size)));
                offset += size;
            }
            text += &decoder.decode(None);
            assert_eq!(text, text_decode(&bytes, false), "seed {seed}");
        }
    }
}

mod linescanner {
    use super::*;

    #[test]
    fn agrees_with_decoding_and_splitting_the_whole_file() {
        for seed in 1..=5000 {
            let mut next = random(seed);
            let file = random_file(&mut next);
            let whole = text_decode(&file, false);
            let lines: Vec<&str> = whole.split('\n').collect();
            let start_line = pick(&mut next, lines.len() + 2);
            let end_line = if next() < 0.3 {
                None
            } else {
                Some(start_line + 1 + pick(&mut next, lines.len() + 1))
            };
            let mut scanner =
                LineScanner::new(start_line as f64, end_line.map(|line| line as f64)).unwrap();
            let mut offset = 0;
            while offset < file.len() {
                let size = 1 + pick(&mut next, 7);
                scanner.push(subarray(&file, offset, offset + size));
                offset += size;
            }
            let scan = scanner.finish();
            let message = format!("seed {seed}");
            assert_eq!(scan.newlines, (lines.len() - 1) as u64, "{message}");
            let selected_end = end_line.unwrap_or(lines.len()).min(lines.len());
            let selected = lines[start_line.min(selected_end)..selected_end].join("\n");
            let decode =
                |from: u64, to: usize| text_decode(subarray(&file, from as usize, to), from > 0);
            assert_eq!(decode(scan.start, scan.end as usize), selected, "{message}");
            assert_eq!(scan.selected_bytes, utf8(&selected), "{message}");
            if start_line < lines.len() {
                assert_eq!(
                    decode(scan.start, scan.first_line_end as usize),
                    lines[start_line],
                    "{message}"
                );
                assert_eq!(scan.first_line_bytes, utf8(lines[start_line]), "{message}");
                let last_line = end_line.unwrap_or(lines.len()).min(lines.len()) - 1;
                let last_end = if last_line + 1 < lines.len() {
                    // `file.indexOf(0x0a, scan.lastLineStart)`; `-1` would end the range one byte before the end.
                    let from = scan.last_line_start as usize;
                    file[from.min(file.len())..]
                        .iter()
                        .position(|&byte| byte == 0x0a)
                        .map_or(file.len().saturating_sub(1), |index| from + index)
                } else {
                    file.len()
                };
                assert_eq!(
                    decode(scan.last_line_start, last_end),
                    lines[last_line],
                    "{message}"
                );
            } else {
                assert_eq!(scan.start, file.len() as u64, "{message}");
                assert_eq!(scan.end, file.len() as u64, "{message}");
                assert_eq!(scan.selected_bytes, 0, "{message}");
            }
        }
    }

    #[test]
    fn rejects_empty_or_invalid_ranges() {
        let invalid = |result: Result<LineScanner, pi_durable::env::line_scan::RangeError>| {
            assert_eq!(result.unwrap_err().message, "Invalid line range");
        };
        invalid(LineScanner::new(2.0, Some(2.0)));
        invalid(LineScanner::new(-1.0, None));
        invalid(LineScanner::new(1.5, None));
    }
}
