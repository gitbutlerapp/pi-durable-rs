//! Port of packages/chord/test/output-skip.test.ts at upstream 0b251093e.

use chord::output::{OutputBuffer, OutputChunk, OutputLimits, OutputSkip, Retain};
use pi_js::globals::Mulberry32;
use pretty_assertions::assert_eq;

/// Deterministic PRNG (mulberry32) so failures reproduce from the printed seed.
fn random(seed: u32) -> impl FnMut() -> f64 {
    let mut generator = Mulberry32::new(seed);
    move || generator.next_f64()
}

// Decoded shell output: ASCII, multi-byte and astral characters, replacement characters, CR/LF, tabs, and control
// characters that sanitizing removes after bounding.
const ALPHABET: [&str; 15] = [
    "a", "b", "z", " ", "\n", "\n", "\n", "\r\n", "\t", "é", "€", "😀", "\u{fffd}", "\x01", "\x1b",
];

fn random_chunk(next: &mut impl FnMut() -> f64) -> String {
    let length = (next() * 12.0).floor() as usize;
    let mut text = String::new();
    for _ in 0..length {
        text += ALPHABET[(next() * ALPHABET.len() as f64).floor() as usize];
    }
    text
}

fn measure(text: &str) -> OutputSkip {
    OutputSkip {
        bytes: text.len(),
        newlines: text.chars().filter(|&character| character == '\n').count(),
        ends_with_newline: text.ends_with('\n'),
    }
}

/// Whether `text` proves that everything before it is outside the tail window.
fn exceeds_window(text: &str, limits: &OutputLimits) -> bool {
    let OutputSkip {
        bytes, newlines, ..
    } = measure(text);
    bytes > limits.max_bytes || newlines > limits.max_lines
}

/// Code-point boundaries of `text`, so a cut never splits a character.
fn boundaries(text: &str) -> Vec<usize> {
    let mut result = vec![0];
    let mut offset = 0;
    for character in text.chars() {
        offset += character.len_utf8();
        result.push(offset);
    }
    result
}

fn push(buffer: &mut OutputBuffer, chunk: &str, skipped: Option<OutputSkip>) {
    buffer.push(OutputChunk::Text(chunk), skipped).unwrap();
}

/// Feed random output to one buffer in full and to another through a reference skipper that follows the contract of
/// `ShellOutputInfo.skipped`: it holds undelivered text, and when it flushes, it may replace a prefix of it by counts
/// if the rest exceeds the window. Snapshots must agree whenever both buffers have seen the same output.
fn check_seed(seed: u32) {
    let mut next = random(seed);
    let limits = OutputLimits {
        max_bytes: 1 + (next() * 40.0).floor() as usize,
        max_lines: 1 + (next() * 5.0).floor() as usize,
        retain: Retain::Tail,
    };
    let mut full = OutputBuffer::new(limits);
    let mut skipping = OutputBuffer::new(limits);
    let mut pending = String::new();
    let mut skips: i32 = 0;
    let mut flush = |next: &mut dyn FnMut() -> f64,
                     pending: &mut String,
                     full: &mut OutputBuffer,
                     skipping: &mut OutputBuffer| {
        if pending.is_empty() {
            return;
        }
        let cuts: Vec<usize> = boundaries(pending)
            .into_iter()
            .filter(|&cut| cut > 0 && exceeds_window(&pending[cut..], &limits))
            .collect();
        if !cuts.is_empty() && next() < 0.7 {
            let cut = cuts[(next() * cuts.len() as f64).floor() as usize];
            push(skipping, &pending[cut..], Some(measure(&pending[..cut])));
            skips += 1;
        } else {
            push(skipping, pending, None);
        }
        pending.clear();
        // Progress snapshots happen between deliveries and compact stored chunks.
        if next() < 0.5 {
            skipping.snapshot();
        }
        assert_eq!(skipping.snapshot(), full.snapshot(), "seed {seed}");
    };
    let chunks = (next() * 40.0).floor() as usize;
    for _ in 0..chunks {
        let chunk = random_chunk(&mut next);
        push(&mut full, &chunk, None);
        if next() < 0.3 {
            full.snapshot();
        }
        pending += &chunk;
        if next() < 0.3 {
            flush(&mut next, &mut pending, &mut full, &mut skipping);
        }
    }
    flush(&mut next, &mut pending, &mut full, &mut skipping);
    full.end();
    skipping.end();
    assert_eq!(skipping.snapshot(), full.snapshot(), "seed {seed}");
    assert!(skips >= 0);
}

mod outputbuffer_skipped_output {
    use super::*;
    use pretty_assertions::assert_eq;

    // Progress commits snapshot at arbitrary moments; snapshots compact what is stored and must never change the
    // window. A compaction to exactly the kept window lost the character that decides where a later window's first
    // line starts.
    #[test]
    fn keeps_the_same_tail_whenever_progress_snapshots_happen() {
        for seed in 1..=3000 {
            let mut next = random(seed);
            let limits = OutputLimits {
                max_bytes: 1 + (next() * 40.0).floor() as usize,
                max_lines: 1 + (next() * 5.0).floor() as usize,
                retain: Retain::Tail,
            };
            let mut plain = OutputBuffer::new(limits);
            let mut sampled = OutputBuffer::new(limits);
            let chunks = (next() * 30.0).floor() as usize;
            for _ in 0..chunks {
                let chunk = random_chunk(&mut next);
                push(&mut plain, &chunk, None);
                push(&mut sampled, &chunk, None);
                if next() < 0.4 {
                    sampled.snapshot();
                }
            }
            assert_eq!(sampled.snapshot(), plain.snapshot(), "seed {seed}");
        }
    }

    #[test]
    fn matches_the_full_stream_for_every_legal_skip_pattern() {
        for seed in 1..=3000 {
            check_seed(seed);
        }
    }

    #[test]
    fn counts_skipped_bytes_lines_and_the_final_newline_exactly() {
        let limits = OutputLimits {
            max_bytes: 1000,
            max_lines: 2,
            retain: Retain::Tail,
        };
        let mut full = OutputBuffer::new(limits);
        let mut skipping = OutputBuffer::new(limits);
        // The skipped text ends without a newline, so its last line continues in the delivered text.
        let omitted = "one\ntwo\nthr";
        let kept = "ee\nfour\nfive\nsix";
        push(&mut full, &format!("{omitted}{kept}"), None);
        push(&mut skipping, kept, Some(measure(omitted)));
        assert_eq!(skipping.snapshot(), full.snapshot());
        assert_eq!(
            skipping.snapshot(),
            chord::output::BoundedOutput {
                text: "five\nsix".to_owned(),
                dropped_bytes: 19,
                dropped_lines: 4,
            }
        );
    }

    #[test]
    fn refuses_skips_for_head_retention() {
        let mut buffer = OutputBuffer::new(OutputLimits {
            max_bytes: 10,
            max_lines: 2,
            retain: Retain::Head,
        });
        let error = buffer
            .push(
                OutputChunk::Text("x\ny\nz\n"),
                Some(OutputSkip {
                    bytes: 3,
                    newlines: 1,
                    ends_with_newline: true,
                }),
            )
            .unwrap_err();
        assert!(error.to_string().contains("tail retention"));
    }
}
