//! Port of packages/chord/test/output.test.ts at upstream 0b251093e.
//!
//! Rust strings hold no lone surrogates. Inputs with them are built as UTF-16 code units and converted with
//! `String::from_utf16_lossy`, which replaces each lone surrogate by U+FFFD as `TextEncoder` and `Buffer.from` do, so
//! the bytes `boundOutput` and the Buffer reference cut are the bytes upstream cuts.
//!
//! `vi.useFakeTimers({ now: 0 })` is tokio's paused clock: `Date.now()` is the time since the test started, and the
//! default clock's timers are tokio sleeps. `vi.advanceTimersByTimeAsync(ms)` sleeps `ms` and then lets spawned tasks
//! run (`advance_timers_by_time`).

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chord::output::{
    BoundedOutput, OutputBuffer, OutputChunk, OutputLimits, Progress, ProgressClock, Retain,
    TimerCallback, bound_output, sanitize_output,
};
use futures::FutureExt;
use parking_lot::Mutex;
use pi_js::AbortReason;

fn head(max_lines: usize, max_bytes: usize) -> OutputLimits {
    OutputLimits {
        max_bytes,
        max_lines,
        retain: Retain::Head,
    }
}

fn tail(max_lines: usize, max_bytes: usize) -> OutputLimits {
    OutputLimits {
        max_bytes,
        max_lines,
        retain: Retain::Tail,
    }
}

/// A JavaScript string from its UTF-16 code units, with lone surrogates as `TextEncoder` encodes them.
fn js_string(units: &[u16]) -> String {
    String::from_utf16_lossy(units)
}

fn units(text: &str) -> Vec<u16> {
    text.encode_utf16().collect()
}

fn buffer_tail(content: &str, max_bytes: usize) -> String {
    let bytes = content.as_bytes();
    if bytes.len() <= max_bytes {
        return content.to_owned();
    }
    let mut start = bytes.len() - max_bytes;
    while start < bytes.len() && (bytes[start] & 0xc0) == 0x80 {
        start += 1;
    }
    String::from_utf8(bytes[start..].to_vec()).unwrap()
}

/// A single line longer than the byte limit is cut like Buffer's tail slice on a character boundary.
fn assert_matches_buffer_tail(input: &str, max_byte_values: Option<&[usize]>) {
    let total_bytes = input.len();
    let all: Vec<usize> = (0..total_bytes + 5).collect();
    let values = max_byte_values.unwrap_or(&all);
    for &max_bytes in values {
        let kept = bound_output(
            input,
            &OutputLimits {
                max_bytes,
                max_lines: 10,
                retain: Retain::Tail,
            },
        )
        .text;
        let expected = buffer_tail(input, max_bytes);
        assert!(
            kept == expected,
            "tail mismatch input={input:?} maxBytes={max_bytes} expected={expected:?} actual={kept:?}"
        );
        assert!(
            kept.len() <= max_bytes,
            "tail output exceeded {max_bytes} bytes"
        );
    }
}

fn sampled_byte_limits(input: &str) -> Vec<usize> {
    let total_bytes = input.len() as i64;
    let candidates = [
        0,
        1,
        2,
        3,
        4,
        5,
        8,
        total_bytes / 2,
        total_bytes - 4,
        total_bytes - 1,
        total_bytes,
        total_bytes + 1,
    ];
    let mut values: Vec<usize> = candidates
        .into_iter()
        .filter(|&value| value >= 0)
        .map(|value| value as usize)
        .collect();
    values.sort_unstable();
    values.dedup();
    values
}

#[derive(Debug, PartialEq, Eq)]
struct Bound {
    kept: String,
    dropped_bytes: usize,
    dropped_lines: usize,
}

fn bound(text: &str, limits: OutputLimits) -> Bound {
    let slice = bound_output(text, &limits);
    Bound {
        kept: slice.text,
        dropped_bytes: slice.dropped_bytes,
        dropped_lines: slice.dropped_lines,
    }
}

fn kept(kept: &str, dropped_bytes: usize, dropped_lines: usize) -> Bound {
    Bound {
        kept: kept.to_owned(),
        dropped_bytes,
        dropped_lines,
    }
}

fn push(buffer: &mut OutputBuffer, chunk: &str) {
    buffer.push(OutputChunk::Text(chunk), None).unwrap();
}

fn push_bytes(buffer: &mut OutputBuffer, chunk: &[u8]) {
    buffer.push(OutputChunk::Bytes(chunk), None).unwrap();
}

fn output(text: &str, dropped_bytes: usize, dropped_lines: usize) -> BoundedOutput {
    BoundedOutput {
        text: text.to_owned(),
        dropped_bytes,
        dropped_lines,
    }
}

mod tool_output_bounds {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn removes_control_characters_but_keeps_tabs_newlines_and_other_text() {
        assert_eq!(
            sanitize_output("a\0b\tc\nd\re\u{0007}f\u{fff9}g\u{fffb}h😀"),
            "ab\tc\ndefgh😀"
        );
    }

    // #11604
    #[test]
    fn removes_whole_ansi_escape_sequences_not_only_their_esc_bytes() {
        assert_eq!(sanitize_output("\x1b[31mERROR\x1b[0m\n"), "ERROR\n");
        assert_eq!(
            sanitize_output("\x1b[1;38;5;208mx\x1b[?25l\x1b[2K\x1b(By\x1b7z"),
            "xyz"
        );
        assert_eq!(
            sanitize_output("\x1b]8;;https://pi.dev\x07link\x1b]8;;\x1b\\ \x1b]0;title\x07ok"),
            "link ok"
        );
        let mut output = OutputBuffer::new(OutputLimits {
            retain: Retain::Tail,
            max_bytes: 1024,
            max_lines: 100,
        });
        push(&mut output, "\x1b[3");
        push(&mut output, "1mERROR\x1b[0");
        push(&mut output, "m\n");
        assert_eq!(output.snapshot().text, "ERROR\n");
    }

    #[test]
    fn keeps_output_within_the_limits_unchanged() {
        assert_eq!(bound("a\nb\n", head(2, 1000)), kept("a\nb\n", 0, 0));
        assert_eq!(bound("a\nb", tail(2, 1000)), kept("a\nb", 0, 0));
        assert_eq!(bound("", tail(2, 1000)), kept("", 0, 0));
    }

    #[test]
    fn keeps_nothing_with_a_zero_limit() {
        assert_eq!(bound("ab\ncd\n", head(10, 0)), kept("", 6, 2));
        assert_eq!(bound("ab\ncd\n", tail(0, 1000)), kept("", 6, 2));
    }

    #[test]
    fn keeps_exact_slices_of_whole_lines_trailing_newline_included() {
        assert_eq!(bound("a\nb\nc\n", head(2, 1000)), kept("a\nb\n", 2, 1));
        assert_eq!(bound("a\nb\nc\n", tail(2, 1000)), kept("b\nc\n", 2, 1));
        assert_eq!(bound("a\nb\nc", tail(2, 1000)), kept("b\nc", 2, 1));
        // Blank lines are lines.
        assert_eq!(bound("a\nb\nc\n\n", tail(3, 1000)), kept("b\nc\n\n", 2, 1));
    }

    #[test]
    fn cuts_at_the_byte_limit_on_whole_lines_when_possible() {
        assert_eq!(bound("aa\nbb\ncc\n", head(10, 7)), kept("aa\nbb\n", 3, 1));
        assert_eq!(bound("aa\nbb\ncc\n", tail(10, 7)), kept("bb\ncc\n", 3, 1));
    }

    #[test]
    fn cuts_a_single_line_longer_than_the_byte_limit_on_a_character_boundary() {
        // "é" is two bytes; five bytes hold two whole characters.
        assert_eq!(bound("ééé\n", head(10, 5)), kept("éé", 3, 0));
        assert_eq!(bound("x\néééé", tail(10, 5)), kept("éé", 6, 1));
    }

    #[test]
    fn keeps_a_u_feff_at_the_start_of_a_kept_slice() {
        assert_eq!(bound("x\u{feff}a", tail(10, 4)), kept("\u{feff}a", 1, 0));
    }

    #[test]
    fn cuts_tails_of_surrogate_edge_cases_exactly_like_buffer() {
        let inputs: [&[u16]; 6] = [
            &[0x61, 0xd83d],
            &[0xde42, 0x62],
            &[0x61, 0xde42, 0x62],
            &[0xd83d, 0xd83d, 0xde42],
            &[0xd83d, 0xde42, 0xde42],
            &units("👩‍💻"),
        ];
        for input in inputs {
            assert_matches_buffer_tail(&js_string(input), None);
        }
    }

    #[test]
    fn cuts_tails_exactly_like_buffer_across_deterministic_fuzz_cases() {
        let alphabet: Vec<Vec<u16>> = vec![
            units("a"),
            units("\u{007f}"),
            units("\u{0080}"),
            units("é"),
            units("\u{07ff}"),
            units("\u{0800}"),
            units("中"),
            units("\u{d7ff}"),
            vec![0xd800],
            vec![0xd83d],
            vec![0xdc00],
            vec![0xde42],
            units("🙂"),
            units("\u{e000}"),
            units("\u{ffff}"),
        ];
        fn check_exhaustive(alphabet: &[Vec<u16>], prefix: &[u16], depth: usize) {
            let input = js_string(prefix);
            assert_matches_buffer_tail(&input, Some(&sampled_byte_limits(&input)));
            if depth == 0 {
                return;
            }
            for character in alphabet {
                let next = [prefix, character.as_slice()].concat();
                check_exhaustive(alphabet, &next, depth - 1);
            }
        }
        check_exhaustive(&alphabet, &[], 3);
        let mut seed: u32 = 0x12345678;
        let mut random = move || -> f64 {
            seed = (u64::from(seed) * 1664525 + 1013904223) as u32;
            f64::from(seed) / 4_294_967_296.0
        };
        for _ in 0..1_000 {
            let mut input: Vec<u16> = Vec::new();
            let length = (random() * 80.0).floor() as usize;
            for _ in 0..length {
                input.extend(&alphabet[(random() * alphabet.len() as f64).floor() as usize]);
            }
            let input = js_string(&input);
            assert_matches_buffer_tail(&input, Some(&sampled_byte_limits(&input)));
        }
    }
}

mod outputbuffer {
    use super::*;
    use pretty_assertions::assert_eq;

    #[test]
    fn keeps_exact_totals_across_chunks_and_decodes_utf_8_split_across_byte_chunks() {
        let mut buffer = OutputBuffer::new(tail(2, 1000));
        let bytes = "😀\n".as_bytes();
        push(&mut buffer, "a\nb\n");
        push_bytes(&mut buffer, &bytes[..2]);
        push_bytes(&mut buffer, &bytes[2..]);
        assert_eq!(buffer.snapshot(), output("b\n😀\n", 2, 1));
    }

    #[test]
    fn sanitizes_the_retained_text_but_counts_the_raw_stream() {
        let mut buffer = OutputBuffer::new(tail(1, 1000));
        push(&mut buffer, "a\u{0007}\n");
        assert_eq!(buffer.snapshot(), output("a\n", 0, 0));
        push(&mut buffer, "b\u{001b}\n");
        assert_eq!(buffer.snapshot(), output("b\n", 3, 1));
    }

    #[test]
    fn drops_a_byte_order_mark_only_at_the_start_of_the_output() {
        let bom: [u8; 3] = [0xef, 0xbb, 0xbf];
        let mut buffer = OutputBuffer::new(tail(10, 1000));
        push_bytes(&mut buffer, &bom[..1]);
        push_bytes(&mut buffer, &[0xbb, 0xbf, 0x61]);
        push(&mut buffer, "b");
        // A U+FEFF after a string chunk is text.
        push_bytes(&mut buffer, &[bom[0], bom[1], bom[2], 0x63]);
        buffer.end();
        assert_eq!(buffer.snapshot().text, "ab\u{feff}c");
    }

    #[test]
    fn flushes_an_incomplete_character_before_a_string_chunk_and_at_the_end() {
        let mut buffer = OutputBuffer::new(tail(10, 1000));
        let euro = "€".as_bytes();
        push_bytes(&mut buffer, &euro[..1]);
        push(&mut buffer, "x");
        push_bytes(&mut buffer, &euro[..2]);
        buffer.end();
        assert_eq!(buffer.snapshot().text, "\u{fffd}x\u{fffd}");
    }

    #[test]
    fn matches_bounding_the_whole_stream_when_several_chunks_arrive_between_snapshots() {
        for limits in [head(3, 40), tail(3, 40), head(50, 25), tail(50, 25)] {
            let mut buffer = OutputBuffer::new(limits);
            let mut stream = String::new();
            for index in 0..300 {
                let chunk = if index % 7 == 0 {
                    format!("{}\n", "é".repeat(index % 30))
                } else {
                    format!("line {index}\n")
                };
                stream += &chunk;
                push(&mut buffer, &chunk);
                if index % 5 != 4 {
                    continue;
                }
                let expected = bound_output(&stream, &limits);
                assert_eq!(
                    buffer.snapshot(),
                    output(
                        &expected.text,
                        expected.dropped_bytes,
                        expected.dropped_lines
                    )
                );
            }
        }
    }

    #[test]
    fn stops_storing_head_output_once_the_window_is_full() {
        let mut buffer = OutputBuffer::new(head(2, 1000));
        for index in 0..1000 {
            push(&mut buffer, &format!("line {index}\n"));
        }
        assert!(buffer.stored_bytes() < 20);
        assert_eq!(buffer.snapshot(), output("line 0\nline 1\n", 8876, 998));
    }

    #[test]
    fn stores_only_the_tail_window_after_each_snapshot() {
        let mut buffer = OutputBuffer::new(tail(3, 100));
        let mut stream = String::new();
        for index in 0..2000 {
            let chunk = format!("line {index}\n\n");
            stream += &chunk;
            push(&mut buffer, &chunk);
            let snapshot = buffer.snapshot();
            assert!(buffer.stored_bytes() <= 100);
            assert_eq!(snapshot.text, bound_output(&stream, &tail(3, 100)).text);
        }
    }
}

mod progress {
    use super::*;
    use pretty_assertions::assert_eq;

    /// `vi.useFakeTimers({ now: 0 })` on tokio's paused clock: `Date.now()` counts from the test's start, and timers
    /// are the default clock's tokio sleeps.
    fn fake_timers() -> ProgressClock {
        let start = tokio::time::Instant::now();
        ProgressClock {
            now: Arc::new(move || start.elapsed().as_secs_f64() * 1000.0),
            set_timer: ProgressClock::system().set_timer,
        }
    }

    /// Let spawned tasks run, as awaiting a resolved promise lets its reactions run.
    async fn settle() {
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    /// `vi.advanceTimersByTimeAsync(ms)`.
    async fn advance_timers_by_time(ms: u64) {
        tokio::time::sleep(Duration::from_millis(ms)).await;
        settle().await;
    }

    #[tokio::test(start_paused = true)]
    async fn commits_the_first_change_at_once_then_waits_at_least_100_ms_and_the_written_size_at_100_kib_s()
     {
        let clock = fake_timers();
        let commits = Arc::new(Mutex::new(Vec::<f64>::new()));
        let size = Arc::new(Mutex::new(50 * 1024));
        let progress = Progress::new(
            Box::new({
                let (commits, size, now) = (commits.clone(), size.clone(), clock.now.clone());
                move || {
                    commits.lock().push(now());
                    let size = *size.lock();
                    async move { Ok(size) }.boxed()
                }
            }),
            Box::new(|_| Ok(())),
            100.0,
            Some(clock.clone()),
        );
        progress.mark();
        advance_timers_by_time(0).await;
        assert_eq!(*commits.lock(), vec![0.0]);
        // 50 KiB buys 500 ms; changes meanwhile coalesce into one commit.
        *size.lock() = 10;
        progress.mark();
        progress.mark();
        advance_timers_by_time(499).await;
        assert_eq!(*commits.lock(), vec![0.0]);
        advance_timers_by_time(1).await;
        assert_eq!(*commits.lock(), vec![0.0, 500.0]);
        // A small commit still waits the minimum 100 ms.
        progress.mark();
        advance_timers_by_time(99).await;
        assert_eq!(*commits.lock(), vec![0.0, 500.0]);
        advance_timers_by_time(1).await;
        assert_eq!(*commits.lock(), vec![0.0, 500.0, 600.0]);
    }

    #[tokio::test(start_paused = true)]
    async fn waits_the_configured_minimum_interval_between_small_commits() {
        let clock = fake_timers();
        let commits = Arc::new(Mutex::new(Vec::<f64>::new()));
        let progress = Progress::new(
            Box::new({
                let (commits, now) = (commits.clone(), clock.now.clone());
                move || {
                    commits.lock().push(now());
                    async { Ok(10) }.boxed()
                }
            }),
            Box::new(|_| Ok(())),
            500.0,
            Some(clock.clone()),
        );
        progress.mark();
        advance_timers_by_time(0).await;
        progress.mark();
        advance_timers_by_time(499).await;
        assert_eq!(*commits.lock(), vec![0.0]);
        advance_timers_by_time(1).await;
        assert_eq!(*commits.lock(), vec![0.0, 500.0]);
    }

    struct Timer {
        delay_ms: f64,
        callback: Option<TimerCallback>,
        disarmed: Arc<AtomicBool>,
    }

    #[tokio::test]
    async fn paces_on_the_clock_it_is_given() {
        let now = Arc::new(Mutex::new(1_000.0));
        let timers = Arc::new(Mutex::new(Vec::<Timer>::new()));
        let commits = Arc::new(Mutex::new(Vec::<f64>::new()));
        let progress = Progress::new(
            Box::new({
                let (commits, now) = (commits.clone(), now.clone());
                move || {
                    commits.lock().push(*now.lock());
                    async { Ok(10) }.boxed()
                }
            }),
            Box::new(|_| Ok(())),
            100.0,
            Some(ProgressClock {
                now: Arc::new({
                    let now = now.clone();
                    move || *now.lock()
                }),
                set_timer: Arc::new({
                    let timers = timers.clone();
                    move |callback, delay_ms| {
                        let disarmed = Arc::new(AtomicBool::new(false));
                        timers.lock().push(Timer {
                            delay_ms,
                            callback: Some(callback),
                            disarmed: disarmed.clone(),
                        });
                        Box::new(move || disarmed.store(true, Ordering::SeqCst))
                    }
                }),
            }),
        );
        let delays = || {
            timers
                .lock()
                .iter()
                .map(|timer| timer.delay_ms)
                .collect::<Vec<_>>()
        };
        let fire = |index: usize| {
            let callback = timers.lock()[index].callback.take().unwrap();
            callback();
        };
        progress.mark_and_wait().await.unwrap();
        assert_eq!(*commits.lock(), vec![1_000.0]);
        // Let the first commit finish settling.
        settle().await;
        *now.lock() = 1_040.0;
        let second = progress.mark_and_wait();
        assert_eq!(delays(), vec![60.0]);
        // A timer that fires early commits nothing and waits for the rest.
        *now.lock() = 1_080.0;
        fire(0);
        assert_eq!(*commits.lock(), vec![1_000.0]);
        assert_eq!(delays(), vec![60.0, 20.0]);
        *now.lock() = 1_100.0;
        fire(1);
        second.await.unwrap();
        assert_eq!(*commits.lock(), vec![1_000.0, 1_100.0]);
        settle().await;
        progress.mark();
        assert_eq!(delays(), vec![60.0, 20.0, 100.0]);
        progress.stop().await.unwrap();
        assert!(timers.lock()[2].disarmed.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn rejects_the_waiters_of_a_failed_commit_and_reports_its_error() {
        let errors = Arc::new(Mutex::new(Vec::<AbortReason>::new()));
        let failure = AbortReason::error(std::io::Error::other("commit failed"));
        let progress = Progress::new(
            Box::new({
                let failure = failure.clone();
                move || futures::future::ready(Err(failure.clone())).boxed()
            }),
            Box::new({
                let errors = errors.clone();
                move |error| {
                    errors.lock().push(error);
                    Ok(())
                }
            }),
            100.0,
            None,
        );
        let rejected = progress.mark_and_wait().await.unwrap_err();
        assert!(rejected.ptr_eq(&failure));
        let errors = errors.lock();
        assert_eq!(errors.len(), 1);
        assert!(errors[0].ptr_eq(&failure));
    }

    #[tokio::test(start_paused = true)]
    async fn stops_waits_for_the_commit_in_flight_and_hands_back_waiters_no_commit_covered_yet() {
        let (release, in_flight) = futures::channel::oneshot::channel::<()>();
        let in_flight = in_flight.shared();
        let progress = Progress::new(
            Box::new(move || {
                let in_flight = in_flight.clone();
                async move {
                    let _ = in_flight.await;
                    Ok(0)
                }
                .boxed()
            }),
            Box::new(|_| Ok(())),
            100.0,
            Some(fake_timers()),
        );
        let first = progress.mark_and_wait();
        let second = progress.mark_and_wait();
        let stopped = progress.stop();
        release.send(()).unwrap();
        let pending = stopped.await.unwrap();
        first.await.unwrap();
        assert_eq!(pending.len(), 1);
        pending.into_iter().next().unwrap().send(Ok(())).unwrap();
        second.await.unwrap();
    }
}
