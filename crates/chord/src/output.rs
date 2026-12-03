//! Port of packages/chord/src/output.ts at upstream 0b251093e.
//!
//! Bounded output streams and adaptive progress commits: `OutputBuffer` keeps a head or tail window of a stream at a
//! cost proportional to each chunk, and `Progress` paces commits of a changing value by their size.
//!
//! Deviations from upstream:
//! - Rust strings hold no lone surrogates, so byte lengths are the strings' lengths and decoded slices are exact.
//! - The streaming `TextDecoder` of `OutputBuffer` is `pi_js::TextDecoder`, a port of Node's UTF-8 decoder.
//! - The escape sequence and control character regular expressions of `sanitizeOutput` are hand-written scanners.
//! - `Progress` runs its write as a task: through the spawner it was given ([`Progress::with_spawn`]), such as a
//!   Session's core, as a promise's reaction runs on the event loop, else on the tokio runtime of the thread that marks.
//!   A mark without either, on a thread with no runtime, starts no write: the change stays dirty and the next mark on
//!   a runtime, or the final commit, takes it. `SYSTEM_CLOCK`'s timer sleeps on the current runtime, or on a thread
//!   of its own without one, which a disarm wakes, so a cleared timer ends its thread and drops its callback at once,
//!   as `clearTimeout` releases it. Its waiters are oneshot channels. A waiter or a write whose sender is dropped
//!   unsettled (the spawner dropped the write as its event loop stopped, or the Progress was dropped with waiters
//!   that no commit took) stays pending, as a promise nothing resolves; it never reports success for a commit that
//!   did not run. `onError` returns a `Result`: its `Err` is upstream's throw, which rejects the commit's promise and
//!   so the `stop()` that waits for it.

use std::sync::Arc;

use futures::FutureExt;
use futures::channel::oneshot;
use futures::future::{BoxFuture, Shared};
use parking_lot::{Mutex, MutexGuard};
use pi_js::{AbortReason, TextDecoder, TextDecoderOptions};

use crate::watch::Spawn;

/// `OutputLimits.retain`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Retain {
    Head,
    Tail,
}

/// Retention limits of one output stream.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OutputLimits {
    pub max_bytes: usize,
    pub max_lines: usize,
    pub retain: Retain,
}

/// Retained output and what the limits dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedOutput {
    pub text: String,
    pub dropped_bytes: usize,
    pub dropped_lines: usize,
}

/// An exact slice of the input within the limits, and what it left out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputSlice {
    pub text: String,
    pub bytes: usize,
    pub dropped_bytes: usize,
    pub dropped_lines: usize,
}

/// Output a producer omitted before a chunk, measured on the decoded text: every U+FFFD counts as three bytes, and no
/// sanitizing is applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputSkip {
    /// UTF-8 byte length of the omitted text.
    pub bytes: usize,
    /// Newlines (U+000A) in the omitted text.
    pub newlines: usize,
    /// Whether the omitted text ends with a newline.
    pub ends_with_newline: bool,
}

const NEWLINE: u8 = 0x0a;

/// `INVALID_OUTPUT`: `[\x00-\x08\x0b-\x1f\ufff9-\ufffb]`.
fn invalid_output(c: char) -> bool {
    matches!(c, '\x00'..='\x08' | '\x0b'..='\x1f' | '\u{fff9}'..='\u{fffb}')
}

/// The length of the escape sequence at the start of `text`, which starts with ESC, or `None`: strings (OSC, DCS, APC,
/// PM, SOS) up to BEL or ST, CSI, and short `ESC x` forms, tried in that order as the alternation does.
fn escape_sequence(text: &[u8]) -> Option<usize> {
    // \x1b[\]PX^_][^\x07\x1b]*(?:\x07|\x1b\\)
    if let Some(&kind) = text.get(1)
        && matches!(kind, b']' | b'P' | b'X' | b'^' | b'_')
    {
        let mut index = 2;
        while index < text.len() && text[index] != 0x07 && text[index] != 0x1b {
            index += 1;
        }
        if text.get(index) == Some(&0x07) {
            return Some(index + 1);
        }
        if text.get(index) == Some(&0x1b) && text.get(index + 1) == Some(&b'\\') {
            return Some(index + 2);
        }
    }
    // \x1b\[[\x30-\x3f]*[\x20-\x2f]*[\x40-\x7e]
    if text.get(1) == Some(&b'[') {
        let mut index = 2;
        while text
            .get(index)
            .is_some_and(|byte| (0x30..=0x3f).contains(byte))
        {
            index += 1;
        }
        while text
            .get(index)
            .is_some_and(|byte| (0x20..=0x2f).contains(byte))
        {
            index += 1;
        }
        if text
            .get(index)
            .is_some_and(|byte| (0x40..=0x7e).contains(byte))
        {
            return Some(index + 1);
        }
    }
    // \x1b[\x20-\x2f]*[\x30-\x7e]
    let mut index = 1;
    while text
        .get(index)
        .is_some_and(|byte| (0x20..=0x2f).contains(byte))
    {
        index += 1;
    }
    if text
        .get(index)
        .is_some_and(|byte| (0x30..=0x7e).contains(byte))
    {
        return Some(index + 1);
    }
    None
}

/// Remove escape sequences and control characters that break display and transcripts; tabs and newlines stay.
pub fn sanitize_output(text: &str) -> String {
    if !text.chars().any(invalid_output) {
        return text.to_owned();
    }
    let bytes = text.as_bytes();
    let mut stripped = String::with_capacity(text.len());
    let mut index = 0;
    let mut kept = 0;
    while index < bytes.len() {
        if bytes[index] == 0x1b
            && let Some(length) = escape_sequence(&bytes[index..])
        {
            stripped.push_str(&text[kept..index]);
            index += length;
            kept = index;
            continue;
        }
        index += 1;
    }
    stripped.push_str(&text[kept..]);
    stripped.chars().filter(|&c| !invalid_output(c)).collect()
}

/// Bound `text` to whole lines within the limits: the first lines for `head`, the last lines for `tail`. The result is
/// an exact slice, trailing newline included. A single line longer than `maxBytes` is cut at the byte limit on a
/// character boundary.
pub fn bound_output(text: &str, limits: &OutputLimits) -> OutputSlice {
    let bytes = text.as_bytes();
    let (from, to) = match limits.retain {
        Retain::Head => head_range(bytes, limits),
        Retain::Tail => tail_range(bytes, limits),
    };
    let kept = &bytes[from..to];
    OutputSlice {
        text: text[from..to].to_owned(),
        bytes: kept.len(),
        dropped_bytes: bytes.len() - kept.len(),
        dropped_lines: line_count(bytes) - line_count(kept),
    }
}

fn index_of(bytes: &[u8], from: usize) -> Option<usize> {
    bytes
        .get(from..)?
        .iter()
        .position(|&byte| byte == NEWLINE)
        .map(|index| index + from)
}

/// `bytes.lastIndexOf(NEWLINE, from)`.
fn last_index_of(bytes: &[u8], from: usize) -> Option<usize> {
    if bytes.is_empty() {
        return None;
    }
    let end = from.min(bytes.len() - 1);
    bytes[..=end].iter().rposition(|&byte| byte == NEWLINE)
}

fn head_range(bytes: &[u8], limits: &OutputLimits) -> (usize, usize) {
    if limits.max_lines == 0 || limits.max_bytes == 0 {
        return (0, 0);
    }
    let mut end = bytes.len();
    let mut lines = 0;
    let mut next = index_of(bytes, 0);
    while let Some(index) = next {
        lines += 1;
        if lines == limits.max_lines {
            end = index + 1;
            break;
        }
        next = index_of(bytes, index + 1);
    }
    if end > limits.max_bytes {
        end = match last_index_of(bytes, limits.max_bytes - 1) {
            None => character_end(bytes, limits.max_bytes),
            Some(newline) => newline + 1,
        };
    }
    (0, end)
}

fn tail_range(bytes: &[u8], limits: &OutputLimits) -> (usize, usize) {
    if limits.max_lines == 0 || limits.max_bytes == 0 {
        return (bytes.len(), bytes.len());
    }
    // A trailing newline ends the last line rather than starting another.
    let last = bytes.len() as isize - if bytes.last() == Some(&NEWLINE) { 2 } else { 1 };
    let mut start = 0;
    let mut lines = 1;
    let mut next = if last < 0 {
        None
    } else {
        last_index_of(bytes, last as usize)
    };
    while let Some(index) = next {
        if lines == limits.max_lines {
            start = index + 1;
            break;
        }
        lines += 1;
        next = if index == 0 {
            None
        } else {
            last_index_of(bytes, index - 1)
        };
    }
    if bytes.len() - start > limits.max_bytes {
        let from = bytes.len() - limits.max_bytes;
        let newline = index_of(bytes, from.saturating_sub(1));
        // The first line starting inside the byte window, or a cut of the last line when it alone is too long.
        start = match newline {
            Some(newline) if newline + 1 < bytes.len() => newline + 1,
            _ => character_start(bytes, from),
        };
    }
    (start, bytes.len())
}

/// The last character boundary at or before `index`.
pub fn character_end(bytes: &[u8], index: usize) -> usize {
    let mut end = index;
    while end > 0 && (bytes.get(end).copied().unwrap_or(0) & 0xc0) == 0x80 {
        end -= 1;
    }
    end
}

/// The first character boundary at or after `index`.
fn character_start(bytes: &[u8], index: usize) -> usize {
    let mut start = index;
    while start < bytes.len() && (bytes[start] & 0xc0) == 0x80 {
        start += 1;
    }
    start
}

fn line_count(bytes: &[u8]) -> usize {
    if bytes.is_empty() {
        return 0;
    }
    let newlines = bytes.iter().filter(|&&byte| byte == NEWLINE).count();
    newlines + usize::from(bytes.last() != Some(&NEWLINE))
}

#[derive(Debug, Clone)]
struct Chunk {
    text: String,
    bytes: usize,
    newlines: usize,
}

/// A chunk of a stream: text, or bytes (`string | Uint8Array`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputChunk<'a> {
    Text(&'a str),
    Bytes(&'a [u8]),
}

/// Bounded running output of one stream, such as a tool call's or a process's. Accepting a chunk costs time
/// proportional to the chunk: head retention stops storing once the window is full, and tail retention drops stored
/// text the window no longer needs when it snapshots. Counts of the whole stream are kept so the dropped totals stay
/// exact.
#[derive(Debug)]
pub struct OutputBuffer {
    limits: OutputLimits,
    /// Decoder of byte chunks. A string chunk or a skip ends an incomplete character of earlier bytes (it becomes
    /// U+FFFD); the next byte chunk then starts a new character. Only a byte-order mark at the very start of the
    /// output is dropped, never a U+FEFF later in it.
    decoder: TextDecoder,
    started: bool,
    /// Stored chunks: for head the start of the stream, for tail a suffix that still contains the next window.
    chunks: Vec<Chunk>,
    stored_bytes: usize,
    stored_newlines: usize,
    full: bool,
    total_bytes: usize,
    total_newlines: usize,
    ends_with_newline: bool,
}

/// Why `OutputBuffer::push` refused a chunk.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("Skipped output requires tail retention")]
pub struct SkipRequiresTail;

impl OutputBuffer {
    pub fn new(limits: OutputLimits) -> Self {
        Self {
            limits,
            decoder: TextDecoder::new(TextDecoderOptions { ignore_bom: true }),
            started: false,
            chunks: Vec::new(),
            stored_bytes: 0,
            stored_newlines: 0,
            full: false,
            total_bytes: 0,
            total_newlines: 0,
            ends_with_newline: true,
        }
    }

    /// Bytes currently held; bounded by the limits plus one chunk.
    pub fn stored_bytes(&self) -> usize {
        self.stored_bytes
    }

    /// Accept a chunk; returns whether anything was accepted. `skipped` is output omitted right before the chunk,
    /// which must be more than the tail window by at least one byte or line; only tail retention accepts it.
    pub fn push(
        &mut self,
        chunk: OutputChunk<'_>,
        skipped: Option<OutputSkip>,
    ) -> Result<bool, SkipRequiresTail> {
        let is_text = matches!(chunk, OutputChunk::Text(_));
        // Bytes of an incomplete character from an earlier byte chunk come first.
        let pending = if is_text || skipped.is_some() {
            self.decoder.decode(&[], false)
        } else {
            String::new()
        };
        let mut text = match chunk {
            OutputChunk::Text(text) => text.to_owned(),
            OutputChunk::Bytes(bytes) => self.decoder.decode(bytes, true),
        };
        let first = !self.started && pending.is_empty() && skipped.is_none();
        if !pending.is_empty() || !text.is_empty() || skipped.is_some() {
            self.started = true;
        }
        if first && !is_text && text.starts_with('\u{feff}') {
            text.drain(..'\u{feff}'.len_utf8());
        }
        let Some(skipped) = skipped else {
            return Ok(self.accept(pending + &text));
        };
        if self.limits.retain != Retain::Tail {
            return Err(SkipRequiresTail);
        }
        self.accept(pending);
        self.skip(skipped);
        self.accept(text);
        Ok(true)
    }

    /// Count omitted output; nothing stored before it can be in the window once the text after it arrives.
    fn skip(&mut self, skipped: OutputSkip) {
        if skipped.bytes == 0 {
            return;
        }
        self.total_bytes += skipped.bytes;
        self.total_newlines += skipped.newlines;
        self.ends_with_newline = skipped.ends_with_newline;
        self.chunks.clear();
        self.stored_bytes = 0;
        self.stored_newlines = 0;
    }

    /// Flush an incomplete trailing character as a replacement character; call when the stream ends.
    pub fn end(&mut self) {
        let text = self.decoder.decode(&[], false);
        self.accept(text);
    }

    fn accept(&mut self, text: String) -> bool {
        if text.is_empty() {
            return false;
        }
        let bytes = text.len();
        let newlines = count_newlines(&text);
        self.total_bytes += bytes;
        self.total_newlines += newlines;
        self.ends_with_newline = text.ends_with('\n');
        if self.full {
            return true;
        }
        self.chunks.push(Chunk {
            text,
            bytes,
            newlines,
        });
        self.stored_bytes += bytes;
        self.stored_newlines += newlines;
        if self.limits.retain == Retain::Head {
            // Nothing past a full window is ever needed.
            self.full = self.stored_bytes > self.limits.max_bytes
                || self.stored_newlines >= self.limits.max_lines;
            return true;
        }
        // Drop leading chunks while the rest still holds more than a window: more than `maxBytes` bytes or `maxLines`
        // newlines, plus one, so the window's line start can still be found. Each chunk is dropped once.
        let mut drop = 0;
        while self.chunks.len() - drop > 1 {
            let first = &self.chunks[drop];
            let bytes_after = self.stored_bytes - first.bytes;
            let newlines_after = self.stored_newlines - first.newlines;
            if bytes_after <= self.limits.max_bytes + 1
                && newlines_after <= self.limits.max_lines + 1
            {
                break;
            }
            drop += 1;
            self.stored_bytes = bytes_after;
            self.stored_newlines = newlines_after;
        }
        self.chunks.drain(..drop);
        true
    }

    /// Retained, sanitized output and what the limits dropped from the whole stream.
    pub fn snapshot(&mut self) -> BoundedOutput {
        let stored = if self.chunks.len() == 1 {
            self.chunks[0].text.clone()
        } else {
            self.chunks
                .iter()
                .map(|chunk| chunk.text.as_str())
                .collect::<String>()
        };
        let kept = bound_output(&stored, &self.limits);
        let stored_lines = lines(
            self.stored_newlines,
            stored.is_empty() || stored.ends_with('\n'),
        );
        let kept_lines = stored_lines - kept.dropped_lines;
        // Tail windows never reach back before this one, but finding a later window's first line needs what precedes
        // it: keep the shortest suffix longer than the window by a byte or a line, as `accept` does.
        if self.limits.retain == Retain::Tail || self.chunks.len() > 1 {
            let text = if self.limits.retain == Retain::Tail {
                tail_margin(&stored, &self.limits)
            } else {
                stored.clone()
            };
            let bytes = if self.limits.retain == Retain::Tail {
                text.len()
            } else {
                self.stored_bytes
            };
            let newlines = count_newlines(&text);
            self.chunks = if text.is_empty() {
                Vec::new()
            } else {
                vec![Chunk {
                    text,
                    bytes,
                    newlines,
                }]
            };
            self.stored_bytes = bytes;
            self.stored_newlines = self.chunks.first().map_or(0, |chunk| chunk.newlines);
        }
        BoundedOutput {
            text: sanitize_output(&kept.text),
            dropped_bytes: self.total_bytes - kept.bytes,
            dropped_lines: lines(self.total_newlines, self.ends_with_newline) - kept_lines,
        }
    }
}

/// The shortest suffix of `text` with more than `maxBytes` bytes or more than `maxLines` newlines, or all of it. The
/// tail window of any text that ends with this suffix, followed by anything, is the same as of `text` followed by it.
fn tail_margin(text: &str, limits: &OutputLimits) -> String {
    let bytes = text.as_bytes();
    let byte_start = if bytes.len() > limits.max_bytes {
        character_end(bytes, bytes.len() - limits.max_bytes - 1)
    } else {
        0
    };
    let mut line_start = 0;
    let mut newlines = 0;
    let mut next = last_index_of(bytes, usize::MAX);
    while let Some(index) = next {
        newlines += 1;
        if newlines > limits.max_lines {
            line_start = index;
            break;
        }
        if index == 0 {
            break;
        }
        next = last_index_of(bytes, index - 1);
    }
    let start = byte_start.max(line_start);
    if start == 0 {
        text.to_owned()
    } else {
        text[start..].to_owned()
    }
}

/// Lines of text with `newlines` newlines; a final unterminated line counts.
fn lines(newlines: usize, terminated: bool) -> usize {
    newlines + usize::from(!terminated)
}

/// UTF-8 byte length of `content`. Upstream counts a lone surrogate as U+FFFD, three bytes; a Rust string holds
/// none, so this is the string's length in bytes.
pub fn utf8_byte_length(content: &str) -> usize {
    content.len()
}

fn count_newlines(text: &str) -> usize {
    text.bytes().filter(|&byte| byte == NEWLINE).count()
}

/// Each progress commit also buys a pause proportional to what it wrote.
pub const PROGRESS_BYTES_PER_SECOND: f64 = 100.0 * 1024.0;

/// The callback of a progress timer.
pub type TimerCallback = Box<dyn FnOnce() + Send>;
/// Disarms a progress timer.
pub type Disarm = Box<dyn FnOnce() + Send>;

/// The clock and timer progress commits pace on.
#[derive(Clone)]
pub struct ProgressClock {
    pub now: Arc<dyn Fn() -> f64 + Send + Sync>,
    /// Call `callback` once after about `delayMs`; returns a function that disarms it.
    pub set_timer: Arc<dyn Fn(TimerCallback, f64) -> Disarm + Send + Sync>,
}

impl ProgressClock {
    /// `SYSTEM_CLOCK`: `Date.now` and `setTimeout` on the current tokio runtime; on a thread with none, the timer
    /// sleeps on a thread of its own, as `setTimeout` always fires.
    pub fn system() -> Self {
        Self {
            now: Arc::new(pi_js::globals::date_now),
            set_timer: Arc::new(|callback, delay_ms| {
                let delay = std::time::Duration::from_secs_f64(delay_ms.max(1.0) / 1000.0);
                if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                    let handle = runtime.spawn(async move {
                        tokio::time::sleep(delay).await;
                        callback();
                    });
                    return Box::new(move || handle.abort());
                }
                // The disarm wakes the thread, which then ends and drops the callback, as `clearTimeout` releases
                // it at once. A disarm dropped uncalled leaves the timer armed.
                let (disarm, disarmed) = std::sync::mpsc::channel::<()>();
                std::thread::spawn(move || {
                    let deadline = std::time::Instant::now() + delay;
                    match disarmed.recv_timeout(delay) {
                        Ok(()) => return,
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                            std::thread::sleep(
                                deadline.saturating_duration_since(std::time::Instant::now()),
                            );
                        }
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                            if disarmed.try_recv().is_ok() {
                                return;
                            }
                        }
                    }
                    callback();
                });
                Box::new(move || {
                    let _ = disarm.send(());
                })
            }),
        }
    }
}

/// A waiter of `Progress::mark_and_wait`, settled with the commit that includes its change.
pub type ProgressWaiter = oneshot::Sender<Result<(), AbortReason>>;

/// What `Progress` writes with: one commit, resolving with the bytes it wrote.
pub type ProgressWrite =
    Box<dyn Fn() -> BoxFuture<'static, Result<usize, AbortReason>> + Send + Sync>;

/// What `Progress` reports a failed write to. An `Err` is upstream's throw from `onError`: it rejects the commit, so the
/// `stop()` that waits for that commit fails with it.
pub type ProgressOnError = Box<dyn Fn(AbortReason) -> Result<(), AbortReason> + Send + Sync>;

/// The commit in flight: `Err` when `onError` threw.
type InFlight = Shared<BoxFuture<'static, Result<(), AbortReason>>>;

struct ProgressState {
    waiters: Vec<ProgressWaiter>,
    timer: Option<ArmedTimer>,
    /// The id of the last timer armed.
    timer_id: u64,
    in_flight: Option<InFlight>,
    next_at: f64,
    dirty: bool,
    stopped: bool,
}

/// A timer of `Progress`: its id, and the function that disarms it once the host returned one.
struct ArmedTimer {
    id: u64,
    disarm: Option<Disarm>,
}

/// Adaptive progress commits: the first change after an idle period commits at once; each commit then delays the
/// next by at least `minIntervalMs` and by its written size at 100 KiB/s. At most one commit is in flight; changes
/// made meanwhile coalesce into the next one. Paces on `clock`, by default `Date.now` and `setTimeout`.
pub struct Progress {
    write: ProgressWrite,
    on_error: ProgressOnError,
    min_interval_ms: f64,
    clock: ProgressClock,
    /// Where writes run; `None`: on the runtime of the thread that marks.
    spawn: Option<Spawn>,
    state: Mutex<ProgressState>,
}

impl Progress {
    pub fn new(
        write: ProgressWrite,
        on_error: ProgressOnError,
        min_interval_ms: f64,
        clock: Option<ProgressClock>,
    ) -> Arc<Self> {
        Self::create(write, on_error, min_interval_ms, clock, None)
    }

    /// Rust only: a Progress whose writes `spawn` runs, such as on a Session's core, whatever thread marks. A spawner
    /// that drops a write (its event loop stopped) leaves it in flight for good, as a promise on a stopped event loop
    /// never settles: the waiters of that commit and a `stop()` that waits for it stay pending, and no later commit
    /// starts.
    pub fn with_spawn(
        write: ProgressWrite,
        on_error: ProgressOnError,
        min_interval_ms: f64,
        clock: Option<ProgressClock>,
        spawn: Spawn,
    ) -> Arc<Self> {
        Self::create(write, on_error, min_interval_ms, clock, Some(spawn))
    }

    fn create(
        write: ProgressWrite,
        on_error: ProgressOnError,
        min_interval_ms: f64,
        clock: Option<ProgressClock>,
        spawn: Option<Spawn>,
    ) -> Arc<Self> {
        Arc::new(Self {
            write,
            on_error,
            min_interval_ms,
            clock: clock.unwrap_or_else(ProgressClock::system),
            spawn,
            state: Mutex::new(ProgressState {
                waiters: Vec::new(),
                timer: None,
                timer_id: 0,
                in_flight: None,
                next_at: 0.0,
                dirty: false,
                stopped: false,
            }),
        })
    }

    /// Schedule a commit.
    pub fn mark(self: &Arc<Self>) {
        self.state.lock().dirty = true;
        self.schedule();
    }

    /// Schedule a commit; the future settles with the commit that includes this change. A waiter no commit settles
    /// (its write was dropped unrun, or the Progress was dropped) stays pending, as upstream's unresolved promise.
    pub fn mark_and_wait(self: &Arc<Self>) -> BoxFuture<'static, Result<(), AbortReason>> {
        let (sender, receiver) = oneshot::channel();
        self.state.lock().waiters.push(sender);
        self.mark();
        settled_or_pending(receiver)
    }

    /// Stop committing and wait for the commit in flight; returns the waiters the final commit must settle. Fails
    /// when the commit in flight failed and `onError` threw.
    ///
    /// Stopping and disarming the timer happen in the call, as the async function runs up to its first `await`; the
    /// future waits for the commit.
    pub fn stop(self: &Arc<Self>) -> BoxFuture<'static, Result<Vec<ProgressWaiter>, AbortReason>> {
        let (timer, in_flight) = {
            let mut state = self.state.lock();
            state.stopped = true;
            (state.timer.take(), state.in_flight.clone())
        };
        if let Some(disarm) = timer.and_then(|timer| timer.disarm) {
            disarm();
        }
        let progress = self.clone();
        async move {
            if let Some(in_flight) = in_flight {
                in_flight.await?;
            }
            Ok(std::mem::take(&mut progress.state.lock().waiters))
        }
        .boxed()
    }

    // Upstream runs on one thread. Here a timer and the tool may mark at once, so the checks and the claim of the timer
    // or of the write happen under one lock: at most one timer is armed and one write in flight.
    fn schedule(self: &Arc<Self>) {
        let mut state = self.state.lock();
        if state.stopped || state.timer.is_some() || state.in_flight.is_some() {
            return;
        }
        let wait = state.next_at - (self.clock.now)();
        if wait <= 0.0 {
            self.flush(state);
            return;
        }
        state.timer_id += 1;
        let id = state.timer_id;
        // The timer holds the slot while the host arms it, so a reentrant mark arms no second one.
        state.timer = Some(ArmedTimer { id, disarm: None });
        drop(state);
        // The pending timer keeps the Progress, as upstream's closure does, so a commit it paces is written even when
        // every other handle is gone; `stop` disarms it.
        let progress = self.clone();
        let disarm = (self.clock.set_timer)(
            Box::new(move || {
                {
                    let mut state = progress.state.lock();
                    if state.timer.as_ref().is_none_or(|timer| timer.id != id) {
                        // `stop` disarmed this timer while it fired.
                        return;
                    }
                    state.timer = None;
                }
                // Checks the clock again: a timer that fires early waits for the rest.
                progress.schedule();
            }),
            wait,
        );
        let mut state = self.state.lock();
        match &mut state.timer {
            Some(timer) if timer.id == id => timer.disarm = Some(disarm),
            // It fired already, or `stop` took it before it could be disarmed.
            _ => {
                drop(state);
                disarm();
            }
        }
    }

    fn flush(self: &Arc<Self>, mut state: MutexGuard<'_, ProgressState>) {
        if state.stopped || !state.dirty {
            return;
        }
        // Without a spawner and a runtime nothing could run the write; the change stays dirty for the next mark.
        let spawn: Spawn = match &self.spawn {
            Some(spawn) => spawn.clone(),
            None => match tokio::runtime::Handle::try_current() {
                Ok(runtime) => Arc::new(move |task| drop(runtime.spawn(task))),
                Err(_) => return,
            },
        };
        state.dirty = false;
        let waiters = std::mem::take(&mut state.waiters);
        let (done, finished) = oneshot::channel::<Result<(), AbortReason>>();
        // A write its spawner dropped stays in flight for good.
        let in_flight: InFlight = settled_or_pending(finished).shared();
        state.in_flight = Some(in_flight);
        drop(state);
        let started = (self.clock.now)();
        let write = (self.write)();
        let progress = self.clone();
        let task = async move {
            let settled = match write.await {
                Ok(bytes) => {
                    let pause = progress
                        .min_interval_ms
                        .max(bytes as f64 * 1000.0 / PROGRESS_BYTES_PER_SECOND);
                    progress.state.lock().next_at = started + pause;
                    for waiter in waiters {
                        let _ = waiter.send(Ok(()));
                    }
                    Ok(())
                }
                Err(error) => {
                    progress.state.lock().next_at = started + progress.min_interval_ms;
                    for waiter in waiters {
                        let _ = waiter.send(Err(error.clone()));
                    }
                    (progress.on_error)(error)
                }
            };
            let dirty = {
                let mut state = progress.state.lock();
                state.in_flight = None;
                state.dirty
            };
            let _ = done.send(settled);
            if dirty {
                progress.schedule();
            }
        }
        .boxed();
        spawn(task);
    }
}

/// What `receiver` settles with; a dropped sender settled nothing, so the future stays pending, as a promise whose
/// resolvers are gone.
fn settled_or_pending(
    receiver: oneshot::Receiver<Result<(), AbortReason>>,
) -> BoxFuture<'static, Result<(), AbortReason>> {
    async move {
        match receiver.await {
            Ok(settled) => settled,
            Err(oneshot::Canceled) => std::future::pending().await,
        }
    }
    .boxed()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pretty_assertions::assert_eq;

    use super::*;

    #[tokio::test]
    async fn a_pending_progress_timer_keeps_its_progress_until_it_wrote() {
        let writes = Arc::new(AtomicUsize::new(0));
        let now = Arc::new(AtomicUsize::new(0));
        let timers: Arc<Mutex<Vec<TimerCallback>>> = Arc::default();
        let progress = {
            let writes = writes.clone();
            let now = now.clone();
            let timers = timers.clone();
            Progress::new(
                Box::new(move || {
                    writes.fetch_add(1, Ordering::SeqCst);
                    async { Ok(0) }.boxed()
                }),
                Box::new(|_| Ok(())),
                1000.0,
                Some(ProgressClock {
                    now: Arc::new(move || now.load(Ordering::SeqCst) as f64),
                    set_timer: Arc::new(move |callback, _| {
                        timers.lock().push(callback);
                        Box::new(|| {})
                    }),
                }),
            )
        };
        // The first change commits at once; the second waits for the timer.
        progress.mark_and_wait().await.unwrap();
        progress.mark();
        assert_eq!(writes.load(Ordering::SeqCst), 1);
        let weak = Arc::downgrade(&progress);
        drop(progress);
        // Upstream's timer closes over the Progress, so the pending commit is still written.
        assert!(weak.upgrade().is_some());
        now.store(1000, Ordering::SeqCst);
        let callback = timers.lock().pop().unwrap();
        callback();
        assert_eq!(writes.load(Ordering::SeqCst), 2);
        // Once the write settled, nothing keeps it.
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        assert!(weak.upgrade().is_none());
    }

    fn counting_write(writes: &Arc<AtomicUsize>) -> ProgressWrite {
        let writes = writes.clone();
        Box::new(move || {
            writes.fetch_add(1, Ordering::SeqCst);
            async { Ok(0) }.boxed()
        })
    }

    /// A mark on a thread with no runtime starts no write, as nothing could run it, and does not panic; the change
    /// stays dirty, and the next mark on a runtime commits it.
    #[test]
    fn a_progress_without_a_spawner_marked_without_a_runtime_writes_once_marked_on_one() {
        let writes = Arc::new(AtomicUsize::new(0));
        let progress = Progress::new(counting_write(&writes), Box::new(|_| Ok(())), 0.0, None);
        let marking = progress.clone();
        std::thread::spawn(move || marking.mark())
            .join()
            .expect("a mark without a runtime does not panic");
        assert_eq!(writes.load(Ordering::SeqCst), 0);
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async { progress.mark_and_wait().await })
            .unwrap();
        assert_eq!(writes.load(Ordering::SeqCst), 1);
    }

    /// A Progress with a spawner writes where it spawns, whatever thread marks, as upstream's write runs on its event
    /// loop.
    #[test]
    fn a_progress_with_a_spawner_writes_where_it_spawns_whatever_thread_marks() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .build()
            .unwrap();
        let handle = runtime.handle().clone();
        let writes = Arc::new(AtomicUsize::new(0));
        let progress = Progress::with_spawn(
            counting_write(&writes),
            Box::new(|_| Ok(())),
            0.0,
            None,
            Arc::new(move |task| drop(handle.spawn(task))),
        );
        let waiter = std::thread::spawn(move || progress.mark_and_wait())
            .join()
            .expect("a mark without a runtime does not panic");
        runtime.block_on(waiter).unwrap();
        assert_eq!(writes.load(Ordering::SeqCst), 1);
    }

    /// `SYSTEM_CLOCK`'s timer fires on a thread with no runtime, as `setTimeout` always does.
    #[test]
    fn the_system_timer_fires_without_a_runtime() {
        let (fired, fires) = std::sync::mpsc::channel();
        let _disarm = (ProgressClock::system().set_timer)(
            Box::new(move || {
                let _ = fired.send(());
            }),
            1.0,
        );
        fires.recv().expect("the timer fired");
    }

    /// Sends on its channel when dropped.
    struct DropSignal(std::sync::mpsc::Sender<()>);

    impl Drop for DropSignal {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }

    /// `clearTimeout` releases a timer and its callback at once: a disarmed `SYSTEM_CLOCK` timer on a thread with no
    /// runtime ends its thread and drops its callback long before its delay of a minute.
    #[test]
    fn a_disarmed_system_timer_without_a_runtime_drops_its_callback_at_once() {
        let (dropped, drops) = std::sync::mpsc::channel();
        let captured = Arc::new(DropSignal(dropped));
        let weak = Arc::downgrade(&captured);
        let disarm = (ProgressClock::system().set_timer)(
            Box::new(move || {
                let _captured = captured;
                panic!("a disarmed timer does not fire");
            }),
            60_000.0,
        );
        disarm();
        drops
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the disarmed timer dropped its callback");
        assert!(weak.upgrade().is_none());
    }

    /// A disarm dropped uncalled leaves the timer armed, as losing `clearTimeout`'s handle does not clear the timer.
    #[test]
    fn a_system_timer_whose_disarm_is_dropped_still_fires_without_a_runtime() {
        let (fired, fires) = std::sync::mpsc::channel();
        drop((ProgressClock::system().set_timer)(
            Box::new(move || {
                let _ = fired.send(());
            }),
            1.0,
        ));
        fires.recv().expect("the timer fired");
    }

    /// A write its spawner drops (the spawner's event loop stopped) never ran: its waiter and the `stop()` that
    /// waits for it stay pending, as promises of a stopped event loop, instead of reporting a commit that never ran.
    #[tokio::test]
    async fn a_write_its_spawner_drops_leaves_its_waiters_and_stop_pending() {
        let writes = Arc::new(AtomicUsize::new(0));
        let progress = Progress::with_spawn(
            counting_write(&writes),
            Box::new(|_| Ok(())),
            0.0,
            None,
            Arc::new(drop),
        );
        let mut waiter = progress.mark_and_wait();
        assert_eq!(writes.load(Ordering::SeqCst), 1);
        assert!((&mut waiter).now_or_never().is_none());
        let mut stopped = progress.stop();
        assert!((&mut stopped).now_or_never().is_none());
        let settled = tokio::time::timeout(
            std::time::Duration::from_millis(50),
            futures::future::select(waiter, stopped),
        )
        .await;
        assert!(settled.is_err(), "neither the waiter nor stop() settles");
    }

    fn limits(max_bytes: usize, max_lines: usize, retain: Retain) -> OutputLimits {
        OutputLimits {
            max_bytes,
            max_lines,
            retain,
        }
    }

    #[test]
    fn bound_output_keeps_whole_lines_at_either_end() {
        let head = bound_output("a\nb\nc\n", &limits(100, 2, Retain::Head));
        assert_eq!(
            (head.text.as_str(), head.dropped_lines, head.dropped_bytes),
            ("a\nb\n", 1, 2)
        );
        let tail = bound_output("a\nb\nc\n", &limits(100, 2, Retain::Tail));
        assert_eq!(
            (tail.text.as_str(), tail.dropped_lines, tail.dropped_bytes),
            ("b\nc\n", 1, 2)
        );
        let cut = bound_output("héllo", &limits(2, 10, Retain::Head));
        assert_eq!(cut.text, "h");
    }

    #[test]
    fn sanitize_output_strips_escapes_and_controls() {
        assert_eq!(sanitize_output("\x1b[31mred\x1b[0m\tok\n\x07"), "red\tok\n");
        assert_eq!(sanitize_output("\x1b]0;title\x07x"), "x");
    }

    #[test]
    fn output_buffer_counts_what_the_tail_window_drops() {
        let mut buffer = OutputBuffer::new(limits(1000, 2, Retain::Tail));
        for line in ["1\n", "2\n", "3\n", "4\n"] {
            buffer.push(OutputChunk::Text(line), None).unwrap();
        }
        let snapshot = buffer.snapshot();
        assert_eq!(snapshot.text, "3\n4\n");
        assert_eq!((snapshot.dropped_lines, snapshot.dropped_bytes), (2, 4));
        let mut bytes = OutputBuffer::new(limits(1000, 10, Retain::Head));
        let euro = "€".as_bytes();
        bytes.push(OutputChunk::Bytes(&euro[..1]), None).unwrap();
        bytes.push(OutputChunk::Bytes(&euro[1..]), None).unwrap();
        assert_eq!(bytes.snapshot().text, "€");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn progress_keeps_one_write_in_flight_when_threads_mark_at_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let running = Arc::new(AtomicUsize::new(0));
        let most = Arc::new(AtomicUsize::new(0));
        let writes = Arc::new(AtomicUsize::new(0));
        let write: ProgressWrite = {
            let (running, most, writes) = (running.clone(), most.clone(), writes.clone());
            Box::new(move || {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                writes.fetch_add(1, Ordering::SeqCst);
                let running = running.clone();
                async move {
                    tokio::task::yield_now().await;
                    running.fetch_sub(1, Ordering::SeqCst);
                    Ok(0)
                }
                .boxed()
            })
        };
        let progress = Progress::new(write, Box::new(|_| Ok(())), 0.0, None);
        let runtime = tokio::runtime::Handle::current();
        let markers: Vec<_> = (0..8)
            .map(|_| {
                let progress = progress.clone();
                let runtime = runtime.clone();
                std::thread::spawn(move || {
                    // A Progress without a spawner writes on the marking thread's runtime.
                    let _runtime = runtime.enter();
                    for _ in 0..500 {
                        progress.mark();
                    }
                })
            })
            .collect();
        for marker in markers {
            marker.join().unwrap();
        }
        let waiter = progress.mark_and_wait();
        waiter.await.unwrap();
        progress.stop().await.unwrap();
        assert!(writes.load(Ordering::SeqCst) >= 1);
        assert_eq!(most.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn progress_stop_fails_when_on_error_throws() {
        let thrown = AbortReason::value("report failed");
        let progress = Progress::new(
            Box::new(|| futures::future::ready(Err(AbortReason::value("commit failed"))).boxed()),
            Box::new({
                let thrown = thrown.clone();
                move |_| Err(thrown.clone())
            }),
            100.0,
            None,
        );
        let waiter = progress.mark_and_wait();
        let stopped = progress.stop();
        let error = stopped.await.unwrap_err();
        assert!(error.ptr_eq(&thrown));
        // The waiter was rejected with the commit's error, before `onError` threw.
        assert_eq!(
            waiter.await.unwrap_err().to_string(),
            "commit failed".to_owned()
        );
    }

    #[test]
    fn output_buffer_joins_a_lone_lead_byte_with_the_next_chunk() {
        // E0 and F0 admit a narrower range of second bytes than other leads; alone, they are still a valid prefix.
        for character in ["\u{905}", "\u{1f600}"] {
            let mut buffer = OutputBuffer::new(limits(1000, 10, Retain::Head));
            let bytes = character.as_bytes();
            buffer.push(OutputChunk::Bytes(&bytes[..1]), None).unwrap();
            buffer.push(OutputChunk::Bytes(&bytes[1..]), None).unwrap();
            assert_eq!(buffer.snapshot().text, character);
        }
    }
}
