//! Port of packages/ai/src/utils/event-stream.ts at upstream 0b251093e.
//!
//! Deviations:
//! - An [`EventStream`] is a handle: clones share one queue, so a producer pushes into a clone while consumers
//!   iterate. Each [`EventStream::iter`] is one of upstream's `[Symbol.asyncIterator]()` generators: iterators share
//!   the queue, and each event goes to one of them. [`EventStreamIterator::next`] registers its waiter when called,
//!   as calling a generator's `next()` runs it up to its `await`; the iterator is also a `futures::Stream`.
//! - A JavaScript promise keeps its value whether or not anyone awaits it; a Rust future that is dropped, for example
//!   when it loses a `select!`, would lose the event it took. A `next()` future or an iterator dropped before it
//!   returned its event gives the event back: to the oldest waiting consumer, or to the front of the queue.
//! - Events are values: a partial is a clone of the provider's message, not the same object. The clone shares the text,
//!   thinking, signatures and tool call arguments a stream grows (types.rs, `SharedText` and `ToolCallArguments`), so
//!   it costs the number of content blocks, not their length, and a stream costs time and memory linear in its
//!   length as upstream's does. A partial keeps the state at its event, where upstream's shows the latest.
//! - The final message is timed in the event before it is queued; upstream sets `durationMs`
//!   on the message object the caller passed. Read it from the delivered event or from `result()`.
//! - The monotonic clock is `tokio::time::Instant`, so tests with a paused clock control it, unless a runner replaced
//!   `performance.now()` (`pi_js::globals`).
//! - `lazyStream` and `LazyStreamObserver` come from packages/ai/src/api/lazy.ts, which sync/paths.toml leaves out as
//!   a JavaScript lazy-loading shim (`lazyApi`). telemetry.ts and models.ts need them, so they are at the end of this
//!   file, and a partial row of sync/paths.toml maps them and the helpers they use to it. A source is a
//!   [`LazySource`]: a stream of events and, when the source has one, its `result()`.

use std::collections::VecDeque;
use std::error::Error;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::future::BoxFuture;
use futures::stream::{BoxStream, Stream, StreamExt};
use parking_lot::Mutex;
use pi_js::AbortReason;
use pi_js::abort::AbortSignal;
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;

use crate::types::{
    AssistantMessage, AssistantMessageEvent, AssistantRole, Model, StopReason, Usage, UsageCost,
};

struct FifoQueue<T> {
    items: VecDeque<T>,
}

impl<T> FifoQueue<T> {
    fn new() -> Self {
        Self {
            items: VecDeque::new(),
        }
    }

    fn len(&self) -> usize {
        self.items.len()
    }

    fn enqueue(&mut self, value: T) {
        self.items.push_back(value);
    }

    fn dequeue(&mut self) -> Option<T> {
        self.items.pop_front()
    }

    /// Puts back a value [`FifoQueue::dequeue`] returned, so it is the next one out again.
    fn requeue(&mut self, value: T) {
        self.items.push_front(value);
    }
}

/// A consumer waiting for the next event: `Some(event)`, or `None` when the stream ended.
type Waiter<T> = oneshot::Sender<Option<T>>;

struct EventStreamState<T> {
    queue: FifoQueue<T>,
    waiting: FifoQueue<Waiter<T>>,
    done: bool,
}

impl<T> EventStreamState<T> {
    /// Hands `event` to the oldest consumer still waiting, if any; returns it when none is. A consumer that stopped
    /// waiting (its future was dropped) passes the event on to the next one.
    fn deliver(&mut self, mut event: T) -> Option<T> {
        while let Some(waiter) = self.waiting.dequeue() {
            match waiter.send(Some(event)) {
                Ok(()) => return None,
                Err(Some(returned)) => event = returned,
                Err(None) => unreachable!("an event was sent"),
            }
        }
        Some(event)
    }

    /// An event a consumer took and dropped before returning it. A consumer waits only while the queue is empty, so
    /// handing it to a waiting consumer or putting it at the queue's front keeps it ahead of every later event.
    fn give_back(&mut self, event: T) {
        if let Some(event) = self.deliver(event) {
            self.queue.requeue(event);
        }
    }
}

type IsComplete<T> = Box<dyn Fn(&T) -> bool + Send + Sync>;
type ExtractResult<T, R> = Box<dyn Fn(&T) -> R + Send + Sync>;

struct EventStreamInner<T, R> {
    state: Mutex<EventStreamState<T>>,
    /// The final result once resolved; the first resolution wins, as a promise resolves once.
    final_result: watch::Sender<Option<R>>,
    is_complete: IsComplete<T>,
    extract_result: ExtractResult<T, R>,
}

/// Generic event stream for async iteration.
pub struct EventStream<T, R = T> {
    inner: Arc<EventStreamInner<T, R>>,
}

impl<T, R> Clone for EventStream<T, R> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T: Send + 'static, R: Clone + Send + Sync + 'static> EventStream<T, R> {
    pub fn new(
        is_complete: impl Fn(&T) -> bool + Send + Sync + 'static,
        extract_result: impl Fn(&T) -> R + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(EventStreamInner {
                state: Mutex::new(EventStreamState {
                    queue: FifoQueue::new(),
                    waiting: FifoQueue::new(),
                    done: false,
                }),
                final_result: watch::channel(None).0,
                is_complete: Box::new(is_complete),
                extract_result: Box::new(extract_result),
            }),
        }
    }

    fn resolve_final_result(&self, result: R) {
        self.inner.final_result.send_if_modified(|value| {
            if value.is_some() {
                return false;
            }
            *value = Some(result);
            true
        });
    }

    /// Whether the stream completed or ended (upstream's protected `done`).
    pub fn is_done(&self) -> bool {
        self.inner.state.lock().done
    }

    pub fn push(&self, event: T) {
        let mut state = self.inner.state.lock();
        if state.done {
            return;
        }

        if (self.inner.is_complete)(&event) {
            state.done = true;
            self.resolve_final_result((self.inner.extract_result)(&event));
        }

        // Deliver to waiting consumer or queue it
        if let Some(event) = state.deliver(event) {
            state.queue.enqueue(event);
        }
    }

    pub fn end(&self, result: Option<R>) {
        let mut state = self.inner.state.lock();
        state.done = true;
        if let Some(result) = result {
            self.resolve_final_result(result);
        }
        // Notify all waiting consumers that we're done
        while state.waiting.len() > 0 {
            let waiter = state.waiting.dequeue().expect("the queue has a waiter");
            let _ = waiter.send(None);
        }
    }

    /// Upstream's `[Symbol.asyncIterator]()`.
    pub fn iter(&self) -> EventStreamIterator<T, R> {
        EventStreamIterator {
            inner: self.inner.clone(),
            pending: None,
        }
    }

    /// The final result: the result of the completing event, or the one passed to `end()`. Never resolves for a
    /// stream ended without one.
    pub fn result(&self) -> impl Future<Output = R> + Send + 'static {
        let mut receiver = self.inner.final_result.subscribe();
        async move {
            let resolved = match receiver.wait_for(Option::is_some).await {
                Ok(value) => value.clone(),
                Err(_) => None,
            };
            match resolved {
                Some(result) => result,
                // Every handle is gone without a result: a promise that never settles.
                None => std::future::pending().await,
            }
        }
    }
}

enum Next<T> {
    /// Taken from the queue: `Some(event)`, or `None` when the stream was done and drained.
    Ready(Option<T>),
    Waiting(oneshot::Receiver<Option<T>>),
}

/// One call of upstream's generator `next()`: the event it took, or its waiter. Dropped before it returned its event,
/// it gives the event back to the stream, so a future that loses a `select!` loses nothing.
pub struct NextEvent<T, R = T> {
    inner: Arc<EventStreamInner<T, R>>,
    /// `None` once the event was returned.
    next: Option<Next<T>>,
}

// The event is moved out, never pinned.
impl<T, R> Unpin for NextEvent<T, R> {}

impl<T, R> Future for NextEvent<T, R> {
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let event = match self.next.as_mut() {
            Some(Next::Ready(event)) => event.take(),
            Some(Next::Waiting(receiver)) => match Pin::new(receiver).poll(cx) {
                Poll::Ready(event) => event.ok().flatten(),
                Poll::Pending => return Poll::Pending,
            },
            None => panic!("NextEvent polled after it returned"),
        };
        self.next = None;
        Poll::Ready(event)
    }
}

impl<T, R> Drop for NextEvent<T, R> {
    fn drop(&mut self) {
        let event = match self.next.take() {
            Some(Next::Ready(event)) => event,
            Some(Next::Waiting(mut receiver)) => {
                // Closed, the waiter takes no event a later push would send; one sent already is still there.
                receiver.close();
                receiver.try_recv().ok().flatten()
            }
            None => None,
        };
        if let Some(event) = event {
            self.inner.state.lock().give_back(event);
        }
    }
}

/// One consumer of an [`EventStream`].
pub struct EventStreamIterator<T, R = T> {
    inner: Arc<EventStreamInner<T, R>>,
    /// The waiter of a poll that returned `Pending`; the next poll or `next()` continues it.
    pending: Option<NextEvent<T, R>>,
}

impl<T, R> EventStreamIterator<T, R> {
    /// The next event, or `None` once the stream is done and drained. The event is taken, or the waiter registered,
    /// now, before the returned future is first polled.
    #[expect(
        clippy::should_implement_trait,
        reason = "upstream's async iterator next(); the iterator is a futures Stream too"
    )]
    pub fn next(&mut self) -> NextEvent<T, R> {
        if let Some(pending) = self.pending.take() {
            return pending;
        }
        let next = {
            let mut state = self.inner.state.lock();
            if let Some(event) = state.queue.dequeue() {
                Next::Ready(Some(event))
            } else if state.done {
                Next::Ready(None)
            } else {
                let (sender, receiver) = oneshot::channel();
                state.waiting.enqueue(sender);
                Next::Waiting(receiver)
            }
        };
        NextEvent {
            inner: self.inner.clone(),
            next: Some(next),
        }
    }
}

impl<T, R> Stream for EventStreamIterator<T, R> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();
        let mut next = this.next();
        match Pin::new(&mut next).poll(cx) {
            Poll::Ready(event) => Poll::Ready(event),
            Poll::Pending => {
                this.pending = Some(next);
                Poll::Pending
            }
        }
    }
}

/// `Date.now()`.
fn date_now() -> f64 {
    pi_js::globals::date_now()
}

/// A point of the monotonic clock (`performance.now()`): tokio's, or the replaced global's (`pi_js::globals`).
#[derive(Clone, Copy)]
enum Monotonic {
    Tokio(Instant),
    Global(f64),
}

impl Monotonic {
    fn now() -> Self {
        match pi_js::globals::replaced() {
            Some(globals) => Self::Global(globals.performance_now()),
            None => Self::Tokio(Instant::now()),
        }
    }

    fn elapsed_ms(&self) -> f64 {
        match self {
            Self::Tokio(start) => start.elapsed().as_nanos() as f64 / 1e6,
            Self::Global(start) => pi_js::globals::performance_now() - start,
        }
    }
}

/// Event stream of one assistant response. It also times the response: the final message (`done` or `error` event, or
/// the result passed to `end()`) gets `durationMs`, measured with a monotonic clock from the stream's creation, unless
/// the message already has one or its `timestamp` predates the stream. A stream that forwards a response which started
/// elsewhere, such as a deferred result fetched later, therefore leaves it untimed.
#[derive(Clone)]
pub struct AssistantMessageEventStream {
    stream: EventStream<AssistantMessageEvent, AssistantMessage>,
    started_at: f64,
    started_at_monotonic: Monotonic,
}

impl Default for AssistantMessageEventStream {
    fn default() -> Self {
        Self::new()
    }
}

impl AssistantMessageEventStream {
    pub fn new() -> Self {
        Self {
            stream: EventStream::new(
                |event| {
                    matches!(
                        event,
                        AssistantMessageEvent::Done { .. } | AssistantMessageEvent::Error { .. }
                    )
                },
                |event| match event {
                    AssistantMessageEvent::Done { message, .. } => message.clone(),
                    AssistantMessageEvent::Error { error, .. } => error.clone(),
                    _ => unreachable!("Unexpected event type for final result"),
                },
            ),
            started_at: date_now(),
            started_at_monotonic: Monotonic::now(),
        }
    }

    pub fn push(&self, mut event: AssistantMessageEvent) {
        self.time_event(&mut event);
        self.stream.push(event);
    }

    /// Times the final message of a `done` or `error` event, as `push` does.
    fn time_event(&self, event: &mut AssistantMessageEvent) {
        match event {
            AssistantMessageEvent::Done { message, .. } => self.time(message),
            AssistantMessageEvent::Error { error, .. } => self.time(error),
            _ => {}
        }
    }

    pub fn end(&self, result: Option<AssistantMessage>) {
        let mut result = result;
        if let Some(result) = &mut result {
            self.time(result);
        }
        self.stream.end(result);
    }

    pub fn is_done(&self) -> bool {
        self.stream.is_done()
    }

    pub fn iter(&self) -> EventStreamIterator<AssistantMessageEvent, AssistantMessage> {
        self.stream.iter()
    }

    pub fn result(&self) -> impl Future<Output = AssistantMessage> + Send + 'static {
        self.stream.result()
    }

    fn time(&self, message: &mut AssistantMessage) {
        if self.stream.is_done()
            || message.duration_ms.is_some()
            || message.timestamp < self.started_at
        {
            return;
        }
        let elapsed = self.started_at_monotonic.elapsed_ms();
        message.duration_ms = Some(elapsed.round().max(0.0));
    }
}

/// Factory function for AssistantMessageEventStream (for use in extensions)
pub fn create_assistant_message_event_stream() -> AssistantMessageEventStream {
    AssistantMessageEventStream::new()
}

// From packages/ai/src/api/lazy.ts. sync/paths.toml maps the declarations marked below to this file, so the sync
// follows upstream's changes to them.

/// `createSetupErrorMessage` of lazy.ts.
fn create_setup_error_message(
    model: &Model,
    error: &dyn fmt::Display,
    timestamp: f64,
    stop_reason: StopReason,
) -> AssistantMessage {
    AssistantMessage {
        role: AssistantRole::Assistant,
        content: Vec::new(),
        api: model.api.clone(),
        provider: model.provider.clone(),
        model: model.id.clone(),
        usage: Usage {
            input: 0.0,
            output: 0.0,
            cache_read: 0.0,
            cache_write: 0.0,
            total_tokens: 0.0,
            cost: UsageCost::default(),
            ..Usage::default()
        },
        stop_reason,
        error_message: Some(error.to_string()),
        timestamp,
        ..AssistantMessage::default()
    }
}

/// `LazyStreamObserver` of lazy.ts.
///
/// Synchronous, read-only observation of the stream's existing forwarding path. An `Err` is the observer's throw:
/// it leaves the forwarding as upstream's throw does, and the stream ends with an error event that carries its
/// message, as a setup failure does.
pub trait LazyStreamObserver: Send {
    fn on_event(&mut self, _event: &AssistantMessageEvent) -> Result<(), AbortReason> {
        Ok(())
    }
    fn on_result(&mut self, _result: Option<&AssistantMessage>) -> Result<(), AbortReason> {
        Ok(())
    }
}

/// What a lazy stream's setup returns: upstream's `AsyncIterable<AssistantMessageEvent>`, with the source's
/// `result()` when it has one, which `hasResult` of lazy.ts asks.
pub struct LazySource {
    pub events: BoxStream<'static, AssistantMessageEvent>,
    pub result: Option<BoxFuture<'static, AssistantMessage>>,
}

impl From<AssistantMessageEventStream> for LazySource {
    fn from(stream: AssistantMessageEventStream) -> Self {
        Self {
            events: stream.iter().boxed(),
            result: Some(Box::pin(stream.result())),
        }
    }
}

/// A setup failure: upstream's thrown value, whose message becomes the error message.
pub type LazySetupError = Box<dyn Error + Send + Sync>;

struct ResultObservation {
    observer: Option<Box<dyn LazyStreamObserver>>,
    observed_result: bool,
}

impl ResultObservation {
    fn on_event(&mut self, event: &AssistantMessageEvent) -> Result<(), AbortReason> {
        match &mut self.observer {
            Some(observer) => observer.on_event(event),
            None => Ok(()),
        }
    }

    fn observe_result(&mut self, result: Option<&AssistantMessage>) -> Result<(), AbortReason> {
        if self.observed_result {
            return Ok(());
        }
        self.observed_result = true;
        match &mut self.observer {
            Some(observer) => observer.on_result(result),
            None => Ok(()),
        }
    }
}

/// `forwardStream` of lazy.ts. `Err` is the observer's throw, which ends the forwarding: the source's remaining
/// events are dropped with it.
async fn forward_stream(
    target: &AssistantMessageEventStream,
    source: LazySource,
    observation: &mut ResultObservation,
) -> Result<(), AbortReason> {
    let LazySource {
        mut events,
        result: source_result,
    } = source;
    let mut result = None;
    while let Some(mut event) = events.next().await {
        // Upstream's observer sees the message object that push() timed.
        target.time_event(&mut event);
        target.push(event.clone());
        observation.on_event(&event)?;
        match event {
            AssistantMessageEvent::Done { message, .. } => result = Some(message),
            AssistantMessageEvent::Error { error, .. } => result = Some(error),
            _ => {}
        }
    }
    if let Some(source_result) = source_result {
        result = Some(source_result.await);
    }
    target.end(result.clone());
    observation.observe_result(result.as_ref())
}

/// `lazyStream` of lazy.ts.
///
/// Returns a stream synchronously while running async setup (auth resolution, lazy module loading) behind it. Setup
/// failures terminate the stream with an error event. The setup runs on a tokio task, so this needs a runtime.
pub fn lazy_stream<F>(
    model: &Model,
    setup: F,
    observer: Option<Box<dyn LazyStreamObserver>>,
    signal: Option<AbortSignal>,
) -> AssistantMessageEventStream
where
    F: Future<Output = Result<LazySource, LazySetupError>> + Send + 'static,
{
    let started_at = date_now();
    let outer = AssistantMessageEventStream::new();
    let mut observation = ResultObservation {
        observer,
        observed_result: false,
    };
    let model = model.clone();
    let target = outer.clone();

    tokio::spawn(async move {
        // Upstream's `.catch` takes a setup failure and an observer's throw while forwarding alike.
        let error: Box<dyn fmt::Display + Send> = match setup.await {
            Ok(inner) => match forward_stream(&target, inner, &mut observation).await {
                Ok(()) => return,
                Err(thrown) => Box::new(thrown),
            },
            Err(error) => Box::new(error),
        };
        let reason = if signal.as_ref().is_some_and(AbortSignal::aborted) {
            StopReason::Aborted
        } else {
            StopReason::Error
        };
        let message = create_setup_error_message(&model, &*error, started_at, reason);
        let mut event = AssistantMessageEvent::Error {
            reason,
            error: message,
        };
        // Upstream's push() times the message object that the observer and end() then get.
        target.time_event(&mut event);
        target.push(event.clone());
        // An observer's throw here leaves upstream's `.catch` handler, an unhandled rejection that skips `end()`
        // and the result's observation; nothing takes it here either.
        if observation.on_event(&event).is_err() {
            return;
        }
        let AssistantMessageEvent::Error { error: message, .. } = event else {
            unreachable!("the event is the error event built above")
        };
        target.end(Some(message.clone()));
        let _ = observation.observe_result(Some(&message));
    });

    outer
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::FutureExt;

    #[tokio::test]
    async fn delivers_pushed_events_and_the_result() {
        let stream = EventStream::new(|event: &i32| *event == 2, |event| *event);
        let mut iterator = stream.iter();
        stream.push(1);
        stream.push(2);
        assert_eq!(iterator.next().await, Some(1));
        assert_eq!(iterator.next().await, Some(2));
        assert_eq!(iterator.next().await, None);
        assert_eq!(stream.result().await, 2);
    }

    fn numbers() -> EventStream<i32> {
        EventStream::new(|_: &i32| false, |event| *event)
    }

    #[tokio::test]
    async fn a_next_future_that_loses_a_select_keeps_its_event() {
        let stream = numbers();
        let mut iterator = stream.iter();
        stream.push(1);
        stream.push(2);
        tokio::select! {
            biased;
            () = std::future::ready(()) => {}
            event = iterator.next() => panic!("the ready branch wins, not {event:?}"),
        }
        assert_eq!(iterator.next().now_or_never(), Some(Some(1)));
        assert_eq!(iterator.next().now_or_never(), Some(Some(2)));
    }

    #[tokio::test]
    async fn a_waiting_next_future_that_loses_a_select_after_the_push_keeps_its_event() {
        let stream = numbers();
        let mut iterator = stream.iter();
        let mut next = iterator.next();
        stream.push(1);
        tokio::select! {
            biased;
            () = std::future::ready(()) => {}
            event = &mut next => panic!("the ready branch wins, not {event:?}"),
        }
        drop(next);
        stream.push(2);
        assert_eq!(iterator.next().now_or_never(), Some(Some(1)));
        assert_eq!(iterator.next().now_or_never(), Some(Some(2)));
    }

    #[tokio::test]
    async fn a_dropped_next_future_hands_its_event_to_a_waiting_consumer() {
        let stream = numbers();
        let mut first = stream.iter();
        let mut second = stream.iter();
        let first_next = first.next();
        let second_next = second.next();
        stream.push(1);
        drop(first_next);
        assert_eq!(second_next.now_or_never(), Some(Some(1)));
    }

    #[tokio::test]
    async fn a_stream_poll_that_loses_a_select_keeps_its_event() {
        let stream = numbers();
        let mut iterator = stream.iter();
        assert_eq!(StreamExt::next(&mut iterator).now_or_never(), None);
        stream.push(1);
        tokio::select! {
            biased;
            () = std::future::ready(()) => {}
            event = StreamExt::next(&mut iterator) => panic!("the ready branch wins, not {event:?}"),
        }
        assert_eq!(StreamExt::next(&mut iterator).now_or_never(), Some(Some(1)));
    }

    #[tokio::test]
    async fn an_iterator_dropped_while_waiting_gives_back_its_event() {
        let stream = numbers();
        let mut dropped = stream.iter();
        assert_eq!(StreamExt::next(&mut dropped).now_or_never(), None);
        stream.push(1);
        drop(dropped);
        assert_eq!(stream.iter().next().now_or_never(), Some(Some(1)));
    }

    #[tokio::test]
    async fn a_given_back_event_goes_to_the_front_of_the_queue() {
        let stream = numbers();
        let mut iterator = stream.iter();
        stream.push(1);
        stream.push(2);
        let second = {
            let first = iterator.next();
            let second = iterator.next();
            drop(first);
            second
        };
        assert_eq!(second.now_or_never(), Some(Some(2)));
        assert_eq!(iterator.next().now_or_never(), Some(Some(1)));
    }
}
