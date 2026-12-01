//! Port of packages/chord/src/context/index.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `Context` is an interface implemented by the classes `EmptyContext` and `ContextValue`. Rust has one cheap
//!   handle, [`Context`], over a private enum of the two; clones are the same context, and
//!   [`Context::ptr_eq`] is `===`.
//! - A key's token is a JavaScript `Symbol`: an `Arc` whose address is its identity.
//! - Values are stored as `Any` and read by reference, typed by their key.
//! - `AbortSignal` and `AbortController` come from `pi_js::abort`. A reason is a `pi_js::AbortReason`.
//! - `traceIn`'s callback returns `Result<T, E>`: an `Err` is what TypeScript throws or rejects with
//!   (pi-telemetry's `TelemetryContextExt::start_span`).
//! - `awaitWithContext` takes a future, which Rust runs only while it is polled. Upstream's promise runs on its own,
//!   so pass work that does too (a spawned task's handle, a shared future, a channel): dropping the future on
//!   cancellation then leaves the work running, as upstream's "rejects only this waiter" says. An abort reaches the
//!   caller as `E: From<AbortReason>`.

pub mod abort_origin;

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

use futures::future::{Either, select};
use pi_js::abort::{AbortController, AbortReason, AbortSignal, DomException};
use pi_telemetry::{
    AsSpanError, NOOP_TELEMETRY_CONTEXT, SpanOptions, TelemetryContextExt, TelemetrySpan,
};

/// A JavaScript `Symbol`: its identity is the allocation.
struct Symbol {
    description: Option<String>,
}

/// Typed identity for one value carried by a [`Context`].
pub struct ContextKey<T> {
    token: Arc<Symbol>,
    /// Type-only marker that prevents keys with different value types from being interchangeable.
    value_type: PhantomData<fn(T) -> T>,
}

impl<T> Clone for ContextKey<T> {
    fn clone(&self) -> Self {
        Self {
            token: self.token.clone(),
            value_type: PhantomData,
        }
    }
}

impl<T> fmt::Debug for ContextKey<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ContextKey({})",
            self.token.description.as_deref().unwrap_or("anonymous")
        )
    }
}

/// Immutable invocation-scoped values passed explicitly through operations.
#[derive(Clone)]
pub struct Context(Arc<ContextNode>);

enum ContextNode {
    Empty(EmptyContext),
    Value(ContextValue),
}

static ABORT_SIGNAL_CONTEXT_KEY: LazyLock<ContextKey<Option<AbortSignal>>> =
    LazyLock::new(|| create_context_key("chord.abortSignal"));

static TELEMETRY_CONTEXT_KEY: LazyLock<ContextKey<Arc<dyn TelemetrySpan>>> =
    LazyLock::new(|| create_context_key("chord.telemetry"));

/// Upstream's `BaseContext`: what every context derives from its values.
impl Context {
    pub fn abort_signal(&self) -> Option<&AbortSignal> {
        self.value(&ABORT_SIGNAL_CONTEXT_KEY)?.as_ref()
    }

    pub fn telemetry(&self) -> Arc<dyn TelemetrySpan> {
        self.value(&TELEMETRY_CONTEXT_KEY)
            .cloned()
            .unwrap_or_else(|| NOOP_TELEMETRY_CONTEXT.clone())
    }

    pub fn value<T: Any>(&self, key: &ContextKey<T>) -> Option<&T> {
        match &*self.0 {
            ContextNode::Empty(context) => context.value(key),
            ContextNode::Value(context) => context.value(key),
        }
    }

    /// Whether both are the same context, JavaScript's `===`.
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl fmt::Display for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &*self.0 {
            ContextNode::Empty(context) => context.fmt(f),
            ContextNode::Value(context) => context.fmt(f),
        }
    }
}

impl fmt::Debug for Context {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

struct EmptyContext {
    name: &'static str,
}

impl EmptyContext {
    fn value<T: Any>(&self, _key: &ContextKey<T>) -> Option<&T> {
        None
    }

    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name)
    }
}

struct ContextValue {
    parent: Context,
    key: Arc<Symbol>,
    value: Box<dyn Any + Send + Sync>,
}

impl ContextValue {
    fn value<T: Any>(&self, key: &ContextKey<T>) -> Option<&T> {
        if Arc::ptr_eq(&key.token, &self.key) {
            return self.value.downcast_ref::<T>();
        }
        self.parent.value(key)
    }

    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.WithValue({})",
            self.parent,
            self.key.description.as_deref().unwrap_or("anonymous")
        )
    }
}

pub static BACKGROUND_CONTEXT: LazyLock<Context> = LazyLock::new(|| {
    Context(Arc::new(ContextNode::Empty(EmptyContext {
        name: "[Context BACKGROUND_CONTEXT]",
    })))
});

pub static TODO_CONTEXT: LazyLock<Context> = LazyLock::new(|| {
    Context(Arc::new(ContextNode::Empty(EmptyContext {
        name: "[Context TODO_CONTEXT]",
    })))
});

pub fn create_context_key<T>(description: &str) -> ContextKey<T> {
    ContextKey {
        token: Arc::new(Symbol {
            description: Some(description.to_owned()),
        }),
        value_type: PhantomData,
    }
}

/// Derive a context containing one additional or replaced value.
pub fn with_context_value<T: Any + Send + Sync>(
    key: &ContextKey<T>,
    value: T,
    parent: &Context,
) -> Context {
    Context(Arc::new(ContextNode::Value(ContextValue {
        parent: parent.clone(),
        key: key.token.clone(),
        value: Box::new(value),
    })))
}

/// Derive an explicit telemetry parent without changing cancellation or application values.
pub fn with_telemetry(telemetry: Arc<dyn TelemetrySpan>, context: &Context) -> Context {
    with_context_value(&TELEMETRY_CONTEXT_KEY, telemetry, context)
}

/// Run a child span with a derived context whose telemetry member is that span.
pub async fn trace_in<T, E, F, Fut>(options: SpanOptions, f: F, context: &Context) -> Result<T, E>
where
    F: FnOnce(Context) -> Fut + Send,
    Fut: Future<Output = Result<T, E>> + Send,
    T: Send,
    E: AsSpanError + Send,
{
    let telemetry = context.telemetry();
    telemetry
        .start_span(options, move |span| f(with_telemetry(span, context)))
        .await
}

/// Derive a context cancelled by either the parent signal or the supplied signal.
/// The parent context remains unchanged.
pub fn with_abort_signal(signal: &AbortSignal, context: &Context) -> Context {
    let combined = match context.abort_signal() {
        None => signal.clone(),
        Some(parent_signal) => AbortSignal::any(&[parent_signal.clone(), signal.clone()]),
    };
    with_context_value(&ABORT_SIGNAL_CONTEXT_KEY, Some(combined), context)
}

/// Derive a context retaining all values except caller cancellation. Intended for mandatory cleanup only.
pub fn without_abort_signal(context: &Context) -> Context {
    with_context_value(&ABORT_SIGNAL_CONTEXT_KEY, None, context)
}

/// What [`with_cancel`] returns: upstream's `{ context, cancel }`.
#[derive(Clone, Debug)]
pub struct WithCancel {
    pub context: Context,
    controller: AbortController,
}

impl WithCancel {
    /// Cancels `context`; `None` is `cancel()` without a reason.
    pub fn cancel(&self, reason: Option<AbortReason>) {
        self.controller.abort(reason);
    }
}

/// Derive an independently cancellable child context.
pub fn with_cancel(context: &Context) -> WithCancel {
    let controller = AbortController::new();
    WithCancel {
        context: with_abort_signal(controller.signal(), context),
        controller,
    }
}

/// Observe a promise until it settles or the invocation is cancelled.
/// Cancellation rejects only this waiter; it does not cancel the underlying promise.
pub async fn await_with_context<T, E, F>(promise: F, context: &Context) -> Result<T, E>
where
    F: Future<Output = Result<T, E>>,
    E: From<AbortReason>,
{
    let Some(signal) = context.abort_signal().cloned() else {
        return promise.await;
    };
    if signal.aborted() {
        // Its rejection is observed as on the other path: work abandoned before it settled crashes nothing.
        drop(promise);
        return Err(abort_error(&signal).into());
    }
    let aborted = signal.wait();
    // The abort wins when both are ready, as its listener runs before the promise's reaction.
    match select(aborted, std::pin::pin!(promise)).await {
        Either::Left(((), _)) => Err(abort_error(&signal).into()),
        Either::Right((result, _)) => result,
    }
}

fn abort_error(signal: &AbortSignal) -> AbortReason {
    match signal.reason() {
        Some(reason) if reason.is_error() => reason,
        _ => AbortReason::error(DomException::new("The operation was aborted", "AbortError")),
    }
}
