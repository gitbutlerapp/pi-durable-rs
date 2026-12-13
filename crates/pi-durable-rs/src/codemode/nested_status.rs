//! The status of a code mode call's nested calls, as their `pi.live` slots show it, so the call learns when the last
//! call its script waits for parks (and the call may park too) without reading every call's task on every commit.
//!
//! Problem: a script that waits on a call a gate parks is idle long before the call parks: the VM issues the call,
//! reports idle, and the gate runs afterwards in the nested call's own task. Something must tell the code mode call
//! when that call parks, and it must cost nothing per running output chunk: a script with 200 parallel reads streams
//! their output into the same document.
//!
//! Solution: one watch of the conversation's `pi.live`, armed only once the call first has a script that waits on
//! nothing but nested calls, and stopped when the call's attempt ends. Its latest delivered value answers a call's slot
//! status synchronously (`status()`), found by its task ID: the slots' task IDs ascend. A commit that parks no nested
//! call (output, details, diagnostics, a call that starts or ends, other parts of the document) is dropped after a look
//! at its operations; one that may have parked one calls `changed`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::delta::{Json, Op, Seg};
use pi_durable_rs_chord::watch::{PlainError, WatchCall};
use pi_durable_rs_js::AbortReason;

use crate::harness::live::LIVE_DOC;
use crate::harness::types::ToolExecutionApi;
use crate::types::{DocArgs, DocumentWatch, TaskId};

/// Whether a slot status is a parked call's: `sleeping` or `waiting`.
pub fn parked_status(status: Option<&Json>) -> bool {
    matches!(status.and_then(Json::as_str), Some("sleeping" | "waiting"))
}

type Arming = Shared<BoxFuture<'static, Result<(), AbortReason>>>;

/// The nested slots of the conversation's `pi.live`, followed once armed.
pub struct NestedStatusWatch {
    api: Arc<dyn ToolExecutionApi>,
    changed: Arc<dyn Fn() + Send + Sync>,
    arming: Mutex<Option<Arming>>,
    watch: Arc<Mutex<Option<DocumentWatch>>>,
    stopped: Arc<AtomicBool>,
}

impl NestedStatusWatch {
    /// A watch of `api`'s conversation, not armed yet. Once armed, it calls `changed` after each commit to `pi.live`
    /// that may have parked a nested call, so the code mode call checks whether it can park too.
    pub fn new(api: Arc<dyn ToolExecutionApi>, changed: Arc<dyn Fn() + Send + Sync>) -> Self {
        Self {
            api,
            changed,
            arming: Mutex::new(None),
            watch: Arc::new(Mutex::new(None)),
            stopped: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Whether the watch is armed: `status()` answers from it.
    pub fn armed(&self) -> bool {
        self.watch.lock().is_some()
    }

    /// Arm the watch once; resolves once every later commit that may park a nested call is sure to reach `changed`, so
    /// a status read after it misses none. `context` is the call's invocation context: the watch ends with it.
    pub fn arm(&self, context: &Context) -> BoxFuture<'static, Result<(), AbortReason>> {
        let mut arming = self.arming.lock();
        let arming = arming.get_or_insert_with(|| {
            let acquired = self.api.watch_doc(
                &LIVE_DOC.erased(),
                DocArgs::owned(self.api.conversation_id()),
                context,
            );
            let slot = self.watch.clone();
            let stopped = self.stopped.clone();
            let changed = self.changed.clone();
            async move {
                // The call's own slot is in it while the call runs.
                let Some(watch) = acquired.await? else {
                    return Err(AbortReason::error(PlainError {
                        message: "pi.live is absent while a tool runs".to_owned(),
                    }));
                };
                // Stopped while it was acquired: nothing may call back any more.
                if stopped.load(Ordering::SeqCst) {
                    drop(watch.stop());
                    return Ok(());
                }
                *slot.lock() = Some(watch.clone());
                watch
                    .start(Arc::new(move |call, _context| {
                        if let WatchCall::Value { ops, .. } = &call
                            && ops.iter().any(may_have_parked)
                        {
                            changed();
                        }
                        async { Ok(()) }.boxed()
                    }))
                    .map_err(AbortReason::error)
            }
            .boxed()
            .shared()
        });
        arming.clone().boxed()
    }

    /// The status of `task`'s nested slot in the latest value the watch delivered; `None` while it shows none.
    pub fn status(&self, task: TaskId) -> Option<Json> {
        let watch = self.watch.lock().clone()?;
        let value = watch.value();
        let slots = value.get("nestedTools").and_then(Json::as_array)?;
        let found = slots.binary_search_by(|slot| {
            let id = slot
                .get("taskId")
                .and_then(Json::as_f64)
                .unwrap_or(f64::NAN);
            id.total_cmp(&(task.0 as f64))
        });
        found
            .ok()
            .and_then(|index| slots[index].get("status").cloned())
    }

    /// Stop the watch, if armed; no `changed` call starts after this.
    pub async fn stop(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        let arming = self.arming.lock().clone();
        if let Some(arming) = arming {
            let _ = arming.await;
        }
        let watch = self.watch.lock().clone();
        if let Some(watch) = watch {
            watch.stop().await;
        }
    }
}

/// A call dropped before `stop()` (its caller gave up on it) stops the watch too, so its listener on the caller's
/// signal goes with it.
impl Drop for NestedStatusWatch {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        if let Some(watch) = self.watch.lock().take() {
            drop(watch.stop());
        }
    }
}

/// Whether `op` may have parked a nested call: it sets a slot's `status` to `sleeping` or `waiting`, writes slots that
/// hold such a status, or replaces the document. A call that starts running, ends, or is added `pending` cannot make
/// the script parkable (an ended call's result reaches the code mode call by its own wait).
fn may_have_parked(op: &Op) -> bool {
    let path = match op {
        Op::Replace(_) => return true,
        Op::Set(path, _) | Op::Splice(path, ..) => path,
        _ => return false,
    };
    if path.first() != Some(&Seg::Key("nestedTools".to_owned())) {
        return false;
    }
    match op {
        Op::Set(path, value) if path.len() == 3 && path[2] == Seg::Key("status".to_owned()) => {
            parked_status(Some(value))
        }
        Op::Set(path, value) if path.len() <= 2 => holds_parked(value),
        Op::Splice(path, _, _, items) if path.len() == 1 => items.iter().any(parked_slot),
        _ => false,
    }
}

/// Whether a written slot, or a written array of slots, holds a parked one.
fn holds_parked(value: &Json) -> bool {
    match value.as_array() {
        Some(slots) => slots.iter().any(parked_slot),
        None => parked_slot(value),
    }
}

fn parked_slot(value: &Json) -> bool {
    value
        .as_object()
        .is_some_and(|slot| parked_status(slot.get("status")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn slot(status: &str) -> Json {
        Json::from(serde_json::json!({ "taskId": 3, "status": status }))
    }

    fn key(name: &str) -> Seg {
        Seg::Key(name.to_owned())
    }

    #[test]
    fn a_replaced_document_may_have_parked_a_call() {
        assert!(may_have_parked(&Op::Replace(Json::Null)));
    }

    #[test]
    fn a_slot_status_set_to_sleeping_or_waiting_may_have_parked_a_call() {
        let path = vec![key("nestedTools"), Seg::Index(0), key("status")];
        assert!(may_have_parked(&Op::Set(
            path.clone(),
            Json::from("sleeping")
        )));
        assert!(may_have_parked(&Op::Set(
            path.clone(),
            Json::from("waiting")
        )));
        assert!(!may_have_parked(&Op::Set(path, Json::from("running"))));
    }

    #[test]
    fn written_slots_may_have_parked_a_call_when_one_is_parked() {
        let at = vec![key("nestedTools"), Seg::Index(1)];
        assert!(may_have_parked(&Op::Set(at.clone(), slot("sleeping"))));
        assert!(!may_have_parked(&Op::Set(at, slot("running"))));
        let all = vec![key("nestedTools")];
        assert!(may_have_parked(&Op::Set(
            all.clone(),
            Json::array(vec![slot("done"), slot("waiting")])
        )));
        assert!(!may_have_parked(&Op::Set(
            all,
            Json::array(vec![slot("done")])
        )));
    }

    #[test]
    fn inserted_slots_may_have_parked_a_call_when_one_is_parked() {
        let path = vec![key("nestedTools")];
        assert!(may_have_parked(&Op::Splice(
            path.clone(),
            0,
            0,
            vec![slot("sleeping")]
        )));
        assert!(!may_have_parked(&Op::Splice(
            path,
            0,
            1,
            vec![slot("pending")]
        )));
    }

    #[test]
    fn output_and_other_paths_park_no_call() {
        let output = vec![key("nestedTools"), Seg::Index(0), key("output")];
        assert!(!may_have_parked(&Op::Append(output, "line\n".to_owned())));
        let tools = vec![key("tools"), Seg::Index(0), key("status")];
        assert!(!may_have_parked(&Op::Set(tools, Json::from("waiting"))));
    }
}
