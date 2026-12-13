//! The deadline of a parked script (`timeout_ms`): a task the code mode call owns that sleeps until the script's
//! original absolute deadline, so a script waiting on parked nested calls still ends at its deadline.
//!
//! Problem: a park is a sleep or a wait, not both. A script that waits on a call a person must approve parks with a
//! wait on that call's task; without a timer beside it, a script with `timeout_ms: 60000` would wait a day for the
//! answer and only then notice that its deadline passed.
//!
//! Solution: the first park of a timed script creates this task under the key `deadline` and adds it to the wait's
//! `on` (policy `any`). It ends at the deadline, which wakes the call, and the call ends with its timeout before it
//! starts a VM. Every commit that writes the call's outcome disarms it with a private signal, so a finished call never
//! waits for the timer (the task is owned work: its owner holds `completing` until it ends). An abort reaches it by the
//! owner's cascade. Created once with the start data's deadline, so parking again never extends a timeout.

use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use indexmap::IndexMap;
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::nul;
use serde::{Deserialize, Serialize};

use crate::signals::{SignalDefinition, SignalToken, define_signal};
use crate::tasks::define_task;
use crate::types::{
    KeyOrder, NextTaskState, PhaseHandler, Task, TaskDefinition, TaskId, TaskOutcome, Tx,
};

/// The key a code mode call creates its deadline task under, beside its nested calls' `c<id>` keys.
pub const DEADLINE_KEY: &str = "deadline";

/// Ends the deadline task before its time: the call has its outcome. Private to code mode.
static DISARM: LazyLock<SignalToken<()>> = LazyLock::new(|| {
    define_signal(SignalDefinition {
        name: "pi.codemode.deadline-disarm".to_owned(),
        version: 1,
        schema: nul(),
        migrate: None,
    })
    .expect("a valid signal")
});

/// The deadline task's input: the script's absolute deadline on the Harness clock.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CodemodeDeadlineInput {
    /// The deadline in milliseconds since the Unix epoch, as the Harness clock reads time.
    pub until: f64,
}

/// The deadline task's checkpoint: the phase it runs next.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "camelCase")]
pub enum CodemodeDeadlineCheckpoint {
    /// Not yet asleep: the next phase sleeps until the deadline or the disarm signal.
    Arm,
    /// Woken by the deadline or by the disarm signal: the next phase completes the task.
    End,
}

/// The deadline task: sleeps until `until` or the disarm signal, whichever comes first, then completes. Its ending is
/// all it tells: the woken call compares the clock with the deadline itself.
pub static CODEMODE_DEADLINE_TASK: LazyLock<
    Task<CodemodeDeadlineInput, CodemodeDeadlineCheckpoint, (), ()>,
> = LazyLock::new(|| {
    type Handler = PhaseHandler<CodemodeDeadlineInput, CodemodeDeadlineCheckpoint, (), ()>;
    let mut phases: IndexMap<String, Handler> = IndexMap::new();
    // An early disarm, delivered before this sleep, wakes it at once.
    phases.insert(
        "arm".into(),
        Arc::new(|task, runtime, context| {
            let until = task.input.until;
            async move {
                let disarm = DISARM.to_any().key("disarm").map_err(AbortReason::error)?;
                runtime
                    .commit(
                        Box::new(move |_tx, _current| {
                            async move {
                                Ok(Some(NextTaskState::Sleeping {
                                    checkpoint: CodemodeDeadlineCheckpoint::End,
                                    until: Some(until),
                                    signals: Some(vec![disarm]),
                                    key_order: KeyOrder::new([
                                        "status",
                                        "until",
                                        "signals",
                                        "checkpoint",
                                    ]),
                                }))
                            }
                            .boxed()
                        }),
                        &context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    );
    phases.insert(
        "end".into(),
        Arc::new(|_task, runtime, context| {
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async {
                                Ok(Some(NextTaskState::Terminal {
                                    outcome: TaskOutcome::Completed { result: () },
                                }))
                            }
                            .boxed()
                        }),
                        &context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
    );
    define_task(TaskDefinition {
        name: "pi.codemode.deadline".into(),
        version: 1,
        initial: Arc::new(|_| Ok(CodemodeDeadlineCheckpoint::Arm)),
        phases,
        abort: Arc::new(|_task, runtime, context| {
            async move {
                runtime
                    .commit(
                        Box::new(|_tx, _current| {
                            async {
                                Ok(Some(NextTaskState::Terminal {
                                    outcome: TaskOutcome::Aborted {
                                        reason: None,
                                        result: None,
                                    },
                                }))
                            }
                            .boxed()
                        }),
                        &context,
                        None,
                    )
                    .await
            }
            .boxed()
        }),
        migrate: None,
        hooks: None,
    })
    .expect("a valid task kind")
});

/// Disarm `task` in the caller's commit; before the commit's first table write. Idempotent: a second disarm, or one
/// for a task that ended, changes nothing.
pub async fn disarm_deadline(tx: &dyn Tx, task: TaskId) -> Result<(), AbortReason> {
    tx.signal(task, &DISARM.to_any(), "disarm", JsonValue::Null)
        .await
        .map(|_| ())
}
