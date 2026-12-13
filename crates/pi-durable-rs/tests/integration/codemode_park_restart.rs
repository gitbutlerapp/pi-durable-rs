//! Code mode's park across crashes: the process dies before or after each commit of a script that parks twice, then
//! another one opens the same storage and drives the script to its end. The result, the nested calls, and the effects
//! that completed must be the same whatever the cut; a stored wait starts no VM on open.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use pi_durable_rs::harness::harness::harness_impl;
use pi_durable_rs::harness::tool::TOOL_TASK;
use pi_durable_rs::harness::types::{Harness, Wake};
use pi_durable_rs::types::{
    DocumentId, Storage, StorageWrite, SubmissionId, TaskId, TaskQuery, TaskRecord, TaskState,
};
use regex::Regex;
use serde_json::json;

use crate::codemode_park_support::{
    ANSWER, ParkChat, ParkChatOptions, ScriptResult, done, input, open_park, park_chat, script,
    script_result, script_task, try_parked_call, try_tasks_of, until_waiting,
};
use crate::session_support::{ControlledStorage, Cut, context, flush, plain_error};
use crate::task_support::TEST_TIMEOUT;

/// One commit's writes as tags a cut matches: `task:<kind>:<nested call or model>:<status>:<phase>:<signals>`,
/// `doc:<kind>:<op>`.
type Tags = Vec<String>;

/// When the process dies: before the commit is stored, or right after.
#[derive(Clone, Copy, Debug, PartialEq)]
enum When {
    Before,
    After,
}

/// A transition of the script's run: the commit that makes it, and which of those commits. The constants below are in
/// the order the run makes them.
struct Transition {
    name: &'static str,
    /// Matches a tag of the commit.
    pattern: &'static str,
    /// Which matching commit: 1 for the first.
    count: usize,
}

impl Transition {
    fn matches(&self) -> impl Fn(&Tags) -> bool + Send + 'static {
        let pattern = Regex::new(self.pattern).unwrap();
        move |tags: &Tags| tags.iter().any(|tag| pattern.is_match(tag))
    }
}

const START_PERSISTED: Transition = Transition {
    name: "start persisted",
    pattern: r"^doc:pi\.codemode\.run:create$",
    count: 1,
};

const VM_FINGERPRINT: Transition = Transition {
    name: "VM fingerprint",
    pattern: r"^doc:pi\.codemode\.run:change$",
    count: 1,
};

const FIRST_IDLE_ACKNOWLEDGED: Transition = Transition {
    name: "first idle acknowledged",
    pattern: r"^doc:pi\.codemode\.journal:change$",
    count: 1,
};

const FIRST_RESULT_JOURNALED: Transition = Transition {
    name: "first result journaled",
    pattern: r"^doc:pi\.codemode\.journal:change$",
    count: 2,
};

const THE_CALLS_INTENT: Transition = Transition {
    name: "the call's intent",
    pattern: r"^task:pi\.tool:model:running:execute:",
    count: 1,
};

const GATED_CALL_ADMITTED: Transition = Transition {
    name: "gated call admitted",
    pattern: r"^task:pi\.tool:nested gated:pending:call:$",
    count: 1,
};

const GATED_CALL_PARKED: Transition = Transition {
    name: "gated call parked",
    pattern: r"^task:pi\.tool:nested gated:sleeping:call:$",
    count: 1,
};

const DEADLINE_TASK_CREATED: Transition = Transition {
    name: "deadline task created",
    pattern: r"^task:pi\.codemode\.deadline::pending:arm:$",
    count: 1,
};

const THE_CALLS_WAIT_STORED: Transition = Transition {
    name: "the call's wait stored",
    pattern: r"^task:pi\.tool:model:waiting:parked:",
    count: 1,
};

const ANSWER_ACCEPTED: Transition = Transition {
    name: "answer accepted",
    pattern: r"^task:pi\.tool:nested gated:sleeping:call:signal$",
    count: 1,
};

const ANSWER_CONSUMED: Transition = Transition {
    name: "answer consumed",
    pattern: r"^task:pi\.tool:nested gated:running:call:consumed$",
    count: 1,
};

const GATED_CALLS_INTENT: Transition = Transition {
    name: "gated call's intent",
    pattern: r"^task:pi\.tool:nested gated:running:execute:",
    count: 1,
};

const GATED_CALLS_RESULT: Transition = Transition {
    name: "gated call's result",
    pattern: r"^task:pi\.tool:nested gated:terminal:",
    count: 1,
};

const THE_CALL_WOKEN: Transition = Transition {
    name: "the call woken",
    pattern: r"^task:pi\.tool:model:running:parked:",
    count: 1,
};

const THE_WOKEN_CALLS_INTENT: Transition = Transition {
    name: "the woken call's intent",
    pattern: r"^task:pi\.tool:model:running:execute:",
    count: 2,
};

const THE_ANSWER_JOURNALED: Transition = Transition {
    name: "the answer journaled",
    pattern: r"^doc:pi\.codemode\.journal:change$",
    count: 4,
};

const ITS_ACKNOWLEDGMENT: Transition = Transition {
    name: "its acknowledgment",
    pattern: r"^doc:pi\.codemode\.journal:change$",
    count: 5,
};

const THE_SECOND_WAIT_STORED: Transition = Transition {
    name: "the second wait stored",
    pattern: r"^task:pi\.tool:model:waiting:parked:",
    count: 2,
};

const THE_OUTCOME_STORED_THE_DEADLINE_DISARMED: Transition = Transition {
    name: "the outcome stored, the deadline disarmed",
    pattern: r"^task:pi\.codemode\.deadline::sleeping:end:signal$",
    count: 1,
};

const THE_CALL_SETTLED: Transition = Transition {
    name: "the call settled",
    pattern: r"^task:pi\.tool:model:(terminal|completing):",
    count: 1,
};

const SCRIPT: &str = r#"// @options: {"timeout_ms": 3600000}
const p = await tools.fast({ label: "p" });
const a = await tools.gated({ label: "a" });
const b = await tools.gated({ label: "b" });
return [p, a, b];"#;

fn task_tag(record: &TaskRecord) -> String {
    let value = serde_json::to_value(record).unwrap();
    let input = &record.input;
    let who = if record.kind != TOOL_TASK.definition.name {
        String::new()
    } else if input["kind"] == "model" {
        "model".to_owned()
    } else {
        format!(
            "nested {}",
            input["call"]["name"].as_str().unwrap_or_default()
        )
    };
    let phase = value["state"]["checkpoint"]["phase"]
        .as_str()
        .unwrap_or_default();
    let signals: Vec<&str> = value["memos"]
        .as_object()
        .map(|memos| {
            memos
                .iter()
                .filter(|(name, _)| name.starts_with("pi.signal."))
                .map(|(_, memo)| {
                    if memo["consumed"] == json!(true) {
                        "consumed"
                    } else {
                        "signal"
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    format!(
        "task:{}:{who}:{}:{phase}:{}",
        record.kind,
        record.state.status().as_str(),
        signals.join(",")
    )
}

/// The cut a storage dies at: the `count`th commit that matches, `before` or `after` it is stored, failing `harness`.
struct CutAt {
    matches: Box<dyn Fn(&Tags) -> bool + Send>,
    count: usize,
    when: When,
    harness: Weak<dyn Harness>,
}

/// A storage on which the process dies at a cut, once.
#[derive(Clone)]
struct CuttingStorage {
    storage: Arc<ControlledStorage>,
    kinds: Arc<Mutex<HashMap<DocumentId, String>>>,
    /// Whether the cut happened.
    cut_done: Arc<AtomicBool>,
}

impl CuttingStorage {
    fn new() -> Self {
        let cutting = Self {
            storage: Arc::new(ControlledStorage::new()),
            kinds: Arc::default(),
            cut_done: Arc::default(),
        };
        // Every commit's document kinds are known, cut or not.
        cutting.cut(None);
        cutting
    }

    /// Set the cut, replacing any earlier one; `None` only records kinds.
    fn cut(&self, cut: Option<CutAt>) {
        let kinds = self.kinds.clone();
        let done = self.cut_done.clone();
        let mut cut = cut;
        self.storage.cut_when(Box::new(move |batches| {
            let at = cut.as_mut().and_then(|cut| {
                batches.iter().position(|writes| {
                    let tags = tags(&kinds.lock(), writes);
                    (cut.matches)(&tags) && {
                        cut.count -= 1;
                        cut.count == 0
                    }
                })
            });
            for writes in batches {
                for write in writes {
                    if let StorageWrite::DocumentCreate { record, .. } = write {
                        kinds.lock().insert(record.id, record.kind.clone());
                    }
                }
            }
            let at = at?;
            let cut = cut.take()?;
            done.store(true, Ordering::SeqCst);
            Some(match cut.when {
                When::Before => Cut::Before(at),
                When::After => Cut::After(
                    at,
                    Box::new(move || {
                        // The process dies right after: nothing later reaches Storage, and the running tasks stay
                        // `running`.
                        if let Some(harness) = cut.harness.upgrade() {
                            harness_impl(harness.as_ref())
                                .expect("a Harness")
                                .session()
                                .fail(plain_error("the process died"), None, None, None);
                        }
                    }),
                ),
            })
        }));
    }

    fn reopen(&self) -> Arc<ControlledStorage> {
        self.storage.reopen();
        // A cut that never came stays with the process that set it.
        self.cut(None);
        self.storage.clone()
    }
}

fn tags(kinds: &HashMap<DocumentId, String>, writes: &[StorageWrite]) -> Tags {
    writes
        .iter()
        .filter_map(|write| match write {
            StorageWrite::Task { value } => Some(task_tag(value)),
            StorageWrite::DocumentCreate { record, .. } => {
                Some(format!("doc:{}:create", record.kind))
            }
            StorageWrite::DocumentChange { id, .. } => Some(format!(
                "doc:{}:change",
                kinds.get(id).map_or("?", String::as_str)
            )),
            _ => None,
        })
        .collect()
}

/// Drive the script to its end: answer each gated call once the code mode call is parked on it. False once the
/// process died.
async fn drive(harness: &dyn Harness, submission: SubmissionId) -> bool {
    tokio::time::timeout(TEST_TIMEOUT, async {
        loop {
            let Ok(Some(record)) = harness.submission(submission, &context()).await else {
                return false;
            };
            let Ok(status) = record.status(&context()).await else {
                return false;
            };
            let status = serde_json::to_value(&status).unwrap()["status"].clone();
            if status == "done" || status == "unanswered" {
                return true;
            }
            let parked = try_parked_call(harness).await.ok().flatten();
            for id in parked.unwrap_or_default() {
                let task = harness.get_task(id, &context()).await.ok().flatten();
                if let Some(task) = task
                    && task.input["kind"] == "nested"
                    && matches!(task.state, TaskState::Sleeping { .. })
                {
                    let _ = harness
                        .signal(id, &ANSWER, "ok", json!({ "allow": true }), &context())
                        .await;
                }
            }
            flush().await;
        }
    })
    .await
    .expect("the script ends, or the process dies, within the test's timeout")
}

/// Every nested call made, by label, however often: a reattached key adds none.
async fn made_calls(harness: &dyn Harness) -> Vec<String> {
    let mut made: Vec<String> = try_tasks_of(harness, &TOOL_TASK.definition.name)
        .await
        .unwrap()
        .into_iter()
        .filter(|task| task.input["kind"] == "nested")
        .map(|task| {
            let call = &task.input["call"];
            format!(
                "{}:{}",
                call["name"].as_str().unwrap(),
                call["arguments"]["label"].as_str().unwrap()
            )
        })
        .collect();
    made.sort();
    made
}

/// The code mode call's task as the storage holds it: the newest model-issued tool call.
async fn stored_script_task(storage: &dyn Storage) -> Option<TaskRecord> {
    let query = TaskQuery {
        kind: Some(TOOL_TASK.definition.name.clone()),
        ..TaskQuery::default()
    };
    storage
        .scan_tasks(&query, 1000, None, &context())
        .await
        .unwrap()
        .items
        .into_iter()
        .rev()
        .find(|task| task.input["kind"] == "model")
}

fn expected_result() -> ScriptResult {
    ScriptResult {
        text: r#"["fast p","gated a","gated b"]"#.to_owned(),
        is_error: false,
    }
}

fn effect(chat: &ParkChat, label: &str) -> u64 {
    chat.counters.effects()[label].as_u64().unwrap_or(0)
}

async fn run_cut(transition: &Transition, when: When) {
    let name = transition.name;
    let chat = park_chat(ParkChatOptions::default());
    let storage = CuttingStorage::new();
    chat.setup
        .faux
        .set_responses(vec![script(SCRIPT), done(), done()]);
    let opened = open_park(&chat, storage.storage.clone()).await;
    storage.cut(Some(CutAt {
        matches: Box::new(transition.matches()),
        count: transition.count,
        when,
        harness: Arc::downgrade(&opened.harness),
    }));
    let submission = opened
        .root
        .submit(input("go"), &context())
        .await
        .unwrap()
        .id();
    let finished = drive(opened.harness.as_ref(), submission).await;
    assert!(
        storage.cut_done.load(Ordering::SeqCst),
        "{name}: the cut never came"
    );
    assert!(!finished);
    opened.harness.closed().await;
    let starts_before = chat.counters.vm_starts();
    let reopened = storage.reopen();
    // Read before the Harness opens: its recovery of a call cut off while running may store a wait of its own first.
    let stored = stored_script_task(reopened.as_ref()).await;
    let opened = open_park(&chat, reopened).await;
    let harness = opened.harness.as_ref();
    if let Some(TaskRecord {
        state: TaskState::Waiting { on, .. },
        ..
    }) = stored
    {
        // A stored wait whose calls are unresolved: open asks their gates again, and starts no VM.
        for _ in 0..20 {
            flush().await;
        }
        let mut all_sleeping = true;
        for id in on {
            let child = harness.get_task(id, &context()).await.unwrap();
            all_sleeping &=
                child.is_some_and(|child| matches!(child.state, TaskState::Sleeping { .. }));
        }
        if all_sleeping {
            assert_eq!(
                chat.counters.vm_starts(),
                starts_before,
                "{name} {when:?}: a VM on open"
            );
        }
    }
    assert!(drive(harness, submission).await);
    assert_eq!(
        script_result(harness).await,
        expected_result(),
        "{name} {when:?}"
    );
    // One nested call per key, however often the process died.
    assert_eq!(
        made_calls(harness).await,
        vec!["fast:p", "gated:a", "gated:b"]
    );
    // An effect whose result was stored is never run again; one cut off before its result reruns (the tool is
    // replay-safe), at most once.
    let rerun = name == GATED_CALLS_RESULT.name && when == When::Before;
    assert_eq!(effect(&chat, "p"), 1, "{name} {when:?}");
    assert_eq!(
        effect(&chat, "a") + effect(&chat, "b"),
        if rerun { 3 } else { 2 }
    );
    // Nothing is left live: no deadline timer holds the call `completing`.
    assert!(harness.inspect(&context()).await.unwrap().tasks.is_empty());
    assert_eq!(
        harness.wake(),
        Wake {
            active: false,
            at: None
        }
    );
    assert_eq!(chat.counters.vm_ends(), chat.counters.vm_starts());
    harness.close(&context()).await.unwrap();
}

/// One test per transition and side of it.
macro_rules! cuts {
    ($($test:ident => $transition:ident,)*) => {
        mod before {
            use super::*;
            $(
                #[tokio::test(flavor = "multi_thread")]
                async fn $test() {
                    run_cut(&$transition, When::Before).await;
                }
            )*
        }

        mod after {
            use super::*;
            $(
                #[tokio::test(flavor = "multi_thread")]
                async fn $test() {
                    run_cut(&$transition, When::After).await;
                }
            )*
        }
    };
}

mod a_parked_script_after_the_process_died {
    use super::*;

    cuts! {
        start_persisted => START_PERSISTED,
        vm_fingerprint => VM_FINGERPRINT,
        first_idle_acknowledged => FIRST_IDLE_ACKNOWLEDGED,
        first_result_journaled => FIRST_RESULT_JOURNALED,
        the_calls_intent => THE_CALLS_INTENT,
        gated_call_admitted => GATED_CALL_ADMITTED,
        gated_call_parked => GATED_CALL_PARKED,
        deadline_task_created => DEADLINE_TASK_CREATED,
        the_calls_wait_stored => THE_CALLS_WAIT_STORED,
        answer_accepted => ANSWER_ACCEPTED,
        answer_consumed => ANSWER_CONSUMED,
        gated_calls_intent => GATED_CALLS_INTENT,
        gated_calls_result => GATED_CALLS_RESULT,
        the_call_woken => THE_CALL_WOKEN,
        the_woken_calls_intent => THE_WOKEN_CALLS_INTENT,
        the_answer_journaled => THE_ANSWER_JOURNALED,
        its_acknowledgment => ITS_ACKNOWLEDGMENT,
        the_second_wait_stored => THE_SECOND_WAIT_STORED,
        the_outcome_stored_the_deadline_disarmed => THE_OUTCOME_STORED_THE_DEADLINE_DISARMED,
        the_call_settled => THE_CALL_SETTLED,
    }
}

/// The gated call `label`'s task.
async fn nested_of(harness: &dyn Harness, label: &str) -> Option<TaskId> {
    try_tasks_of(harness, &TOOL_TASK.definition.name)
        .await
        .unwrap()
        .into_iter()
        .find(|task| {
            task.input["kind"] == "nested" && task.input["call"]["arguments"]["label"] == label
        })
        .map(|task| task.id)
}

mod a_parked_script_after_several_deaths_a_close_and_an_unsafe_call_cut_off {
    use super::*;

    #[tokio::test(flavor = "multi_thread")]
    async fn reattaches_its_keyed_calls_after_a_second_and_a_third_death_and_gets_every_answer_once()
     {
        let chat = park_chat(ParkChatOptions::default());
        let storage = CuttingStorage::new();
        chat.setup
            .faux
            .set_responses(vec![script(SCRIPT), done(), done()]);
        let mut opened = open_park(&chat, storage.storage.clone()).await;
        let submission = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        let cuts = [
            (&THE_CALLS_WAIT_STORED, When::After),
            (&THE_WOKEN_CALLS_INTENT, When::After),
            (&THE_SECOND_WAIT_STORED, When::Before),
        ];
        for (transition, when) in cuts {
            // The first such commit of this process: an earlier one was the last process's.
            storage.cut_done.store(false, Ordering::SeqCst);
            storage.cut(Some(CutAt {
                matches: Box::new(transition.matches()),
                count: 1,
                when,
                harness: Arc::downgrade(&opened.harness),
            }));
            assert!(!drive(opened.harness.as_ref(), submission).await);
            assert!(
                storage.cut_done.load(Ordering::SeqCst),
                "{}",
                transition.name
            );
            opened.harness.closed().await;
            opened = open_park(&chat, storage.reopen()).await;
        }
        let harness = opened.harness.as_ref();
        assert!(drive(harness, submission).await);
        assert_eq!(script_result(harness).await, expected_result());
        assert_eq!(
            made_calls(harness).await,
            vec!["fast:p", "gated:a", "gated:b"]
        );
        assert_eq!(chat.counters.effects(), json!({ "p": 1, "a": 1, "b": 1 }));
        let a = nested_of(harness, "a").await.unwrap();
        assert_eq!(
            harness
                .signal(a, &ANSWER, "ok", json!({ "allow": true }), &context())
                .await
                .unwrap(),
            pi_durable_rs::signals::SignalResult::Closed
        );
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn is_not_counted_as_cut_off_when_the_harness_closes_while_it_is_parked() {
        let chat = park_chat(ParkChatOptions::default());
        let storage = CuttingStorage::new();
        chat.setup.faux.set_responses(vec![script(SCRIPT), done()]);
        let opened = open_park(&chat, storage.storage.clone()).await;
        let submission = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        until_waiting(opened.harness.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();
        let opened = open_park(&chat, storage.reopen()).await;
        let harness = opened.harness.as_ref();
        let task = harness
            .get_task(script_task(harness).await, &context())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.state.status().as_str(), "waiting");
        assert_eq!(task.restarts, None);
        assert!(drive(harness, submission).await);
        assert_eq!(chat.counters.vm_starts(), 3);
        harness.close(&context()).await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn gets_an_unsafe_call_cut_off_before_its_result_as_interrupted_and_never_runs_it_again()
    {
        let chat = park_chat(ParkChatOptions::default());
        chat.gated_names.lock().insert("charge".to_owned());
        let storage = CuttingStorage::new();
        chat.setup.faux.set_responses(vec![
            script(
                r#"try { return await tools.charge({ label: "c" }); } catch (error) { return "rejected: " + error.message; }"#,
            ),
            done(),
        ]);
        let opened = open_park(&chat, storage.storage.clone()).await;
        let pattern = Regex::new(r"^task:pi\.tool:nested charge:terminal:").unwrap();
        storage.cut(Some(CutAt {
            matches: Box::new(move |tags: &Tags| tags.iter().any(|tag| pattern.is_match(tag))),
            count: 1,
            when: When::Before,
            harness: Arc::downgrade(&opened.harness),
        }));
        let submission = opened
            .root
            .submit(input("go"), &context())
            .await
            .unwrap()
            .id();
        assert!(!drive(opened.harness.as_ref(), submission).await);
        opened.harness.closed().await;
        let opened = open_park(&chat, storage.reopen()).await;
        let harness = opened.harness.as_ref();
        assert!(drive(harness, submission).await);
        let text = script_result(harness).await.text;
        assert!(
            Regex::new(r"^rejected: .*interrupted")
                .unwrap()
                .is_match(&text),
            "{text}"
        );
        assert_eq!(effect(&chat, "c"), 1);
        harness.close(&context()).await.unwrap();
    }
}
