//! Port of packages/chord/test/delta-tracker/retention.worker.ts at upstream 0b251093e.
//!
//! Upstream runs each scenario in a child Node process with `--expose-gc` and checks with `WeakRef`s that the tracker
//! released what it should. Rust frees a value when its last owner drops it, so a scenario runs in the test's own
//! process and a `WeakRef` is a `std::sync::Weak` to a container's `Arc` (or to an `Arc<Tracker>` the scenario makes
//! for the purpose). `collect` checks that the target is gone after the pending work ran, `assertRetained` that it is
//! still there. The scenarios that measure heap growth (`same-job-fast-cleanup`, `same-job-folded-ops-cleanup`,
//! `adopted-changes-flat`) check instead that every earlier revision's containers are freed once adopted over, which
//! is what kept their heap flat; `adopted-changes-flat` also bounds the streamed string's buffer, the bytes a Rust
//! revision keeps per change. The module-level arrays that retain objects are vectors the scenario keeps until it
//! ends.

use std::sync::{Arc, Weak};

use chord::delta::{Change, Draft, Json, JsonObject, Tracker, track};
use serde_json::json;

use crate::support::{Collectable, expect_collected};

/// A `WeakRef` to a container of a revision, or to a tracker.
pub(crate) enum WeakRef {
    Array(Weak<Vec<Json>>),
    Object(Weak<JsonObject>),
    Tracker(Weak<Tracker>),
}

impl WeakRef {
    fn to(value: &Json) -> Self {
        match value {
            Json::Array(items) => Self::Array(Arc::downgrade(items)),
            Json::Object(members) => Self::Object(Arc::downgrade(members)),
            _ => panic!("a WeakRef needs a container, got {value:?}"),
        }
    }

    fn deref_is_some(&self) -> bool {
        match self {
            Self::Array(reference) => reference.strong_count() > 0,
            Self::Object(reference) => reference.strong_count() > 0,
            Self::Tracker(reference) => reference.strong_count() > 0,
        }
    }
}

impl Collectable for WeakRef {
    fn collected(&self) -> bool {
        !self.deref_is_some()
    }
}

fn rows(count: usize) -> Vec<serde_json::Value> {
    (0..count).map(|value| json!({ "value": value })).collect()
}

fn j(value: serde_json::Value) -> Json {
    Json::from(value)
}

async fn collect(reference: &WeakRef) {
    expect_collected(&[reference]).await;
}

fn aborted_payload(tracker: &Tracker) -> WeakRef {
    let mut change = tracker.begin_change();
    let state = change.state().unwrap();
    state
        .set("payload", j(json!({ "rows": rows(50_000) })))
        .unwrap();
    let reference = WeakRef::to(&state.at("payload").unwrap().get("rows").unwrap().unwrap());
    change.abort();
    reference
}

fn unadopted_prepared(tracker: &Tracker) -> WeakRef {
    let mut change = tracker.begin_change();
    change
        .state()
        .unwrap()
        .set("payload", j(json!({ "rows": rows(50_000) })))
        .unwrap();
    let prepared = change.prepare().unwrap();
    WeakRef::to(&prepared.value()["payload"]["rows"])
}

fn draft_proxies(tracker: &Tracker) -> WeakRef {
    let mut change = tracker.begin_change();
    let state = change.state().unwrap();
    state
        .set("payload", j(json!({ "rows": [{ "value": 1 }] })))
        .unwrap();
    let reference = WeakRef::to(
        &state
            .at("payload")
            .unwrap()
            .at("rows")
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap(),
    );
    change.abort();
    reference
}

async fn assert_retained(reference: &WeakRef, message: &str) {
    for _attempt in 0..5 {
        tokio::task::yield_now().await;
    }
    assert!(reference.deref_is_some(), "{message}");
}

const RETAINED_PREPARED: &str = "retained Prepared must retain its immutable revisions";

/// What `settledLifecycle` keeps in `retainedSettledObjects`.
type SettledObjects = (Change, chord::delta::Prepared);

fn settled_lifecycle(retained: &mut Vec<SettledObjects>) -> (WeakRef, WeakRef) {
    let tracker = Arc::new(track(j(json!({ "payload": null }))));
    let mut change = tracker.begin_change();
    change
        .state()
        .unwrap()
        .set("payload", j(json!({ "rows": [{ "value": 1 }] })))
        .unwrap();
    let retained_prepared = change.prepare().unwrap();
    tracker.adopt(&retained_prepared).unwrap();
    retained.push((change, retained_prepared));

    let future_prepared = tracker
        .prepare_replace(j(json!({ "payload": { "rows": rows(50_000) } })))
        .unwrap();
    tracker.adopt(&future_prepared).unwrap();
    (
        WeakRef::Tracker(Arc::downgrade(&tracker)),
        WeakRef::to(&future_prepared.value()["payload"]["rows"]),
    )
}

/// Every revision `tracker` adopts after this is called, as weak references, so a scenario can check that adopting
/// over a revision frees it.
fn revision_roots(tracker: &Tracker, roots: &mut Vec<WeakRef>) {
    roots.push(WeakRef::to(&tracker.value()));
}

/// Checks that every revision in `roots` but the last, the current one, is freed.
async fn collect_obsolete_revisions(roots: &[WeakRef]) {
    let (current, obsolete) = roots.split_last().expect("revisions");
    for reference in obsolete {
        collect(reference).await;
    }
    assert!(current.deref_is_some());
}

pub(crate) async fn run(scenario: &str) {
    if scenario == "settled-lifecycle" {
        let mut retained_settled_objects = Vec::new();
        let references = settled_lifecycle(&mut retained_settled_objects);
        collect(&references.0).await;
        collect(&references.1).await;
    } else if scenario == "retained-settled-prepared" {
        let tracker = track(j(json!({ "payload": { "rows": rows(50_000) } })));
        let mut retained_large_prepared = Vec::new();
        let retain = |retained: &mut Vec<chord::delta::Prepared>| {
            let mut change = tracker.begin_change();
            change
                .state()
                .unwrap()
                .at("payload")
                .unwrap()
                .at("rows")
                .unwrap()
                .at(0)
                .unwrap()
                .set("value", -1.0)
                .unwrap();
            let prepared = change.prepare().unwrap();
            let references = (
                WeakRef::to(&prepared.base()["payload"]["rows"]),
                WeakRef::to(&prepared.value()["payload"]["rows"]),
            );
            tracker.adopt(&prepared).unwrap();
            retained.push(prepared);
            references
        };
        let references = retain(&mut retained_large_prepared);
        let replacement = tracker
            .prepare_replace(j(json!({ "payload": { "rows": [{ "value": 1 }] } })))
            .unwrap();
        tracker.adopt(&replacement).unwrap();
        drop(replacement);
        assert_retained(&references.0, RETAINED_PREPARED).await;
        assert_retained(&references.1, RETAINED_PREPARED).await;
        retained_large_prepared.clear();
        collect(&references.0).await;
        collect(&references.1).await;
    } else if scenario == "retained-settled-change" {
        let tracker = track(j(json!({ "payload": { "rows": rows(50_000) } })));
        let mut retained_settled_changes = Vec::new();
        let references = {
            let mut change = tracker.begin_change();
            change
                .state()
                .unwrap()
                .at("payload")
                .unwrap()
                .at("rows")
                .unwrap()
                .at(0)
                .unwrap()
                .set("value", -1.0)
                .unwrap();
            let prepared = change.prepare().unwrap();
            let references = (
                WeakRef::to(&prepared.base()["payload"]["rows"]),
                WeakRef::to(&prepared.value()["payload"]["rows"]),
            );
            tracker.adopt(&prepared).unwrap();
            retained_settled_changes.push(change);
            references
        };
        let replacement = tracker
            .prepare_replace(j(json!({ "payload": { "rows": [{ "value": 1 }] } })))
            .unwrap();
        tracker.adopt(&replacement).unwrap();
        drop(replacement);
        collect(&references.0).await;
        collect(&references.1).await;
        assert_eq!(retained_settled_changes.len(), 1);
    } else if scenario == "retained-settled-proxy" {
        let tracker = track(j(json!({
            "child": { "value": 0 },
            "payload": { "rows": rows(50_000) },
        })));
        let obsolete = WeakRef::to(&tracker.value()["payload"]["rows"]);
        let commit = || -> Draft {
            let mut change = tracker.begin_change();
            let held = change.state().unwrap().at("child").unwrap();
            held.set("value", 1.0).unwrap();
            let prepared = change.prepare().unwrap();
            tracker.adopt(&prepared).unwrap();
            held
        };
        let retained_settled_changes = [commit()];
        let replacement = tracker
            .prepare_replace(j(
                json!({ "child": { "value": 2 }, "payload": { "rows": [{ "value": 1 }] } }),
            ))
            .unwrap();
        tracker.adopt(&replacement).unwrap();
        drop(replacement);
        collect(&obsolete).await;
        let error = retained_settled_changes[0].get("value").unwrap_err();
        assert!(error.to_string().contains("settled"), "{error}");
    } else if scenario == "retained-large-settled-proxy" {
        let tracker = track(j(json!({ "rows": rows(100_000) })));
        let obsolete = WeakRef::to(&tracker.value()["rows"]);
        let commit = || -> Draft {
            let mut change = tracker.begin_change();
            let state_rows = change.state().unwrap().at("rows").unwrap();
            let held = state_rows.at(0).unwrap();
            for index in 1..5_000 {
                assert_eq!(
                    state_rows.at(index).unwrap().get("value").unwrap(),
                    Some(Json::Number(index as f64))
                );
            }
            held.set("value", -1.0).unwrap();
            let prepared = change.prepare().unwrap();
            tracker.adopt(&prepared).unwrap();
            held
        };
        let retained_settled_changes = [commit()];
        let replacement = tracker
            .prepare_replace(j(json!({ "rows": [{ "value": 1 }] })))
            .unwrap();
        tracker.adopt(&replacement).unwrap();
        drop(replacement);
        collect(&obsolete).await;
        let error = retained_settled_changes[0].get("value").unwrap_err();
        assert!(error.to_string().contains("settled"), "{error}");
    } else if scenario == "retained-large-placement-proxies" {
        #[derive(Clone, Copy, PartialEq)]
        enum Kind {
            Write,
            Writes,
            Insert,
            Override,
        }
        let mut retained_settled_changes: Vec<Draft> = Vec::new();
        let mut run = |kind: Kind| -> WeakRef {
            let tracker = track(j(json!({
                "child": { "value": 0 },
                "visited": rows(5_000),
                "first": null,
                "second": null,
                "rows": if kind == Kind::Override { json!([null]) } else { json!([]) },
            })));
            let mut change = tracker.begin_change();
            let state = change.state().unwrap();
            let visited = state.at("visited").unwrap();
            for index in 0..visited.len().unwrap() {
                let value = visited.at(index).unwrap().get("value").unwrap().unwrap();
                assert!(value.as_f64().unwrap() >= 0.0);
            }
            let held;
            if kind == Kind::Write || kind == Kind::Writes {
                held = state.at("child").unwrap();
                state.set("first", j(json!(vec![1; 50_000]))).unwrap();
                if kind == Kind::Writes {
                    state.set("second", j(json!(vec![2; 50_000]))).unwrap();
                }
            } else {
                held = state.at("rows").unwrap();
                if kind == Kind::Insert {
                    held.push([j(json!(vec![1; 50_000]))]).unwrap();
                } else {
                    held.set(0, j(json!(vec![1; 50_000]))).unwrap();
                }
            }
            let prepared = change.prepare().unwrap();
            let payload = if kind == Kind::Write || kind == Kind::Writes {
                prepared.value()["first"].clone()
            } else {
                prepared.value()["rows"][0].clone()
            };
            assert!(payload.is_container());
            let reference = WeakRef::to(&payload);
            drop(payload);
            tracker.adopt(&prepared).unwrap();
            drop(prepared);
            let replacement = tracker
                .prepare_replace(j(json!({
                    "child": { "value": 1 },
                    "visited": [],
                    "first": null,
                    "second": null,
                    "rows": [],
                })))
                .unwrap();
            tracker.adopt(&replacement).unwrap();
            retained_settled_changes.push(held);
            reference
        };
        let references = [
            run(Kind::Write),
            run(Kind::Writes),
            run(Kind::Insert),
            run(Kind::Override),
        ];
        for reference in &references {
            collect(reference).await;
        }
        for held in &retained_settled_changes {
            let error = held.get("length").unwrap_err();
            assert!(error.to_string().contains("settled"), "{error}");
        }
    } else if scenario == "stale-unprepared-change" {
        let tracker = track(j(json!({ "payload": { "rows": rows(50_000) } })));
        let mut stale = tracker.begin_change();
        stale
            .state()
            .unwrap()
            .at("payload")
            .unwrap()
            .at("rows")
            .unwrap()
            .at(0)
            .unwrap()
            .set("value", -1.0)
            .unwrap();
        let obsolete = WeakRef::to(&tracker.value()["payload"]["rows"]);
        let winner = tracker
            .prepare_replace(j(json!({ "payload": { "rows": [{ "value": 1 }] } })))
            .unwrap();
        tracker.adopt(&winner).unwrap();
        drop(winner);
        let error = stale.prepare().unwrap_err();
        assert!(error.to_string().contains("settled"), "{error}");
        let retained_settled_changes = [stale];
        collect(&obsolete).await;
        assert_eq!(retained_settled_changes.len(), 1);
    } else if scenario == "same-job-fast-cleanup" {
        let tracker = track(j(json!({ "rows": rows(100_000) })));
        let mut roots = Vec::new();
        revision_roots(&tracker, &mut roots);
        let commit = |value: f64, roots: &mut Vec<WeakRef>| {
            let mut change = tracker.begin_change();
            let draft = change.state().unwrap();
            let draft_rows = draft.at("rows").unwrap();
            for index in 0..4_094 {
                assert_eq!(
                    draft_rows.at(index).unwrap().get("value").unwrap(),
                    Some(Json::Number(index as f64))
                );
            }
            let last = draft_rows.len().unwrap() - 1;
            draft_rows.at(last).unwrap().set("value", value).unwrap();
            let prepared = change.prepare().unwrap();
            tracker.adopt(&prepared).unwrap();
            drop(prepared);
            revision_roots(&tracker, roots);
        };
        for value in 0..100 {
            commit(-f64::from(value) - 1.0, &mut roots);
        }
        collect_obsolete_revisions(&roots).await;
        let value = tracker.value();
        let last = value["rows"].as_array().unwrap().last().unwrap().clone();
        assert_eq!(last["value"], Json::Number(-100.0));
    } else if scenario == "same-job-folded-ops-cleanup" {
        let fields: serde_json::Map<String, serde_json::Value> = (0..5_000)
            .map(|index| (format!("field{index}"), json!(0)))
            .collect();
        let tracker = track(j(serde_json::Value::Object(fields)));
        let mut roots = Vec::new();
        revision_roots(&tracker, &mut roots);
        let commit = |value: f64, roots: &mut Vec<WeakRef>| {
            let mut change = tracker.begin_change();
            let state = change.state().unwrap();
            for index in 0..5_000 {
                state.set(format!("field{index}"), value).unwrap();
            }
            let prepared = change.prepare().unwrap();
            assert_eq!(prepared.ops().len(), 1);
            assert_eq!(prepared.ops()[0].verb(), "r");
            tracker.adopt(&prepared).unwrap();
            drop(prepared);
            revision_roots(&tracker, roots);
        };
        for value in 1..=100 {
            commit(f64::from(value), &mut roots);
        }
        collect_obsolete_revisions(&roots).await;
        assert_eq!(tracker.value()["field0"], Json::Number(100.0));
    } else if scenario == "adopted-changes-flat" {
        // Each change's context is tracked by the tracker until it is settled; adoption must drop every one, so a long
        // run of small changes keeps only the document, not a record per change.
        let tracker = track(j(json!({ "entries": [{ "id": 0, "text": "" }] })));
        let commit = || {
            let mut change = tracker.begin_change();
            let entry = change
                .state()
                .unwrap()
                .at("entries")
                .unwrap()
                .at(0)
                .unwrap();
            let text = entry.get("text").unwrap().unwrap();
            entry
                .set("text", format!("{} tok", text.as_str().unwrap()))
                .unwrap();
            tracker.adopt(&change.prepare().unwrap()).unwrap();
        };
        for _index in 0..1_000 {
            commit();
        }
        let mut roots = Vec::new();
        revision_roots(&tracker, &mut roots);
        for index in 0..10_000 {
            commit();
            revision_roots(&tracker, &mut roots);
            // Let pending work run, as between the jobs of real commits.
            if index % 100 == 0 {
                tokio::task::yield_now().await;
            }
        }
        collect_obsolete_revisions(&roots).await;
        let value = tracker.value();
        let Json::String(text) = &value["entries"][0]["text"] else {
            panic!("a string");
        };
        // The text itself grows 4 bytes per change; its buffer keeps at most twice what it holds.
        assert!(
            text.capacity() <= 2 * text.len(),
            "the text keeps {} bytes for {}",
            text.capacity(),
            text.len()
        );
        assert_eq!(pi_js::utf16_len(text), 4 * 11_000);
    } else if scenario == "abandoned-draft-released" {
        // The tracker holds its most recent open draft strongly: one dropped without settling stays until the
        // tracker's next change or adoption, which releases it.
        let abandon = |tracker: &Tracker| -> WeakRef {
            let change = tracker.begin_change();
            let state = change.state().unwrap();
            state
                .set("payload", j(json!({ "rows": rows(50_000) })))
                .unwrap();
            WeakRef::to(
                &state
                    .at("payload")
                    .unwrap()
                    .at("rows")
                    .unwrap()
                    .get(0)
                    .unwrap()
                    .unwrap(),
            )
        };
        let by_change = track(j(json!({ "value": 0, "payload": null })));
        let first = abandon(&by_change);
        assert_retained(&first, "the tracker holds its latest open draft").await;
        let mut next = by_change.begin_change();
        collect(&first).await;
        // A chain of abandoned drafts keeps only the latest.
        next.abort();
        let chain: Vec<WeakRef> = (0..20).map(|_| abandon(&by_change)).collect();
        let (latest, earlier) = chain.split_last().unwrap();
        for reference in earlier {
            collect(reference).await;
        }
        assert_retained(latest, "the tracker holds its latest open draft").await;
        by_change
            .adopt(
                &by_change
                    .prepare_replace(j(json!({ "value": 1, "payload": null })))
                    .unwrap(),
            )
            .unwrap();
        collect(latest).await;

        let by_adopt = track(j(json!({ "value": 0, "payload": null })));
        let dropped = abandon(&by_adopt);
        by_adopt
            .adopt(
                &by_adopt
                    .prepare_replace(j(json!({ "value": 1, "payload": null })))
                    .unwrap(),
            )
            .unwrap();
        collect(&dropped).await;
        assert_eq!(by_adopt.value(), j(json!({ "value": 1, "payload": null })));
    } else if scenario == "tracker-with-open-draft" {
        let mut retained_settled_changes: Vec<Change> = Vec::new();
        let mut open = || -> WeakRef {
            let tracker = Arc::new(track(j(json!({ "value": 0, "rows": rows(50_000) }))));
            let change = tracker.begin_change();
            change
                .state()
                .unwrap()
                .at("rows")
                .unwrap()
                .at(0)
                .unwrap()
                .set("value", -1.0)
                .unwrap();
            retained_settled_changes.push(change);
            let competitor = tracker.begin_change();
            competitor.state().unwrap().set("value", 1.0).unwrap();
            retained_settled_changes.push(competitor);
            WeakRef::Tracker(Arc::downgrade(&tracker))
        };
        collect(&open()).await;
        assert_eq!(retained_settled_changes.len(), 2);
    } else if scenario == "lifecycle-churn" {
        let tracker = track(j(json!({ "value": 0 })));
        for index in 0..100_000 {
            let mut change = tracker.begin_change();
            change
                .state()
                .unwrap()
                .set("value", f64::from(index))
                .unwrap();
            change.abort();
        }
        let prepared = tracker.prepare_replace(j(json!({ "value": 1 }))).unwrap();
        tracker.adopt(&prepared).unwrap();
        assert_eq!(tracker.value(), j(json!({ "value": 1 })));
    } else if scenario == "obsolete-revisions" {
        let tracker = track(j(json!({ "payload": { "rows": rows(50_000) } })));
        let old_root = WeakRef::to(&tracker.value()["payload"]["rows"]);
        let replace = |value: i32| {
            let prepared = tracker
                .prepare_replace(j(json!({ "payload": { "rows": [{ "value": value }] } })))
                .unwrap();
            tracker.adopt(&prepared).unwrap();
        };
        for value in 0..100 {
            replace(value);
        }
        collect(&old_root).await;
        assert_eq!(
            tracker.value(),
            j(json!({ "payload": { "rows": [{ "value": 99 }] } }))
        );
    } else {
        let tracker = track(j(json!({ "payload": null })));
        let reference = match scenario {
            "aborted-payload" => aborted_payload(&tracker),
            "unadopted-prepared" => unadopted_prepared(&tracker),
            "draft-proxies" => draft_proxies(&tracker),
            _ => panic!("unknown retention scenario: {scenario}"),
        };
        collect(&reference).await;
        assert_eq!(tracker.value(), j(json!({ "payload": null })));
    }
}
