//! Port of packages/durable/test/session-tables.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Upstream's typed `WorkTask` is a task over JSON values here; its records are the same.
//! - `toEqual` on records compares the Rust records (their equality ignores key order) or their JSON.
//! - Rust values own their JSON, so a payload changed after `appendEntry` cannot reach the entry; the case checks the
//!   stored data. A `NaN` cannot be a `serde_json::Value`, so the type refuses non-strict entry data before the
//!   Session sees it, and that part of the case is left out.
//! - A Rust string holds no lone surrogate, so the identity cases check the empty and NUL forms. The key cut inside a
//!   pair is the key with U+FFFD that upstream makes of it.

use std::marker::PhantomData;
use std::sync::Arc;

use chord::delta::Json;
use chord::json::JsonValue;
use futures::FutureExt;
use indexmap::IndexMap;
use pi_durable::documents::{AnyDocToken, define_doc, define_doc_family};
use pi_durable::errors::{ReadAfterWrite, StorageRequestError};
use pi_durable::ids::id_from_number;
use pi_durable::session::session::SessionImpl;
use pi_durable::session::transaction::Transaction;
use pi_durable::tasks::define_task;
use pi_durable::types::{
    CommitChange, CommitChangeFn, CommonDocDefinition, ConversationId, ConversationOwner,
    ConversationOwnership, ConversationQuery, ConversationRecord, DocArgs, DocDefinition,
    DocFamilyDefinition, DocumentCommitChange, DocumentFork, DocumentHistory, DocumentPoint,
    DocumentQuery, DocumentReader, DocumentScope, DocumentSemantics, EntryDraft, EntryQuery,
    EntryRecord, Session, Storage, StorageWrite, SubmissionCreate, SubmissionStatus,
    SubmissionType, TableCommitChange, Task, TaskDefinition, TaskId, TaskOptions, TaskOutcome,
    TaskOwnership, TaskQuery, TaskRecord, TaskState,
};
use pi_js::AbortReason;
use serde_json::json;

use crate::session_support::{
    assert_throws, change, context, create_conversation, document_changes, flush, message,
    open_test_session, tx_change,
};

type WorkTask = Task<JsonValue, JsonValue, JsonValue, ()>;

fn work_definition() -> TaskDefinition<JsonValue, JsonValue, JsonValue, ()> {
    let mut phases = IndexMap::new();
    for phase in ["start", "next"] {
        phases.insert(
            phase.to_owned(),
            Arc::new(|_, _, _| async { Ok(()) }.boxed()) as _,
        );
    }
    TaskDefinition {
        name: "test.work".to_owned(),
        version: 1,
        initial: Arc::new(|_input: &JsonValue| Ok(json!({ "phase": "start" }))),
        phases,
        abort: Arc::new(|_, _, _| async { Ok(()) }.boxed()),
        migrate: None,
        hooks: None,
    }
}

fn work_task() -> WorkTask {
    define_task(work_definition()).unwrap()
}

fn common(kind: &str) -> CommonDocDefinition {
    CommonDocDefinition {
        kind: kind.to_owned(),
        version: 1,
        migrate: None,
        checkpoint_when: Arc::new(|_, _, _| Ok(false)),
    }
}

/// `type Progress = { lines: string[] }`.
fn progress_doc() -> AnyDocToken {
    define_doc(DocDefinition::<JsonValue> {
        common: common("test.progress"),
        semantics: DocumentSemantics::Task,
        initial: Arc::new(|| Ok(Json::from(json!({ "lines": [] })))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

fn step_definition(kind: &str, semantics: DocumentSemantics) -> DocFamilyDefinition {
    DocFamilyDefinition {
        common: common(kind),
        semantics,
        initial: Arc::new(|_seed| Ok(Json::from(json!({ "lines": [] })))),
        _value: PhantomData,
    }
}

fn step_doc() -> AnyDocToken {
    define_doc_family(step_definition("test.step", DocumentSemantics::Task))
        .unwrap()
        .erased()
}

/// `type Notes = { text: string }`.
fn notes_doc() -> AnyDocToken {
    define_doc(DocDefinition::<JsonValue> {
        common: common("test.notes"),
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::AsOf,
        },
        initial: Arc::new(|| Ok(Json::from(json!({ "text": "" })))),
        _value: PhantomData,
    })
    .unwrap()
    .erased()
}

fn terminal(task: &TaskRecord) -> TaskRecord {
    TaskRecord {
        trace: None,
        links: None,
        id: task.id,
        conversation_id: task.conversation_id,
        kind: task.kind.clone(),
        version: task.version,
        input: task.input.clone(),
        owner: None,
        background: task.background,
        abort_requested: task.abort_requested,
        abort_reason: None,
        abandon_on_restart: None,
        state: TaskState::Terminal {
            outcome: TaskOutcome::Completed {
                result: json!({ "ok": true }),
            },
        },
        started_at: None,
        ended_at: None,
        restarts: None,
        memos: None,
        key_order: Default::default(),
    }
}

/// A task record of `test.work` with `state`, as upstream's literals write it.
fn work_record(
    id: TaskId,
    conversation_id: ConversationId,
    path: &str,
    abort_requested: bool,
    state: TaskState,
) -> TaskRecord {
    TaskRecord {
        trace: None,
        links: None,
        id,
        conversation_id,
        kind: work_definition().name,
        version: work_definition().version,
        input: json!({ "path": path }),
        owner: None,
        background: false,
        abort_requested,
        abort_reason: None,
        abandon_on_restart: None,
        state,
        started_at: None,
        ended_at: None,
        restarts: None,
        memos: None,
        key_order: Default::default(),
    }
}

fn pending_start() -> TaskState {
    TaskState::Pending {
        checkpoint: json!({ "phase": "start" }),
        wake: None,
    }
}

fn conversation_task(conversation_id: ConversationId) -> TaskOptions {
    TaskOptions {
        conversation_id: Some(conversation_id),
        ..TaskOptions::new(TaskOwnership::Conversation)
    }
}

async fn create_task(
    session: &SessionImpl,
    conversation_id: ConversationId,
    with_document: bool,
) -> TaskId {
    session
        .commit(
            tx_change(move |tx| {
                async move {
                    let task_id = tx
                        .create_task(
                            &work_task(),
                            json!({ "path": "a" }),
                            conversation_task(conversation_id),
                        )
                        .await?;
                    if with_document {
                        tx.doc(&progress_doc(), DocArgs::owned(task_id), None)
                            .await?
                            .at("lines")
                            .map_err(AbortReason::error)?
                            .push([Json::from("started")])
                            .map_err(AbortReason::error)?;
                    }
                    Ok(task_id)
                }
                .boxed()
            }),
            &context(),
            None,
        )
        .await
        .unwrap()
}

fn is_read_after_write<T: std::fmt::Debug>(result: Result<T, AbortReason>) -> bool {
    matches!(result, Err(error) if error.downcast_ref::<ReadAfterWrite>().is_some())
}

fn json_of(value: &impl serde::Serialize) -> JsonValue {
    serde_json::to_value(value).unwrap()
}

fn push_line(draft: &chord::delta::Draft, line: &str) -> Result<(), AbortReason> {
    draft
        .at("lines")
        .map_err(AbortReason::error)?
        .push([Json::from(line)])
        .map_err(AbortReason::error)?;
    Ok(())
}

fn conversation_of(change: &DocumentCommitChange) -> Option<ConversationId> {
    match change {
        DocumentCommitChange::Change {
            conversation_id, ..
        }
        | DocumentCommitChange::Retire {
            conversation_id, ..
        } => *conversation_id,
        DocumentCommitChange::Copy {
            conversation_id, ..
        } => Some(*conversation_id),
    }
}

mod session_transaction_tables {
    use super::*;
    use pretty_assertions::assert_eq;

    #[tokio::test]
    async fn allows_table_reads_only_before_the_first_table_write() {
        let test = open_test_session();
        let session = test.session.clone();
        let conversation_id = create_conversation(&session).await;
        session
            .commit(
                tx_change(move |tx| {
                    async move {
                        assert_eq!(
                            tx.conversation(conversation_id).await?,
                            Some(ConversationRecord {
                                id: conversation_id,
                                parent: None,
                                owner: None,
                            })
                        );
                        assert_eq!(
                            json_of(
                                &tx.scan_conversations(ConversationQuery::default(), 1, None)
                                    .await?
                            ),
                            json!({ "items": [{ "id": conversation_id }] })
                        );
                        let tasks = TaskQuery {
                            conversation_id: Some(conversation_id),
                            ..TaskQuery::default()
                        };
                        assert_eq!(
                            json_of(&tx.scan_tasks(tasks, 10, None).await?),
                            json!({ "items": [] })
                        );
                        assert_eq!(
                            json_of(
                                &tx.scan_entries(EntryQuery::new(conversation_id), 10, None)
                                    .await?
                            ),
                            json!({ "items": [] })
                        );
                        tx.append_entry(conversation_id, EntryDraft::new("note"))
                            .await?;
                        assert!(is_read_after_write(tx.conversation(conversation_id).await));
                        assert_throws(
                            tx.task(id_from_number(1)).await,
                            "Tx.task() cannot read tables after the first table write",
                        );
                        assert!(is_read_after_write(tx.entry(id_from_number(1)).await));
                        assert!(is_read_after_write(
                            tx.scan_conversations(ConversationQuery::default(), 10, None)
                                .await
                        ));
                        assert!(is_read_after_write(
                            tx.scan_entries(EntryQuery::new(conversation_id), 10, None)
                                .await
                        ));
                        // Document access remains available after table writes.
                        tx.doc(&notes_doc(), DocArgs::owned(conversation_id), None)
                            .await?
                            .set("text", "after write")
                            .map_err(AbortReason::error)?;
                        Ok(())
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .snapshot(&notes_doc(), DocArgs::owned(conversation_id), &context())
                .await
                .unwrap(),
            Some(Json::from(json!({ "text": "after write" })))
        );
    }

    #[tokio::test]
    async fn passes_caller_selected_limits_and_cursors_through_table_scans() {
        let test = open_test_session();
        let session = test.session.clone();
        let ids = [
            create_conversation(&session).await,
            create_conversation(&session).await,
            create_conversation(&session).await,
        ];
        session
            .commit(
                tx_change(move |tx| {
                    async move {
                        let first = tx
                            .scan_conversations(ConversationQuery::default(), 2, None)
                            .await?;
                        let first_ids: Vec<ConversationId> =
                            first.items.iter().map(|record| record.id).collect();
                        assert_eq!(first_ids, ids[..2]);
                        assert!(first.next.is_some());
                        let second = tx
                            .scan_conversations(ConversationQuery::default(), 2, first.next)
                            .await?;
                        let second_ids: Vec<ConversationId> =
                            second.items.iter().map(|record| record.id).collect();
                        assert_eq!(second_ids, ids[2..]);
                        assert!(second.next.is_none());
                        Ok(())
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn treats_synchronous_settask_as_the_first_table_write() {
        let test = open_test_session();
        let session = test.session.clone();
        let conversation_id = create_conversation(&session).await;
        let task_id = create_task(&session, conversation_id, false).await;
        session
            .commit_with(
                change(move |tx: &Transaction| {
                    async move {
                        let task = tx.task(task_id).await?.unwrap();
                        tx.set_task(task)?;
                        assert!(is_read_after_write(tx.task(task_id).await));
                        Ok(())
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn creates_conversations_entries_and_tasks_with_minted_ids() {
        let test = open_test_session();
        let (session, storage, publications) = (
            test.session.clone(),
            test.storage.clone(),
            test.publications.clone(),
        );
        let (conversation, first, headed, task) = session
            .commit(
                tx_change(|tx| {
                    async move {
                        let conversation = tx
                            .create_conversation(ConversationOwnership::Ownerless)
                            .await?;
                        let first = tx
                            .append_entry(
                                conversation.id,
                                EntryDraft {
                                    data: Some(json!("one")),
                                    ..EntryDraft::new("note")
                                },
                            )
                            .await?;
                        let headed = tx
                            .append_entry(
                                conversation.id,
                                EntryDraft {
                                    head: Some(pi_durable::types::DraftHead::SelfEntry),
                                    ..EntryDraft::new("summary")
                                },
                            )
                            .await?;
                        let task = tx
                            .create_task(
                                &work_task(),
                                json!({ "path": "x" }),
                                TaskOptions {
                                    background: Some(true),
                                    ..conversation_task(conversation.id)
                                },
                            )
                            .await?;
                        Ok((conversation, first, headed, task))
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let ids: std::collections::HashSet<u64> =
            [conversation.id.0, first.id.0, headed.id.0, task.0]
                .into_iter()
                .collect();
        assert_eq!(ids.len(), 4);
        assert_eq!(headed.head, Some(headed.id));
        assert_eq!(
            json_of(&first),
            json!({
                "id": first.id,
                "conversationId": conversation.id,
                "kind": "note",
                "data": "one",
            })
        );
        assert_eq!(
            storage
                .entry(headed.id, &context())
                .await
                .unwrap()
                .unwrap()
                .entry,
            headed
        );
        assert_eq!(
            json_of(&storage.task(task, &context()).await.unwrap()),
            json!({
                "id": task,
                "conversationId": conversation.id,
                "kind": "test.work",
                "version": 1,
                "input": { "path": "x" },
                "background": true,
                "abortRequested": false,
                "state": { "status": "pending", "checkpoint": { "phase": "start" } },
            })
        );
        flush().await;
        let changes = publications.last().changes;
        assert_eq!(changes.len(), 4);
        let admitted = storage.last_admitted();
        let tables: Vec<TableCommitChange> = changes
            .iter()
            .map(|change| match change {
                CommitChange::Table(table) => table.clone(),
                CommitChange::Document(document) => panic!("unexpected {document:?}"),
            })
            .collect();
        for table in &tables {
            assert!(
                admitted
                    .iter()
                    .any(|write| json_of(write) == json_of(table)),
                "{table:?} was admitted"
            );
        }
        let mut types: Vec<&str> = tables
            .iter()
            .map(|table| match table {
                TableCommitChange::Conversation { .. } => "conversation",
                TableCommitChange::Entry { .. } => "entry",
                TableCommitChange::Task { .. } => "task",
                TableCommitChange::Submission { .. } => "submission",
            })
            .collect();
        types.sort_unstable();
        assert_eq!(types, vec!["conversation", "entry", "entry", "task"]);
        let published_conversation = tables.iter().find_map(|table| match table {
            TableCommitChange::Conversation { value } => Some(value.clone()),
            _ => None,
        });
        assert_eq!(published_conversation, Some(conversation));
        let entries: Vec<EntryRecord> = tables
            .iter()
            .filter_map(|table| match table {
                TableCommitChange::Entry { value } => Some(value.clone()),
                _ => None,
            })
            .collect();
        assert!(entries.contains(&first));
        assert!(entries.contains(&headed));
        assert_throws(
            session
                .commit(
                    tx_change(|tx| {
                        async move {
                            tx.create_task(
                                &work_task(),
                                json!({ "path": "x" }),
                                TaskOptions::new(TaskOwnership::Conversation),
                            )
                            .await
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await,
            "requires options.conversationId",
        );
        assert_throws(
            session
                .commit(
                    tx_change(|tx| {
                        async move {
                            tx.append_entry(id_from_number(12345), EntryDraft::new("note"))
                                .await
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await,
            "Conversation 12345 does not exist",
        );
    }

    #[tokio::test]
    async fn creates_a_conversation_with_an_explicitly_staged_task_owner() {
        let test = open_test_session();
        let (session, storage) = (test.session.clone(), test.storage.clone());
        let parent_id = create_conversation(&session).await;
        let (supervisor_id, child) = session
            .commit(
                tx_change(move |tx| {
                    async move {
                        let supervisor_id = tx
                            .create_task(
                                &work_task(),
                                json!({ "path": "background" }),
                                TaskOptions {
                                    background: Some(true),
                                    ..conversation_task(parent_id)
                                },
                            )
                            .await?;
                        let child = tx
                            .create_conversation(ConversationOwnership::Task {
                                task_id: supervisor_id,
                            })
                            .await?;
                        Ok((supervisor_id, child))
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();

        assert_eq!(
            child.owner,
            Some(ConversationOwner {
                conversation_id: parent_id,
                task_id: supervisor_id,
            })
        );
        assert_eq!(
            storage.conversation(child.id, &context()).await.unwrap(),
            Some(child.clone())
        );

        let child_id = child.id;
        assert_throws(
            session
                .commit_with(
                    change(move |tx: &Transaction| {
                        async move {
                            let supervisor = tx.task(supervisor_id).await?.unwrap();
                            tx.set_task(TaskRecord {
                                conversation_id: child_id,
                                ..supervisor
                            })
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                    None,
                )
                .await,
            &format!("Task {supervisor_id} cannot change conversations"),
        );
        assert_eq!(
            storage
                .task(supervisor_id, &context())
                .await
                .unwrap()
                .map(|task| task.conversation_id),
            Some(parent_id)
        );
    }

    #[tokio::test]
    async fn rejects_missing_terminal_and_abort_marked_conversation_owners_atomically() {
        let test = open_test_session();
        let (session, storage) = (test.session.clone(), test.storage.clone());
        let parent_id = create_conversation(&session).await;
        let moved_staged_task_id = Arc::new(parking_lot::Mutex::new(None::<TaskId>));
        let moved = moved_staged_task_id.clone();
        assert_throws(
            session
                .commit_with(
                    change(move |tx: &Transaction| {
                        async move {
                            let task_id = tx
                                .create_task(
                                    &work_task(),
                                    json!({ "path": "move" }),
                                    conversation_task(parent_id).into(),
                                )
                                .await?;
                            *moved.lock() = Some(task_id);
                            tx.set_task(work_record(
                                task_id,
                                id_from_number(998),
                                "move",
                                false,
                                pending_start(),
                            ))
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                    None,
                )
                .await,
            "cannot change conversations",
        );
        let moved_staged_task_id = moved_staged_task_id
            .lock()
            .expect("Expected a staged task ID");
        assert_eq!(
            storage
                .task(moved_staged_task_id, &context())
                .await
                .unwrap(),
            None
        );

        let missing_task_id: TaskId = id_from_number(999);
        assert_throws(
            session
                .commit(
                    tx_change(move |tx| {
                        async move {
                            tx.create_conversation(ConversationOwnership::Task {
                                task_id: missing_task_id,
                            })
                            .await
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await,
            "Conversation owner task 999 does not exist",
        );

        let rejected_child_id = Arc::new(parking_lot::Mutex::new(None::<ConversationId>));
        let rejected = rejected_child_id.clone();
        assert_throws(
            session
                .commit_with(
                    change(move |tx: &Transaction| {
                        async move {
                            let supervisor_id = tx
                                .create_task(
                                    &work_task(),
                                    json!({ "path": "aborting" }),
                                    conversation_task(parent_id).into(),
                                )
                                .await?;
                            *rejected.lock() = Some(
                                tx.create_conversation(ConversationOwnership::Task {
                                    task_id: supervisor_id,
                                })
                                .await?
                                .id,
                            );
                            tx.set_task(work_record(
                                supervisor_id,
                                parent_id,
                                "aborting",
                                true,
                                pending_start(),
                            ))
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                    None,
                )
                .await,
            "is abort-marked",
        );
        let rejected_child_id = rejected_child_id
            .lock()
            .expect("Expected a rejected child ID");
        assert_eq!(
            storage
                .conversation(rejected_child_id, &context())
                .await
                .unwrap(),
            None
        );

        assert_throws(
            session
                .commit_with(
                    change(move |tx: &Transaction| {
                        async move {
                            let supervisor_id = tx
                                .create_task(
                                    &work_task(),
                                    json!({ "path": "terminal" }),
                                    conversation_task(parent_id).into(),
                                )
                                .await?;
                            tx.create_conversation(ConversationOwnership::Task {
                                task_id: supervisor_id,
                            })
                            .await?;
                            tx.set_task(work_record(
                                supervisor_id,
                                parent_id,
                                "terminal",
                                false,
                                TaskState::Terminal {
                                    outcome: TaskOutcome::Completed {
                                        result: json!({ "ok": true }),
                                    },
                                },
                            ))
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                    None,
                )
                .await,
            "is terminal",
        );

        let terminal_owner_id = create_task(&session, parent_id, false).await;
        session
            .commit_with(
                change(move |tx: &Transaction| {
                    async move {
                        let task = tx.task(terminal_owner_id).await?.unwrap();
                        tx.set_task(terminal(&task))
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        assert_throws(
            session
                .commit(
                    tx_change(move |tx| {
                        async move {
                            tx.create_conversation(ConversationOwnership::Task {
                                task_id: terminal_owner_id,
                            })
                            .await
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await,
            "is terminal",
        );
    }

    #[tokio::test]
    async fn takes_ownership_of_table_json_and_rejects_non_strict_values() {
        let test = open_test_session();
        let (session, storage) = (test.session.clone(), test.storage.clone());
        let conversation_id = create_conversation(&session).await;
        let mut payload = json!({ "nested": { "value": 1 } });
        let appended = payload.clone();
        let entry = session
            .commit(
                tx_change(move |tx| {
                    async move {
                        tx.append_entry(
                            conversation_id,
                            EntryDraft {
                                data: Some(appended),
                                ..EntryDraft::new("data")
                            },
                        )
                        .await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        payload["nested"]["value"] = json!(2);
        assert_eq!(
            storage
                .entry(entry.id, &context())
                .await
                .unwrap()
                .unwrap()
                .entry
                .data,
            Some(json!({ "nested": { "value": 1 } }))
        );
        let omitted = session
            .commit(
                tx_change(move |tx| {
                    async move {
                        tx.append_entry(
                            conversation_id,
                            EntryDraft {
                                data: None,
                                ..EntryDraft::new("omitted")
                            },
                        )
                        .await
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert!(json_of(&omitted).get("data").is_none());
        let stored = storage
            .entry(omitted.id, &context())
            .await
            .unwrap()
            .unwrap()
            .entry;
        assert!(json_of(&stored).get("data").is_none());
        // `data: Number.NaN` is not a `serde_json::Value`: the type refuses it before any commit.
    }

    #[tokio::test]
    async fn checks_identities_where_they_come_in_kinds_at_definition_keys_made_well_formed_request_ids_refused()
     {
        let test = open_test_session();
        let (session, storage) = (test.session.clone(), test.storage.clone());
        let conversation_id = create_conversation(&session).await;
        let cache = |kind: &str| {
            define_doc_family(step_definition(kind, DocumentSemantics::Session))
                .map(|token| token.erased())
        };
        // Upstream also refuses a lone surrogate, which a Rust string cannot hold.
        {
            let name = "nul.\0";
            let refused = define_task(TaskDefinition {
                name: name.to_owned(),
                ..work_definition()
            })
            .err()
            .expect("the task kind is refused");
            assert!(refused.message.contains("Task kind"), "{}", refused.message);
            let refused = cache(name).err().expect("the document kind is refused");
            assert!(
                refused.message.contains("Document kind"),
                "{}",
                refused.message
            );
        }
        let commits = storage.commit_count();
        async fn rejects<T: std::fmt::Debug + Send + 'static>(
            session: &SessionImpl,
            change: CommitChangeFn<'static, T>,
            expected: &str,
        ) {
            assert_throws(session.commit(change, &context(), None).await, expected);
        }
        for request_id in ["", "nul.\0"] {
            let request = request_id.to_owned();
            rejects(
                &session,
                tx_change(move |tx| {
                    async move {
                        tx.create_submission(SubmissionCreate {
                            trace: None,
                            conversation_id,
                            request_id: Some(request),
                            notify: None,
                            type_: SubmissionType::Input,
                            status: SubmissionStatus::Queued,
                            entry: None,
                            answer: None,
                            reason: None,
                            detail: None,
                        })
                        .await
                    }
                    .boxed()
                }),
                "Request ID",
            )
            .await;
            let request = request_id.to_owned();
            rejects(
                &session,
                tx_change(move |tx| {
                    async move { tx.submission_by_request(conversation_id, &request).await }.boxed()
                }),
                "Request ID",
            )
            .await;
        }
        for key in ["", "nul.\0"] {
            let token = cache("test.cache").unwrap();
            let key = key.to_owned();
            rejects(
                &session,
                tx_change(move |tx| {
                    async move {
                        tx.doc(&token, DocArgs::key(key), Some(JsonValue::Null))
                            .await
                            .map(|_| ())
                    }
                    .boxed()
                }),
                "Document key",
            )
            .await;
        }
        assert_eq!(storage.commit_count(), commits);
        // A key cut inside a pair: its lone surrogate becomes U+FFFD, as in Chord's store, in the record and every
        // lookup. A Rust string holds the key upstream makes of it.
        let token = cache("test.cache").unwrap();
        session
            .commit(
                tx_change(move |tx| {
                    async move {
                        tx.doc(&token, DocArgs::key("cut.\u{fffd}"), Some(JsonValue::Null))
                            .await
                            .map(|_| ())
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let created = storage
            .last_commit()
            .into_iter()
            .find_map(|write| match write {
                StorageWrite::DocumentCreate { record, .. } => Some(record),
                _ => None,
            })
            .expect("a document was created");
        assert_eq!(created.key.as_deref(), Some("cut.\u{fffd}"));
        let found = session
            .read_on_line(|line| {
                async move {
                    line.find_document(
                        &pi_durable::types::DocumentAddress {
                            kind: "test.cache".to_owned(),
                            key: Some("cut.\u{fffd}".to_owned()),
                            scope: DocumentScope::Session,
                        },
                        DocumentPoint::Current,
                        &context(),
                    )
                    .await
                }
                .boxed()
            })
            .await
            .unwrap();
        assert_eq!(
            found.and_then(|record| record.key).as_deref(),
            Some("cut.\u{fffd}")
        );
        // A leading quote and a well-formed pair are text like any other; the Session is not failed.
        let token = cache("\"quoted").unwrap();
        session
            .commit(
                tx_change(move |tx| {
                    async move {
                        tx.doc(
                            &token,
                            DocArgs::key("pair.\u{1f600}"),
                            Some(JsonValue::Null),
                        )
                        .await
                        .map(|_| ())
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(storage.commit_count(), commits + 2);
    }

    #[tokio::test]
    async fn refuses_a_read_of_an_identity_storage_cannot_keep_before_storage_failing_only_that_read()
     {
        let test = open_test_session();
        let (session, storage) = (test.session.clone(), test.storage.clone());
        let conversation_id = create_conversation(&session).await;
        let scope = DocumentScope::Session;
        let reads = storage
            .document_read_count
            .load(std::sync::atomic::Ordering::SeqCst);
        #[track_caller]
        fn refused<T: std::fmt::Debug>(result: Result<T, AbortReason>, expected: &str) {
            let error = result.expect_err("the read is refused");
            assert!(
                error.downcast_ref::<StorageRequestError>().is_some(),
                "a StorageRequestError: {error:?}"
            );
            assert!(message(&error).contains(expected), "{error:?}");
        }
        // An empty request ID would otherwise find the submission without one where Storage keeps none as `""`.
        for request_id in ["", "nul.\0"] {
            refused(
                session
                    .read_on_line(move |line| {
                        async move {
                            line.submission_by_request(conversation_id, request_id, &context())
                                .await
                        }
                        .boxed()
                    })
                    .await,
                "Request ID",
            );
        }
        refused(
            session
                .read_on_line(|line| {
                    async move {
                        let query = TaskQuery {
                            kind: Some("nul.\0".to_owned()),
                            ..TaskQuery::default()
                        };
                        line.scan_tasks(&query, 10, None, &context()).await
                    }
                    .boxed()
                })
                .await,
            "Task kind",
        );
        refused(
            session
                .read_on_line(move |line| {
                    async move {
                        line.find_document(
                            &pi_durable::types::DocumentAddress {
                                kind: "k".to_owned(),
                                key: Some(String::new()),
                                scope,
                            },
                            DocumentPoint::Current,
                            &context(),
                        )
                        .await
                    }
                    .boxed()
                })
                .await,
            "Document key",
        );
        refused(
            session
                .read_on_line(move |line| {
                    async move {
                        let query = DocumentQuery {
                            scope,
                            at: DocumentPoint::Current,
                            kind: Some("nul.\0".to_owned()),
                        };
                        line.scan_documents(&query, 10, None, &context()).await
                    }
                    .boxed()
                })
                .await,
            "Document kind",
        );
        assert_eq!(
            storage
                .document_read_count
                .load(std::sync::atomic::Ordering::SeqCst),
            reads
        );
        assert_eq!(
            session
                .commit(
                    tx_change(move |tx| {
                        async move { tx.submission_by_request(conversation_id, "known").await }
                            .boxed()
                    }),
                    &context(),
                    None,
                )
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn replaces_task_records_completely() {
        let test = open_test_session();
        let (session, storage) = (test.session.clone(), test.storage.clone());
        let conversation_id = create_conversation(&session).await;
        let task_id = create_task(&session, conversation_id, false).await;
        session
            .commit_with(
                change(move |tx: &Transaction| {
                    async move {
                        let task = tx.task(task_id).await?.unwrap();
                        let mut memos = serde_json::Map::new();
                        memos.insert("choice".to_owned(), json!("b"));
                        tx.set_task(TaskRecord {
                            trace: None,
                            links: None,
                            id: task.id,
                            conversation_id: task.conversation_id,
                            kind: task.kind,
                            version: task.version,
                            input: task.input,
                            owner: None,
                            background: task.background,
                            abort_requested: task.abort_requested,
                            abort_reason: None,
                            abandon_on_restart: None,
                            state: TaskState::Running {
                                checkpoint: json!({ "phase": "next", "step": 2 }),
                                wake: None,
                            },
                            started_at: None,
                            ended_at: None,
                            restarts: None,
                            memos: Some(memos),
                            key_order: Default::default(),
                        })
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        let stored = json_of(&storage.task(task_id, &context()).await.unwrap());
        assert_eq!(
            stored["state"],
            json!({ "status": "running", "checkpoint": { "phase": "next", "step": 2 } })
        );
        assert_eq!(stored["memos"], json!({ "choice": "b" }));
    }

    #[tokio::test]
    async fn creates_a_task_and_then_its_document_in_one_transaction_without_readafterwrite() {
        let test = open_test_session();
        let (session, publications) = (test.session.clone(), test.publications.clone());
        let conversation_id = create_conversation(&session).await;
        let task_id = session
            .commit(
                tx_change(move |tx| {
                    async move {
                        let created_task_id = tx
                            .create_task(
                                &work_task(),
                                json!({ "path": "a" }),
                                conversation_task(conversation_id),
                            )
                            .await?;
                        // Validation uses the candidate task record, not a caller table read.
                        push_line(
                            &tx.doc(&progress_doc(), DocArgs::owned(created_task_id), None)
                                .await?,
                            "created",
                        )?;
                        push_line(
                            &tx.doc(
                                &step_doc(),
                                DocArgs::owned_key(created_task_id, "one"),
                                Some(JsonValue::Null),
                            )
                            .await?,
                            "step",
                        )?;
                        Ok(created_task_id)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(
            session
                .snapshot(&progress_doc(), DocArgs::owned(task_id), &context())
                .await
                .unwrap(),
            Some(Json::from(json!({ "lines": ["created"] })))
        );
        flush().await;
        let publication = publications.last();
        let documents = document_changes(&publication);
        assert!(publication.changes.iter().any(|change| matches!(
            change,
            CommitChange::Table(TableCommitChange::Task { value }) if value.id == task_id
        )));
        assert_eq!(documents.len(), 2);
        // Task documents derive their conversation from the task record.
        for document in &documents {
            assert_eq!(conversation_of(document), Some(conversation_id));
        }

        session
            .commit(
                tx_change(move |tx| {
                    async move {
                        tx.create_conversation(ConversationOwnership::Ownerless)
                            .await?;
                        push_line(
                            &tx.doc(&progress_doc(), DocArgs::owned(task_id), None)
                                .await?,
                            "committed task",
                        )
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        flush().await;
        assert_eq!(
            conversation_of(&document_changes(&publications.last())[0]),
            Some(conversation_id)
        );
    }

    #[tokio::test]
    async fn rejects_task_documents_after_a_terminal_candidate() {
        let test = open_test_session();
        let session = test.session.clone();
        let conversation_id = create_conversation(&session).await;
        let task_id = create_task(&session, conversation_id, true).await;
        session
            .commit_with(
                change(move |tx: &Transaction| {
                    async move {
                        let task = tx.task(task_id).await?.unwrap();
                        let progress = tx
                            .doc(&progress_doc(), DocArgs::owned(task_id), None)
                            .await?;
                        tx.set_task(terminal(&task))?;
                        let expected = format!("Task {task_id} is terminal");
                        assert_throws(
                            tx.doc(&progress_doc(), DocArgs::owned(task_id), None).await,
                            &expected,
                        );
                        assert_throws(
                            tx.doc(
                                &step_doc(),
                                DocArgs::owned_key(task_id, "late"),
                                Some(JsonValue::Null),
                            )
                            .await,
                            &expected,
                        );
                        assert_throws(tx.set_task(task), "terminal candidate");
                        push_line(&progress, "final")
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        assert_throws(
            session
                .commit(
                    tx_change(move |tx| {
                        async move {
                            tx.doc(&progress_doc(), DocArgs::owned(task_id), None)
                                .await
                                .map(|_| ())
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await,
            &format!("Task {task_id} is terminal"),
        );
    }

    #[tokio::test]
    async fn retires_task_documents_at_terminal_settlement_including_documents_created_in_the_same_transaction()
     {
        let test = open_test_session();
        let (session, storage, publications) = (
            test.session.clone(),
            test.storage.clone(),
            test.publications.clone(),
        );
        let conversation_id = create_conversation(&session).await;
        let task_id = create_task(&session, conversation_id, true).await;
        session
            .commit(
                tx_change(move |tx| {
                    async move {
                        push_line(
                            &tx.doc(
                                &step_doc(),
                                DocArgs::owned_key(task_id, "committed"),
                                Some(JsonValue::Null),
                            )
                            .await?,
                            "x",
                        )
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        flush().await;
        let published = publications.len();
        session
            .commit_with(
                change(move |tx: &Transaction| {
                    async move {
                        let task = tx.task(task_id).await?.unwrap();
                        push_line(
                            &tx.doc(
                                &step_doc(),
                                DocArgs::owned_key(task_id, "new"),
                                Some(JsonValue::Null),
                            )
                            .await?,
                            "created then retired",
                        )?;
                        tx.set_task(terminal(&task))
                    }
                    .boxed()
                }),
                &context(),
                None,
                None,
            )
            .await
            .unwrap();
        let writes = storage.last_commit();
        assert_eq!(writes.len(), 5);
        assert_eq!(
            writes
                .iter()
                .filter(|write| matches!(write, StorageWrite::Task { .. }))
                .count(),
            1
        );
        let creations: Vec<_> = writes
            .iter()
            .filter_map(|write| match write {
                StorageWrite::DocumentCreate { record, .. } => Some(record.clone()),
                _ => None,
            })
            .collect();
        let retirements: Vec<_> = writes
            .iter()
            .filter_map(|write| match write {
                StorageWrite::DocumentRetire { id } => Some(*id),
                _ => None,
            })
            .collect();
        assert_eq!(creations.len(), 1);
        assert_eq!(retirements.len(), 3);
        assert!(retirements.contains(&creations[0].id));
        flush().await;
        assert_eq!(publications.len(), published + 1);
        let publication = publications.last();
        let documents = document_changes(&publication);
        assert_eq!(
            publication
                .changes
                .iter()
                .filter(|change| matches!(
                    change,
                    CommitChange::Table(TableCommitChange::Task { .. })
                ))
                .count(),
            1
        );
        let kinds: Vec<&str> = documents
            .iter()
            .map(|document| match document {
                DocumentCommitChange::Change { .. } => "change",
                DocumentCommitChange::Retire { .. } => "retire",
                DocumentCommitChange::Copy { .. } => "copy",
            })
            .collect();
        assert_eq!(kinds, vec!["retire", "retire", "retire"]);
        for document in &documents {
            assert_eq!(conversation_of(document), Some(conversation_id));
        }
        assert_eq!(
            session
                .snapshot(&progress_doc(), DocArgs::owned(task_id), &context())
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            session
                .snapshot(
                    &step_doc(),
                    DocArgs::owned_key(task_id, "committed"),
                    &context()
                )
                .await
                .unwrap(),
            None
        );
        let alive = storage
            .scan_documents(
                &DocumentQuery {
                    scope: DocumentScope::Task { task_id },
                    at: DocumentPoint::Current,
                    kind: None,
                },
                10,
                None,
                &context(),
            )
            .await
            .unwrap();
        assert_eq!(alive.items, vec![]);
        assert_throws(
            session
                .commit_with(
                    change(move |tx: &Transaction| {
                        async move {
                            let task = tx.task(task_id).await?.unwrap();
                            tx.set_task(terminal(&task))
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                    None,
                )
                .await,
            &format!("Task {task_id} is already terminal"),
        );
    }

    #[tokio::test]
    async fn validates_document_owners() {
        let test = open_test_session();
        let session = test.session.clone();
        assert_throws(
            session
                .commit(
                    tx_change(|tx| {
                        async move {
                            tx.doc(&progress_doc(), DocArgs::owned(TaskId(4242)), None)
                                .await
                                .map(|_| ())
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await,
            "Task 4242 does not exist",
        );
        assert_throws(
            session
                .commit(
                    tx_change(|tx| {
                        async move {
                            tx.doc(&notes_doc(), DocArgs::owned(ConversationId(4242)), None)
                                .await
                                .map(|_| ())
                        }
                        .boxed()
                    }),
                    &context(),
                    None,
                )
                .await,
            "Conversation 4242 does not exist",
        );
    }
}
