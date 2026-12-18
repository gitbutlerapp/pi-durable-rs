use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

use pi_durable_rs_ai::types::{Message, UserMessage, UserRole};
use pi_durable_rs_chord::delta::{Draft, Json};
use pi_durable_rs_js::AbortReason;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::documents::define_doc;
use crate::entries::USER_ENTRY;
use crate::harness::types::{InputEntry, QueueMode, UserInput};
use crate::types::{
    CommonDocDefinition, ConversationDocToken, ConversationId, DocArgs, DocDefinition,
    DocumentFork, DocumentHistory, DocumentSemantics, DraftHead, EntryDraft, EntryId, EntryRecord,
    Id, KeyOrder, SubmissionId, SubmissionSettlement, Tx,
};

/// `InboxItem.mode` of an input.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InboxInputMode {
    Steer,
    FollowUp,
}

/// `InboxItem.onAbort`: submitted with `onAbort: "keep"`, so an abort leaves it queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InboxOnAbort {
    Keep,
}

/// A queued submission: user input for a run, with the entry it is placed as when not `pi.user`, or an entry write.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum InboxItem {
    Input {
        id: SubmissionId,
        mode: InboxInputMode,
        content: UserInput,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        entry: Option<InputEntry>,
        #[serde(rename = "onAbort", default, skip_serializing_if = "Option::is_none")]
        on_abort: Option<InboxOnAbort>,
    },
    /// `entry` is an `EntryDraft`, stored as plain JSON.
    Write {
        id: SubmissionId,
        mode: InboxWriteMode,
        entry: EntryDraft,
    },
}

impl InboxItem {
    /// The queued submission's ID.
    pub fn id(&self) -> SubmissionId {
        match self {
            Self::Input { id, .. } | Self::Write { id, .. } => *id,
        }
    }
}

/// A queued input that an abort withdrew: its inbox item as stored, and its conversation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WithdrawnInput {
    pub id: SubmissionId,
    pub mode: InboxInputMode,
    pub content: UserInput,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<InputEntry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_abort: Option<InboxOnAbort>,
    pub conversation_id: ConversationId,
}

/// `InboxItem.mode` of a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum InboxWriteMode {
    Write,
}

/// Built-in queue of one conversation's submissions waiting for a boundary, in ID order.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct InboxState {
    pub items: Vec<InboxItem>,
}

/// `pi.inbox`, v1: conversation scope, history `latest`, fork `initial`, checkpointed when empty.
pub static INBOX_DOC: LazyLock<ConversationDocToken<InboxState>> = LazyLock::new(|| {
    define_doc(DocDefinition {
        common: CommonDocDefinition {
            kind: "pi.inbox".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|value, _, _| {
                Ok(value
                    .get("items")
                    .and_then(Json::as_array)
                    .is_some_and(Vec::is_empty))
            }),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(|| Ok(Json::from(serde_json::json!({ "items": [] })))),
        _value: PhantomData,
    })
    .expect("pi.inbox is a valid document definition")
});

/// The settings a boundary reads, on the Session line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueueModes {
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
}

/// What a boundary reads before the commit's first table write, and the newest head it has seen so far.
pub struct Boundary {
    pub conversation_id: ConversationId,
    /// The draft of `pi.inbox`.
    pub inbox: Draft,
    pub steering_mode: QueueMode,
    pub follow_up_mode: QueueMode,
    /// Start of the active range, the newest head marker's `head`; advanced by heads written in this commit.
    pub head: Option<EntryId>,
}

/// Selected user items, in ID order, the first entry the boundary placed, a write's or a user item's (a run it
/// starts begins there, `LiveRun.first`), and whether a `head: "self"` write (a reset) was placed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundaryResult {
    pub users: Vec<SubmissionId>,
    pub first: Option<EntryId>,
    pub reset: bool,
}

/// Where a boundary is: after a tool round, or at the end of a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BoundaryAt {
    PostTools,
    Final,
}

/// A typed value of a draft's JSON.
fn read_json<T: DeserializeOwned>(value: &Json) -> Result<T, AbortReason> {
    pi_durable_rs_js::from_value(value.to_value()).map_err(AbortReason::error)
}

/// The draft of `pi.inbox`'s `items` and the items it holds.
fn inbox_items(inbox: &Draft) -> Result<(Draft, Vec<InboxItem>), AbortReason> {
    let items = inbox.at("items").map_err(AbortReason::error)?;
    let values = read_json(&items.value().map_err(AbortReason::error)?)?;
    Ok((items, values))
}

/// Read what a boundary needs. Table reads must precede the commit's first table write, so callers prepare the
/// boundary at the start of their commit.
pub async fn prepare_boundary(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    modes: QueueModes,
) -> Result<Boundary, AbortReason> {
    let head = tx
        .latest_head_marker(conversation_id)
        .await?
        .and_then(|marker| marker.head);
    let inbox = tx
        .doc(&INBOX_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await?;
    Ok(Boundary {
        conversation_id,
        inbox,
        steering_mode: modes.steering_mode,
        follow_up_mode: modes.follow_up_mode,
        head,
    })
}

/// Place the queued items a boundary selects: every write, the first or all steers, and at `final` the
/// first or all follow-ups. A selected reset turns a `postTools` boundary into `final`. Writes are placed first and
/// user items after them, each in ID order, so user items queued before a reset run in the new context. A write whose
/// head targets an entry before the active range, including a range started earlier in this commit, is stale.
/// Selected and stale items are removed positionally.
pub async fn apply_boundary(
    tx: &dyn Tx,
    boundary: &mut Boundary,
    at: BoundaryAt,
    now: f64,
) -> Result<BoundaryResult, AbortReason> {
    let conversation_id = boundary.conversation_id;
    let (items_draft, items) = inbox_items(&boundary.inbox)?;
    let reset = has_queued_reset(&items);
    let final_ = at == BoundaryAt::Final || reset;
    let pick = |mode: InboxInputMode, queue_mode: QueueMode| -> Vec<usize> {
        let indexes: Vec<usize> = items
            .iter()
            .enumerate()
            .filter(|(_, item)| matches!(item, InboxItem::Input { mode: m, .. } if *m == mode))
            .map(|(index, _)| index)
            .collect();
        match queue_mode {
            QueueMode::All => indexes,
            QueueMode::OneAtATime => indexes.into_iter().take(1).collect(),
        }
    };
    let writes: Vec<usize> = items
        .iter()
        .enumerate()
        .filter(|(_, item)| matches!(item, InboxItem::Write { .. }))
        .map(|(index, _)| index)
        .collect();
    let mut users = pick(InboxInputMode::Steer, boundary.steering_mode);
    if final_ {
        users.extend(pick(InboxInputMode::FollowUp, boundary.follow_up_mode));
    }
    users.sort_unstable();

    // `appendEntry()` copies the drafts' values; the items are removed only afterwards.
    let mut first: Option<EntryId> = None;
    for &index in &writes {
        let InboxItem::Write { id, entry, .. } = &items[index] else {
            unreachable!("writes holds write items")
        };
        if is_stale(boundary, entry) {
            tx.settle_submission(
                *id,
                SubmissionSettlement::Unanswered {
                    reason: "stale".to_owned(),
                    detail: None,
                },
            );
            continue;
        }
        let record = tx.append_entry(conversation_id, entry.clone()).await?;
        match entry.head {
            Some(DraftHead::SelfEntry) => boundary.head = Some(record.id),
            Some(DraftHead::Entry(head)) => boundary.head = Some(head),
            None => {}
        }
        tx.place_submission(*id, record.id);
        first.get_or_insert(record.id);
    }
    let mut placed = Vec::new();
    for &index in &users {
        let InboxItem::Input {
            id, content, entry, ..
        } = &items[index]
        else {
            unreachable!("users holds input items")
        };
        let record = append_input(tx, conversation_id, content, entry.as_ref(), now).await?;
        tx.place_submission(*id, record.id);
        placed.push(*id);
        first.get_or_insert(record.id);
    }
    let mut removed: Vec<usize> = writes.iter().chain(&users).copied().collect();
    removed.sort_unstable_by(|a, b| b.cmp(a));
    for index in removed {
        items_draft
            .splice(index, 1, [])
            .map_err(AbortReason::error)?;
    }
    Ok(BoundaryResult {
        users: placed,
        first,
        reset,
    })
}

/// Append the entry an input is placed as: `entry`'s kind and data, or `pi.user`, with the user message of
/// `content`.
pub async fn append_input(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    content: &UserInput,
    entry: Option<&InputEntry>,
    now: f64,
) -> Result<EntryRecord, AbortReason> {
    let message = Message::User(UserMessage {
        role: UserRole::User,
        content: content.clone(),
        timestamp: now,
        json: Default::default(),
    });
    let draft = match entry {
        // `{ ...{ model }, kind: UserEntry.kind }`.
        None => EntryDraft {
            model: Some(vec![message]),
            key_order: KeyOrder::new(["model", "kind"]),
            ..EntryDraft::new(USER_ENTRY.kind.clone())
        },
        // `{ ...pickInputEntry(entry), model }`.
        Some(entry) => {
            let picked = pick_input_entry(entry);
            EntryDraft {
                model: Some(vec![message]),
                data: picked.data,
                key_order: KeyOrder::new(["kind", "data", "model"]),
                ..EntryDraft::new(picked.kind)
            }
        }
    };
    tx.append_entry(conversation_id, draft).await
}

/// The kind and data of an input's entry as strict JSON, without other fields an untyped caller might pass.
pub fn pick_input_entry(entry: &InputEntry) -> InputEntry {
    InputEntry {
        kind: entry.kind.clone(),
        data: entry.data.clone(),
    }
}

/// Whether a write is display-only: it has no `model`, `head`, or `edits` (present counts, even if empty), so it
/// changes nothing the model sees and needs no boundary.
pub fn is_display_only(entry: &EntryDraft) -> bool {
    entry.model.is_none() && entry.head.is_none() && entry.edits.is_none()
}

/// Whether a reset (`head: "self"` write) is queued; entries appended before it leave the active range when it lands.
pub fn has_queued_reset(items: &[InboxItem]) -> bool {
    items.iter().any(|item| {
        matches!(
            item,
            InboxItem::Write {
                entry: EntryDraft {
                    head: Some(DraftHead::SelfEntry),
                    ..
                },
                ..
            }
        )
    })
}

/// Whether a head write targets an entry before the active range, so placing it would bring back cut history.
pub fn is_stale(boundary: &Boundary, entry: &EntryDraft) -> bool {
    match (entry.head, boundary.head) {
        (Some(DraftHead::Entry(head)), Some(active)) => head < active,
        _ => false,
    }
}

/// Remove a withdrawn submission's item; the caller settles the submission.
pub async fn remove_inbox_item(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    id: SubmissionId,
) -> Result<(), AbortReason> {
    let inbox = tx
        .doc(&INBOX_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await?;
    let items = inbox.at("items").map_err(AbortReason::error)?;
    let values = items.value().map_err(AbortReason::error)?;
    let index = values.as_array().and_then(|values| {
        values
            .iter()
            .position(|item| item.get("id").and_then(Json::as_f64) == Some(id.get() as f64))
    });
    if let Some(index) = index {
        items.splice(index, 1, []).map_err(AbortReason::error)?;
    }
    Ok(())
}

/// Withdraw the queued inputs of a conversation as `Conversation.abort()` and abort cascades do: each settles
/// `unanswered` with reason `aborted` and leaves the inbox, except those submitted with `onAbort: "keep"`; queued
/// writes stay for later placement. Returns the withdrawn inputs in ID order.
pub async fn withdraw_aborted_inputs(
    tx: &dyn Tx,
    conversation_id: ConversationId,
) -> Result<Vec<WithdrawnInput>, AbortReason> {
    withdraw_inputs(tx, conversation_id, "aborted", |on_abort| {
        on_abort != Some(InboxOnAbort::Keep)
    })
    .await
}

/// Withdraw every queued input of a conversation, as a failed run does under `afterFailedRun: "withdraw"`: each
/// settles `unanswered` with `reason` and leaves the inbox; queued writes stay for later placement. Returns them in ID
/// order.
pub async fn withdraw_queued_inputs(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    reason: &str,
) -> Result<Vec<WithdrawnInput>, AbortReason> {
    withdraw_inputs(tx, conversation_id, reason, |_| true).await
}

/// Settle and remove the queued inputs `withdraws` selects (by their `onAbort`), keeping the order of the items
/// that stay; returns the removed ones in ID order.
async fn withdraw_inputs(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    reason: &str,
    withdraws: impl Fn(Option<InboxOnAbort>) -> bool + Send,
) -> Result<Vec<WithdrawnInput>, AbortReason> {
    let inbox = tx
        .doc(&INBOX_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await?;
    let (items_draft, items) = inbox_items(&inbox)?;
    let mut withdrawn = Vec::new();
    for (index, item) in items.into_iter().enumerate().rev() {
        let InboxItem::Input {
            id,
            mode,
            content,
            entry,
            on_abort,
        } = item
        else {
            continue;
        };
        if !withdraws(on_abort) {
            continue;
        }
        tx.settle_submission(
            id,
            SubmissionSettlement::Unanswered {
                reason: reason.to_owned(),
                detail: None,
            },
        );
        withdrawn.push(WithdrawnInput {
            id,
            mode,
            content,
            entry,
            on_abort,
            conversation_id,
        });
        items_draft
            .splice(index, 1, [])
            .map_err(AbortReason::error)?;
    }
    withdrawn.reverse();
    Ok(withdrawn)
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::Arc;

    use futures::FutureExt;
    use futures::future::BoxFuture;
    use pi_durable_rs_ai::types::UserMessageContent;
    use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
    use pretty_assertions::assert_eq;

    use super::*;
    use crate::session::session::{SessionImpl, create_session};
    use crate::session::transaction::Transaction;
    use crate::storage::memory::MemoryStorage;
    use crate::types::{
        ROOT_CONVERSATION_ID, SubmissionCreate, SubmissionRecord, SubmissionStatus, SubmissionType,
    };

    /// A Session over a fresh `MemoryStorage` with the root conversation created.
    pub(crate) async fn session_with_root() -> Arc<SessionImpl> {
        let session = create_session(Arc::new(MemoryStorage::new()), None);
        commit(&session, |tx| {
            async move {
                tx.create_root_conversation().await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        session
    }

    /// Run `f` in one commit of `session`.
    pub(crate) async fn commit<T, F>(session: &SessionImpl, f: F) -> Result<T, AbortReason>
    where
        T: Send + 'static,
        F: for<'t> FnOnce(&'t Transaction) -> BoxFuture<'t, Result<T, AbortReason>>
            + Send
            + 'static,
    {
        session
            .commit_with(Box::new(f), &BACKGROUND_CONTEXT, None, None)
            .await
    }

    /// A queued submission of `type_` on the root conversation.
    pub(crate) async fn queued(
        tx: &Transaction,
        type_: SubmissionType,
    ) -> Result<SubmissionId, AbortReason> {
        let record = tx
            .create_submission(SubmissionCreate {
                trace: None,
                conversation_id: ROOT_CONVERSATION_ID,
                request_id: None,
                notify: None,
                type_,
                status: SubmissionStatus::Queued,
                entry: None,
                answer: None,
                reason: None,
                detail: None,
            })
            .await?;
        Ok(record.id)
    }

    fn input(id: SubmissionId, mode: InboxInputMode, text: &str) -> InboxItem {
        InboxItem::Input {
            id,
            mode,
            content: UserMessageContent::Text(text.to_owned()),
            entry: None,
            on_abort: None,
        }
    }

    fn write(id: SubmissionId, entry: EntryDraft) -> InboxItem {
        InboxItem::Write {
            id,
            mode: InboxWriteMode::Write,
            entry,
        }
    }

    /// Queue `items` in the root conversation's `pi.inbox`.
    async fn enqueue(tx: &Transaction, items: Vec<InboxItem>) -> Result<(), AbortReason> {
        let inbox = tx
            .doc(
                &INBOX_DOC.erased(),
                DocArgs::owned(ROOT_CONVERSATION_ID),
                None,
            )
            .await?;
        let list = inbox.at("items").map_err(AbortReason::error)?;
        list.push(
            items
                .iter()
                .map(|item| Json::from(serde_json::to_value(item).unwrap())),
        )
        .map_err(AbortReason::error)?;
        Ok(())
    }

    async fn inbox_value(tx: &Transaction) -> Result<serde_json::Value, AbortReason> {
        let inbox = tx
            .doc(
                &INBOX_DOC.erased(),
                DocArgs::owned(ROOT_CONVERSATION_ID),
                None,
            )
            .await?;
        Ok(inbox.value().map_err(AbortReason::error)?.to_value())
    }

    async fn submission(tx: &Transaction, id: SubmissionId) -> SubmissionRecord {
        tx.submission(id).await.unwrap().unwrap()
    }

    const ONE_AT_A_TIME: QueueModes = QueueModes {
        steering_mode: QueueMode::OneAtATime,
        follow_up_mode: QueueMode::OneAtATime,
    };

    /// The IDs of the root conversation's queued items.
    async fn queued_ids(tx: &Transaction) -> Result<Vec<u64>, AbortReason> {
        Ok(inbox_value(tx).await?["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["id"].as_u64().unwrap())
            .collect())
    }

    #[tokio::test]
    async fn a_boundary_places_writes_before_steers_and_follow_ups_only_at_final() {
        let session = session_with_root().await;
        let (steer, note, follow_up, steer_2) = commit(&session, |tx| {
            async move {
                let steer = queued(tx, SubmissionType::Input).await?;
                let note = queued(tx, SubmissionType::Write).await?;
                let follow_up = queued(tx, SubmissionType::Input).await?;
                let steer_2 = queued(tx, SubmissionType::Input).await?;
                enqueue(
                    tx,
                    vec![
                        input(steer, InboxInputMode::Steer, "steer"),
                        write(note, EntryDraft::new("app.note")),
                        input(follow_up, InboxInputMode::FollowUp, "later"),
                        input(steer_2, InboxInputMode::Steer, "second"),
                    ],
                )
                .await?;
                Ok((steer, note, follow_up, steer_2))
            }
            .boxed()
        })
        .await
        .unwrap();
        let result = commit(&session, move |tx| {
            async move {
                let mut boundary =
                    prepare_boundary(tx, ROOT_CONVERSATION_ID, ONE_AT_A_TIME).await?;
                apply_boundary(tx, &mut boundary, BoundaryAt::PostTools, 5.0).await
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(result.users, vec![steer]);
        assert!(!result.reset);
        commit(&session, move |tx| {
            async move {
                assert_eq!(
                    tx.entry(result.first.unwrap()).await?.unwrap().kind,
                    "app.note"
                );
                let placed = submission(tx, steer).await;
                assert_eq!(placed.status, SubmissionStatus::Placed);
                let entry = tx.entry(placed.entry.unwrap()).await?.unwrap();
                assert_eq!(entry.kind, "pi.user");
                assert_eq!(
                    serde_json::to_value(&entry.model).unwrap(),
                    serde_json::json!([{ "role": "user", "content": "steer", "timestamp": 5.0 }])
                );
                assert_eq!(submission(tx, note).await.status, SubmissionStatus::Done);
                assert_eq!(queued_ids(tx).await?, vec![follow_up.0, steer_2.0]);
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        let result = commit(&session, move |tx| {
            async move {
                let mut boundary =
                    prepare_boundary(tx, ROOT_CONVERSATION_ID, ONE_AT_A_TIME).await?;
                let result = apply_boundary(tx, &mut boundary, BoundaryAt::Final, 6.0).await?;
                assert_eq!(inbox_value(tx).await?, serde_json::json!({ "items": [] }));
                Ok(result)
            }
            .boxed()
        })
        .await
        .unwrap();
        assert_eq!(result.users, vec![follow_up, steer_2]);
    }

    /// A write's entry is appended as `appendEntry()` copies it: its messages keep their key order and the keys
    /// pi-ai's message types do not model.
    #[tokio::test]
    async fn a_placed_write_keeps_its_messages_key_order_and_unmodeled_keys() {
        let model = serde_json::json!([
            { "timestamp": 1, "role": "user", "content": "hi", "source": { "b": 1, "a": 2 } },
            {
                "role": "toolResult", "toolCallId": "c1", "toolName": "read", "isError": false,
                "content": [], "timestamp": 2, "origin": "app",
            },
        ]);
        let expected = model.clone();
        let session = session_with_root().await;
        let note = commit(&session, move |tx| {
            async move {
                let note = queued(tx, SubmissionType::Write).await?;
                let entry: EntryDraft = pi_durable_rs_js::from_value(
                    serde_json::json!({ "kind": "app.note", "model": model }),
                )
                .unwrap();
                enqueue(tx, vec![write(note, entry)]).await?;
                Ok(note)
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let mut boundary =
                    prepare_boundary(tx, ROOT_CONVERSATION_ID, ONE_AT_A_TIME).await?;
                apply_boundary(tx, &mut boundary, BoundaryAt::Final, 5.0).await?;
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let placed = submission(tx, note).await;
                let entry = tx.entry(placed.entry.unwrap()).await?.unwrap();
                assert_eq!(
                    pi_durable_rs_js::to_string(&entry.model).unwrap(),
                    pi_durable_rs_js::stringify(&expected)
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn a_queued_reset_makes_the_boundary_final_and_a_write_before_the_head_is_stale() {
        let session = session_with_root().await;
        let old = commit(&session, |tx| {
            async move {
                Ok(tx
                    .append_entry(ROOT_CONVERSATION_ID, EntryDraft::new("app.old"))
                    .await?
                    .id)
            }
            .boxed()
        })
        .await
        .unwrap();
        let (reset, stale, follow_up) = commit(&session, move |tx| {
            async move {
                let reset = queued(tx, SubmissionType::Write).await?;
                let stale = queued(tx, SubmissionType::Write).await?;
                let follow_up = queued(tx, SubmissionType::Input).await?;
                enqueue(
                    tx,
                    vec![
                        write(
                            reset,
                            EntryDraft {
                                head: Some(DraftHead::SelfEntry),
                                ..EntryDraft::new("pi.reset")
                            },
                        ),
                        write(
                            stale,
                            EntryDraft {
                                head: Some(DraftHead::Entry(old)),
                                ..EntryDraft::new("app.back")
                            },
                        ),
                        input(follow_up, InboxInputMode::FollowUp, "next"),
                    ],
                )
                .await?;
                Ok((reset, stale, follow_up))
            }
            .boxed()
        })
        .await
        .unwrap();
        let (result, head) = commit(&session, move |tx| {
            async move {
                let mut boundary =
                    prepare_boundary(tx, ROOT_CONVERSATION_ID, ONE_AT_A_TIME).await?;
                assert!(has_queued_reset(&inbox_items(&boundary.inbox)?.1));
                let result = apply_boundary(tx, &mut boundary, BoundaryAt::PostTools, 1.0).await?;
                Ok((result, boundary.head))
            }
            .boxed()
        })
        .await
        .unwrap();
        assert!(result.reset);
        assert_eq!(result.users, vec![follow_up]);
        assert_eq!(head, result.first);
        commit(&session, move |tx| {
            async move {
                assert_eq!(submission(tx, reset).await.entry, result.first);
                let stale = submission(tx, stale).await;
                assert_eq!(stale.status, SubmissionStatus::Unanswered);
                assert_eq!(stale.reason.as_deref(), Some("stale"));
                assert_eq!(stale.entry, None);
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn withdrawing_aborted_inputs_keeps_writes_and_inputs_submitted_to_stay() {
        let session = session_with_root().await;
        let (gone, kept, note, removed) = commit(&session, |tx| {
            async move {
                let gone = queued(tx, SubmissionType::Input).await?;
                let kept = queued(tx, SubmissionType::Input).await?;
                let note = queued(tx, SubmissionType::Write).await?;
                let removed = queued(tx, SubmissionType::Input).await?;
                enqueue(
                    tx,
                    vec![
                        input(gone, InboxInputMode::Steer, "a"),
                        InboxItem::Input {
                            id: kept,
                            mode: InboxInputMode::FollowUp,
                            content: UserMessageContent::Text("b".to_owned()),
                            entry: None,
                            on_abort: Some(InboxOnAbort::Keep),
                        },
                        write(note, EntryDraft::new("app.note")),
                        input(removed, InboxInputMode::Steer, "c"),
                    ],
                )
                .await?;
                Ok((gone, kept, note, removed))
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                remove_inbox_item(tx, ROOT_CONVERSATION_ID, removed).await?;
                withdraw_aborted_inputs(tx, ROOT_CONVERSATION_ID).await?;
                assert_eq!(queued_ids(tx).await?, vec![kept.0, note.0]);
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                let gone = submission(tx, gone).await;
                assert_eq!(gone.status, SubmissionStatus::Unanswered);
                assert_eq!(gone.reason.as_deref(), Some("aborted"));
                assert_eq!(
                    submission(tx, removed).await.status,
                    SubmissionStatus::Queued
                );
                withdraw_queued_inputs(tx, ROOT_CONVERSATION_ID, "run_failed").await?;
                assert_eq!(queued_ids(tx).await?, vec![note.0]);
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
        commit(&session, move |tx| {
            async move {
                assert_eq!(
                    submission(tx, kept).await.reason.as_deref(),
                    Some("run_failed")
                );
                Ok(())
            }
            .boxed()
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn an_input_entry_keeps_its_kind_and_data_before_the_model_message() {
        let session = session_with_root().await;
        let record = commit(&session, |tx| {
            async move {
                append_input(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &UserMessageContent::Text("hi".to_owned()),
                    Some(&InputEntry {
                        kind: "app.message".to_owned(),
                        data: Some(serde_json::json!({ "author": "ada" })),
                    }),
                    7.0,
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        let value = serde_json::to_value(&record).unwrap();
        let keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, ["kind", "data", "model", "id", "conversationId"]);
        assert_eq!(value["data"], serde_json::json!({ "author": "ada" }));
    }

    #[tokio::test]
    async fn an_input_entry_keeps_null_data() {
        // `pickInputEntry` keeps `data: null`: only `undefined` drops it.
        let entry: InputEntry = pi_durable_rs_js::from_value(
            serde_json::json!({ "kind": "app.message", "data": null }),
        )
        .unwrap();
        assert_eq!(entry.data, Some(serde_json::Value::Null));
        let session = session_with_root().await;
        let record = commit(&session, move |tx| {
            async move {
                append_input(
                    tx,
                    ROOT_CONVERSATION_ID,
                    &UserMessageContent::Text("hi".to_owned()),
                    Some(&entry),
                    7.0,
                )
                .await
            }
            .boxed()
        })
        .await
        .unwrap();
        let value = serde_json::to_value(&record).unwrap();
        let keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, ["kind", "data", "model", "id", "conversationId"]);
        assert_eq!(value["data"], serde_json::Value::Null);
    }

    #[test]
    fn display_only_writes_have_no_model_head_or_edits() {
        assert!(is_display_only(&EntryDraft::new("app.note")));
        assert!(!is_display_only(&EntryDraft {
            edits: Some(Vec::new()),
            ..EntryDraft::new("app.note")
        }));
        assert!(!is_display_only(&EntryDraft {
            head: Some(DraftHead::SelfEntry),
            ..EntryDraft::new("pi.reset")
        }));
    }

    #[test]
    fn inbox_items_round_trip_their_stored_json() {
        let value = serde_json::json!({
            "items": [
                { "id": 1, "mode": "steer", "content": "a", "onAbort": "keep" },
                { "id": 2, "mode": "write", "entry": { "kind": "app.note", "data": null } },
                { "id": 3, "mode": "followUp", "content": [{ "type": "text", "text": "b" }], "entry": { "kind": "app.x" } },
                { "id": 4, "mode": "steer", "content": "c", "entry": { "kind": "app.y", "data": null } },
            ]
        });
        let state: InboxState = pi_durable_rs_js::from_value(value.clone()).unwrap();
        assert!(matches!(state.items[1], InboxItem::Write { .. }));
        assert_eq!(serde_json::to_value(&state).unwrap(), value);
    }
}
