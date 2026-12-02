//! Port of packages/durable/test/memory-storage.test.ts at upstream 0b251093e.
//!
//! `registerStorageConformance` registers the storage conformance suite under `describe("MemoryStorage")`. Rust's test
//! harness cannot register tests at run time, so a [`CollectingRunner`] collects the cases, and the module
//! `memorystorage` has one test per case that runs it by name. `memorystorage::registers_every_case` checks the list
//! matches the suite.

use std::sync::Arc;

use chord::context::BACKGROUND_CONTEXT;
use parking_lot::Mutex;
use pi_durable::errors::error_message;
use pi_durable::ids::{id_from_number, seq_from_number};
use pi_durable::storage::memory::{MemoryStorage, MemoryStorageError};
use pi_durable::testing::commit_writes;
use pi_durable::testing::runner::{CollectingRunner, register_storage_conformance};
use pi_durable::types::{
    ConversationRecord, EntryId, EntryRecord, ROOT_CONVERSATION_ID, Seq, Storage, StorageWrite,
};
use pi_js::AbortReason;
use serde_json::json;

macro_rules! conformance_cases {
    ($($test:ident => $name:literal,)*) => {
        const CASES: &[&str] = &[$($name),*];

        $(
            #[tokio::test]
            async fn $test() {
                run($name).await;
            }
        )*
    };
}

mod memorystorage {
    use super::*;

    fn runner() -> CollectingRunner {
        let runner = CollectingRunner::new();
        register_storage_conformance(
            &runner,
            "MemoryStorage",
            Arc::new(|use_storage| use_storage(Arc::new(MemoryStorage::new()))),
        );
        runner
    }

    async fn run(name: &str) {
        let full_name = format!("MemoryStorage > {name}");
        let case = runner()
            .cases()
            .into_iter()
            .find(|case| case.name == full_name)
            .unwrap_or_else(|| panic!("no conformance case {full_name:?}"));
        if let Err(error) = (case.run)().await {
            panic!("{full_name}: {}", error_message(&error));
        }
    }

    #[test]
    fn registers_every_case() {
        let names: Vec<String> = runner().cases().into_iter().map(|case| case.name).collect();
        let expected: Vec<String> = CASES
            .iter()
            .map(|name| format!("MemoryStorage > {name}"))
            .collect();
        assert_eq!(names, expected);
    }

    conformance_cases! {
        reserves_id_1_for_the_immutable_root_conversation =>
            "reserves ID 1 for the immutable root conversation",
        receives_a_durable_commit_once_before_resolving_and_never_a_refused_one =>
            "receives a durable commit once before resolving, and never a refused one",
        commits_mixed_table_writes_atomically_and_rolls_all_of_them_back_on_failure =>
            "commits mixed table writes atomically and rolls all of them back on failure",
        detaches_retained_writes_and_every_returned_record =>
            "detaches retained writes and every returned record",
        detaches_prototype_like_json_keys_without_changing_object_prototypes =>
            "detaches prototype-like JSON keys without changing object prototypes",
        indexes_entries_committed_out_of_id_order =>
            "indexes entries committed out of ID order",
        continues_an_entry_cursor_below_its_last_item_after_a_newer_commit =>
            "continues an entry cursor below its last item after a newer commit",
        paginates_conversations_by_opaque_cursor_in_ascending_id_order =>
            "paginates conversations by opaque cursor in ascending ID order",
        filters_and_pages_conversations_by_durable_owner_edges =>
            "filters and pages conversations by durable owner edges",
        scans_deep_fork_history_newest_first_through_every_ancestor_cap =>
            "scans deep fork history newest-first through every ancestor cap",
        scans_tables_in_either_id_order_and_continues_a_cursor_in_its_order =>
            "scans tables in either ID order and continues a cursor in its order",
        replaces_complete_task_records_and_pages_filtered_task_scans =>
            "replaces complete task records and pages filtered task scans",
        stores_owners_and_scans_waiting_and_completing_tasks_by_status =>
            "stores owners and scans waiting and completing tasks by status",
        stores_and_scans_sleeping_tasks_by_status =>
            "stores and scans sleeping tasks by status",
        round_trips_sleeps_on_signals_any_waits_and_wakes =>
            "round-trips sleeps on signals, any waits, and wakes",
        indexes_request_ids_per_conversation_and_replaces_complete_submission_records =>
            "indexes request IDs per conversation and replaces complete submission records",
        stores_passive_write_submissions_without_input_only_lifecycle_states =>
            "stores passive write submissions without input-only lifecycle states",
        stores_continue_submissions_which_have_no_entry_and_are_never_queued =>
            "stores continue submissions, which have no entry and are never queued",
        reconstructs_rewindable_documents_and_preserves_half_open_incarnations =>
            "reconstructs rewindable documents and preserves half-open incarnations",
        streams_long_document_tails_across_root_replacement_deltas =>
            "streams long document tails across root replacement deltas",
        copies_stored_document_bases_independently_and_rejects_ambiguous_sources =>
            "copies stored document bases independently and rejects ambiguous sources",
        uses_bases_for_version_transitions_and_rejects_historical_reads_of_current_only_documents =>
            "uses bases for version transitions and rejects historical reads of current-only documents",
        indexes_logical_addresses_and_exact_scope_scans_independently =>
            "indexes logical addresses and exact-scope scans independently",
        keeps_document_lifecycle_failures_atomic_and_gives_create_plus_retire_an_empty_lifetime =>
            "keeps document lifecycle failures atomic and gives create-plus-retire an empty lifetime",
        refuses_a_creation_and_a_change_of_one_document_in_one_commit_in_either_order =>
            "refuses a creation and a change of one document in one commit, in either order",
        rolls_back_record_tables_and_secondary_indexes_when_a_document_command_fails =>
            "rolls back record tables and secondary indexes when a document command fails",
        keeps_one_global_record_id_namespace_and_rejects_exhausted_id_minting =>
            "keeps one global record ID namespace and rejects exhausted ID minting",
        commits_batches_in_order_each_with_its_seq_checked_against_the_earlier_ones =>
            "commits batches in order, each with its seq, checked against the earlier ones",
        stores_the_batches_before_the_first_one_refused_and_none_after_it =>
            "stores the batches before the first one refused, and none after it",
        refuses_a_later_batch_its_own_malformed_actions_fail_keeping_the_batches_before_it =>
            "refuses a later batch its own malformed actions fail, keeping the batches before it",
        resolves_a_batched_copy_against_the_state_the_earlier_batches_left =>
            "resolves a batched copy against the state the earlier batches left",
        rejects_every_operation_after_close =>
            "rejects every operation after close",
    }
}

fn root() -> StorageWrite {
    StorageWrite::Conversation {
        value: ConversationRecord {
            id: ROOT_CONVERSATION_ID,
            parent: None,
            owner: None,
        },
    }
}

fn message(id: EntryId) -> StorageWrite {
    StorageWrite::Entry {
        value: serde_json::from_value::<EntryRecord>(
            json!({ "id": id, "conversationId": ROOT_CONVERSATION_ID, "kind": "m" }),
        )
        .unwrap(),
    }
}

#[tokio::test]
async fn does_not_expose_retained_state_through_a_prepared_commit() {
    let storage = MemoryStorage::new();
    commit_writes(&storage, vec![root()], &BACKGROUND_CONTEXT)
        .await
        .unwrap();
    let entry_id = id_from_number::<EntryId>(2);
    let mut prepared = storage
        .prepare_commit(
            &[StorageWrite::Entry {
                value: serde_json::from_value(json!({
                    "id": entry_id,
                    "conversationId": ROOT_CONVERSATION_ID,
                    "kind": "test",
                    "data": { "nested": [1] },
                }))
                .unwrap(),
            }],
            None,
        )
        .unwrap();
    let StorageWrite::Entry { value: exposed } = &prepared.writes[0] else {
        panic!("Expected an entry write");
    };
    // Upstream checks that pushing to `exposed.value.data.nested` throws on the frozen write. `prepared.writes` is an
    // `Arc<[StorageWrite]>`, which hands out only shared references, so the mutation does not compile.
    assert_eq!(exposed.data, Some(json!({ "nested": [1] })));

    assert_eq!((prepared.apply)().unwrap(), seq_from_number(2));
    assert_eq!((prepared.apply)().unwrap(), seq_from_number(2));
    drop(prepared);
    assert_eq!(
        storage
            .entry(entry_id, &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .and_then(|found| found.entry.data),
        Some(json!({ "nested": [1] }))
    );
}

#[tokio::test]
async fn delivers_the_receipts_of_the_batches_applied_before_one_whose_apply_throws_then_rejects() {
    let failure = AbortReason::error(MemoryStorageError::new("apply failed"));
    let fail_at = Arc::new(Mutex::new(None::<Seq>));
    // `class FailingApply extends MemoryStorage`: its `prepareCommit` replaces `apply` at `failAt`.
    let storage = {
        let fail_at = Arc::clone(&fail_at);
        let failure = failure.clone();
        MemoryStorage::with_prepare_override(Box::new(move |mut prepared| {
            if Some(prepared.seq) != *fail_at.lock() {
                return prepared;
            }
            let failure = failure.clone();
            prepared.apply = Box::new(move || Err(failure.clone()));
            prepared
        }))
    };
    let root_seq = commit_writes(&storage, vec![root()], &BACKGROUND_CONTEXT)
        .await
        .unwrap();
    let (first, second) = (
        id_from_number::<EntryId>(storage.mint_id().await.unwrap()),
        id_from_number::<EntryId>(storage.mint_id().await.unwrap()),
    );
    *fail_at.lock() = Some(seq_from_number(root_seq.0 + 2));
    let mut receipts: Vec<(usize, Seq)> = Vec::new();
    let error = storage
        .commit(
            &[first, second].map(|id| vec![message(id)]),
            &mut |index, seq| receipts.push((index, seq)),
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap_err();
    assert!(error.ptr_eq(&failure));
    assert_eq!(receipts, [(0, seq_from_number(root_seq.0 + 1))]);
    assert_eq!(
        storage
            .entry(first, &BACKGROUND_CONTEXT)
            .await
            .unwrap()
            .map(|found| found.commit_seq),
        Some(seq_from_number(root_seq.0 + 1))
    );
    assert_eq!(
        storage.entry(second, &BACKGROUND_CONTEXT).await.unwrap(),
        None
    );
}
