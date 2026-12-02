//! Port of packages/durable/test/harness-hook-reads.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `api.entry()` takes no entry token in the port: the typed read `api.entry(UserEntry, id)` is the entry read by
//!   ID kept when `USER_ENTRY.is()` holds, and `api.entry(GenerationTask as never, id)` keeps it when its kind is the
//!   generation task's name, which no entry has.
//! - The hook's own `expect` on the other kind records what it read, and the test checks it after the run: a failed
//!   assertion inside a hook would only be reported.
//! - `root.commit()` returns a `CommitValue`, taken back with `downcast_commit`.

mod entry_reads_for_hooks_and_tasks {
    use std::sync::Arc;

    use futures::FutureExt;
    use indexmap::IndexMap;
    use parking_lot::Mutex;
    use pi_ai::providers::faux::{
        FauxAssistantMessageOptions, RegisterFauxProviderOptions, faux_assistant_message,
    };
    use pi_ai::types::AssistantMessage;
    use pi_durable::entries::USER_ENTRY;
    use pi_durable::harness::define::{define_extension, hook};
    use pi_durable::harness::generation::GENERATION_TASK;
    use pi_durable::harness::types::{
        CommitValue, Extension, GenerationHooks, HookApi, SubmissionDraft, downcast_commit,
    };
    use pi_durable::storage::memory::MemoryStorage;
    use pi_durable::tasks::define_task;
    use pi_durable::types::{
        Entry, EntryQuery, EntryRecord, PhaseHandler, ScanOrder, Task, TaskDefinition, TaskId,
        TaskOptions, TaskOwnership,
    };
    use serde_json::{Value as JsonValue, json};

    use crate::chat_support::{OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat};
    use crate::session_support::context;
    use crate::task_support::completed;

    fn input(content: &str) -> SubmissionDraft {
        serde_json::from_value(json!({ "type": "input", "content": content }))
            .expect("an input draft")
    }

    #[derive(Debug, PartialEq)]
    struct Seen {
        kinds: Vec<String>,
        user: Option<String>,
    }

    // #11141
    #[tokio::test]
    async fn reads_raw_history_and_single_entries_from_a_hook() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let seen: Arc<Mutex<Vec<Seen>>> = Arc::default();
        let others: Arc<Mutex<Vec<Option<EntryRecord>>>> = Arc::default();
        let (kept_seen, kept_others) = (seen.clone(), others.clone());
        let mut extension = Extension::new("reader");
        extension.hooks = Some(vec![hook(
            &GENERATION_TASK,
            GenerationHooks {
                on_yield: Some(Arc::new(
                    move |_answer: AssistantMessage, api: Arc<dyn HookApi>, ctx| {
                        let (seen, others) = (kept_seen.clone(), kept_others.clone());
                        async move {
                            let query = EntryQuery {
                                order: Some(ScanOrder::Ascending),
                                ..EntryQuery::new(api.conversation_id())
                            };
                            let page = api.entries(query, 10, None, &ctx).await?;
                            let first = page.items[0].clone();
                            let user = api
                                .entry(first.id, &ctx)
                                .await?
                                .filter(|entry| USER_ENTRY.is(Some(entry)));
                            seen.lock().push(Seen {
                                kinds: page.items.iter().map(|entry| entry.kind.clone()).collect(),
                                user: user.map(|user| user.kind),
                            });
                            // Another kind: undefined.
                            let generation: Entry = Entry {
                                kind: GENERATION_TASK.definition.name.clone(),
                                _data: Default::default(),
                            };
                            let other = api
                                .entry(first.id, &ctx)
                                .await?
                                .filter(|entry| generation.is(Some(entry)));
                            others.lock().push(other);
                            Ok(None)
                        }
                        .boxed()
                    },
                )),
                ..GenerationHooks::default()
            },
        )]);
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        setup.faux.set_responses(vec![
            faux_assistant_message("done", FauxAssistantMessageOptions::default()).into(),
        ]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        // The answer is not committed yet when `onYield` asks.
        assert_eq!(
            *seen.lock(),
            [Seen {
                kinds: vec!["pi.user".to_owned()],
                user: Some("pi.user".to_owned()),
            }]
        );
        assert_eq!(*others.lock(), [None]);
        harness.close(&context()).await.unwrap();
    }

    // #11141
    #[tokio::test]
    async fn pages_a_task_s_conversation_history_by_entry_id_range() {
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let pages: Arc<Mutex<Vec<Vec<EntryRecord>>>> = Arc::default();
        let kept = pages.clone();
        let mut phases: IndexMap<String, PhaseHandler<JsonValue, JsonValue, JsonValue, ()>> =
            IndexMap::new();
        phases.insert(
            "run".to_owned(),
            Arc::new(move |_task, runtime, ctx| {
                let pages = kept.clone();
                async move {
                    let ascending = || EntryQuery {
                        order: Some(ScanOrder::Ascending),
                        ..EntryQuery::new(runtime.conversation_id())
                    };
                    let all = runtime.entries(ascending(), 1, None, &ctx).await?;
                    pages.lock().push(all.items.clone());
                    let rest = runtime.entries(ascending(), 1, all.next, &ctx).await?;
                    pages.lock().push(rest.items.clone());
                    let bounded = runtime
                        .entries(
                            EntryQuery {
                                min_entry_id: Some(rest.items[0].id),
                                max_entry_id: Some(rest.items[0].id),
                                ..EntryQuery::new(runtime.conversation_id())
                            },
                            10,
                            None,
                            &ctx,
                        )
                        .await?;
                    pages.lock().push(bounded.items);
                    runtime
                        .commit(
                            Box::new(|_tx, _current| {
                                async { Ok(Some(completed(JsonValue::Null))) }.boxed()
                            }),
                            &ctx,
                            None,
                        )
                        .await
                }
                .boxed()
            }),
        );
        let reader: Task<JsonValue, JsonValue, JsonValue, ()> = define_task(TaskDefinition {
            name: "test.reader".to_owned(),
            version: 1,
            initial: Arc::new(|_| Ok(json!({ "phase": "run" }))),
            phases,
            abort: Arc::new(|_task, _runtime, _context| async { Ok(()) }.boxed()),
            migrate: None,
            hooks: None,
        })
        .unwrap();
        let mut extension = Extension::new("reader");
        extension.tasks = Some(vec![pi_durable::harness::types::AnyTask::new(
            reader.clone(),
        )]);
        setup
            .registry
            .install(Arc::new(define_extension(extension)))
            .unwrap();
        setup.faux.set_responses(vec![
            faux_assistant_message("done", FauxAssistantMessageOptions::default()).into(),
        ]);
        let OpenedChat { harness, root } = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
        let value = root
            .commit(
                Box::new(move |tx| {
                    async move {
                        let id = tx
                            .create_task(
                                &reader,
                                JsonValue::Null,
                                TaskOptions::new(TaskOwnership::Conversation),
                            )
                            .await?;
                        Ok(Box::new(id) as CommitValue)
                    }
                    .boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        let id = downcast_commit::<TaskId>(value).unwrap();
        harness.wait_for_task(id, &context()).await.unwrap();
        let entries = all_entries(root.as_ref(), None).await.unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["pi.user", "pi.assistant"]
        );
        assert_eq!(
            pages
                .lock()
                .iter()
                .map(|page| page.iter().map(|entry| entry.id).collect::<Vec<_>>())
                .collect::<Vec<_>>(),
            [
                vec![entries[0].id],
                vec![entries[1].id],
                vec![entries[1].id]
            ]
        );
        harness.close(&context()).await.unwrap();
    }
}
