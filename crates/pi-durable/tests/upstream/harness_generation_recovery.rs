//! Port of packages/durable/test/harness-generation-recovery.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Temporary directories are `tempfile` directories, removed when the test ends (upstream's `afterEach`).
//! - Documents, task states, and checkpoints are compared as JSON with numbers written as JavaScript writes them
//!   ([`js`]), so `1000.0` equals `1000`.
//! - `DatabaseSync` is a `rusqlite` connection.
//! - A faux step that waits for its request's abort rejects with an error carrying the signal's reason as its
//!   message, as `unanswered()` does (chat_support.rs).

mod generation_recovery {
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use chord::delta::Json;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use pi_ai::models::create_models;
    use pi_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxDeferredOptions, FauxResponseStep, FauxTokenSize,
        RegisterFauxProviderOptions, faux_assistant_message,
    };
    use pi_ai::types::{AssistantContent, Message, ModelThinkingLevel, StopReason};
    use pi_durable::entries::ASSISTANT_ENTRY;
    use pi_durable::harness::define::SectionOptions;
    use pi_durable::harness::live::LIVE_DOC;
    use pi_durable::harness::types::{
        AgentChange, CommitValue, Conversation, ConversationStreamOptions, Harness,
        PartialRetryPolicy, RenderSection, SubmissionDraft, ToolRegistration, downcast_commit,
    };
    use pi_durable::storage::sqlite::node::open_node_sqlite_storage;
    use pi_durable::types::{
        DocArgs, EntryId, EntryRecord, ROOT_CONVERSATION_ID, Storage, TaskId, Tx,
    };
    use serde_json::{Value as JsonValue, json};

    use crate::chat_support::{
        ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat, text_of,
        unanswered, wait_for,
    };
    use crate::harness_support::add_section;
    use crate::session_support::{assert_match_object, context, on_value};
    use crate::task_support::{aborted, deferred, eventually};

    /// `value` with its numbers as JavaScript writes them, so `1000.0` equals `1000`.
    fn js(value: &JsonValue) -> JsonValue {
        serde_json::from_str(&pi_js::stringify(value)).unwrap()
    }

    fn sqlite_path() -> (tempfile::TempDir, PathBuf) {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-generation-")
            .tempdir()
            .unwrap();
        let path = directory.path().join("session.sqlite");
        (directory, path)
    }

    async fn open(path: &Path, setup: &ChatSetup) -> OpenedChat {
        let storage: Arc<dyn Storage> = Arc::new(
            open_node_sqlite_storage(path, Default::default())
                .await
                .expect("the storage opens"),
        );
        open_chat(storage, setup, OpenChatOptions::default())
            .await
            .unwrap()
    }

    fn input(content: &str) -> SubmissionDraft {
        serde_json::from_value(json!({ "type": "input", "content": content }))
            .expect("an input draft")
    }

    async fn live(harness: &dyn Harness) -> Option<JsonValue> {
        harness
            .snapshot(
                &LIVE_DOC.erased(),
                DocArgs::owned(ROOT_CONVERSATION_ID),
                &context(),
            )
            .await
            .unwrap()
            .map(|value| js(&value.to_value()))
    }

    async fn run_task_id(harness: &dyn Harness) -> TaskId {
        let live = live(harness).await.expect("a live document");
        serde_json::from_value(live["run"]["taskId"].clone()).expect("a run")
    }

    async fn task_state(harness: &dyn Harness, id: TaskId) -> Option<JsonValue> {
        harness
            .get_task(id, &context())
            .await
            .unwrap()
            .map(|record| js(&serde_json::to_value(&record).unwrap()["state"]))
    }

    async fn checkpoint(harness: &dyn Harness, id: TaskId) -> Option<JsonValue> {
        let state = task_state(harness, id).await?;
        if state["status"] == "terminal" {
            return None;
        }
        state.get("checkpoint").cloned()
    }

    async fn status(harness: &dyn Harness, id: pi_durable::types::SubmissionId) -> JsonValue {
        let submission = harness
            .submission(id, &context())
            .await
            .unwrap()
            .expect("a submission");
        serde_json::to_value(submission.wait(&context()).await.unwrap()).unwrap()
    }

    async fn kinds(root: &dyn Conversation) -> Vec<String> {
        all_entries(root, None)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.kind)
            .collect()
    }

    /// `root.commit((tx) => tx.entry(AssistantEntry, id))`.
    async fn assistant_entry(root: &dyn Conversation, id: EntryId) -> Option<EntryRecord> {
        let value = root
            .commit(
                Box::new(move |tx: &dyn Tx| {
                    async move { Ok(Box::new(tx.entry(id).await?) as CommitValue) }.boxed()
                }),
                &context(),
                None,
            )
            .await
            .unwrap();
        downcast_commit::<Option<EntryRecord>>(value)
            .expect("the commit's value")
            .filter(|entry| ASSISTANT_ENTRY.is(Some(entry)))
    }

    fn answer_of(settled: &JsonValue) -> EntryId {
        assert_eq!(
            settled["status"], "done",
            "Unexpected {}",
            settled["status"]
        );
        assert_eq!(settled["type"], "input", "Unexpected {}", settled["status"]);
        serde_json::from_value(settled["answer"].clone()).unwrap()
    }

    fn first_model(entry: Option<&EntryRecord>) -> Option<&Message> {
        entry?.model.as_ref()?.first()
    }

    fn text(text: &'static str) -> RenderSection<ToolRegistration> {
        Arc::new(move |_, _| async move { Ok(Some(text.to_owned())) }.boxed())
    }

    fn error_503() -> FauxResponseStep {
        faux_assistant_message(
            Vec::<AssistantContent>::new(),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::Error),
                error_message: Some("503 Service Unavailable".to_owned()),
                ..Default::default()
            },
        )
        .into()
    }

    fn answer(text: &str) -> FauxResponseStep {
        faux_assistant_message(text, FauxAssistantMessageOptions::default()).into()
    }

    fn roles(messages: &[Message]) -> Vec<String> {
        messages
            .iter()
            .map(|message| {
                serde_json::to_value(message).unwrap()["role"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect()
    }

    fn stream(options: JsonValue) -> Option<ConversationStreamOptions> {
        Some(serde_json::from_value(options).expect("stream options"))
    }

    /// A shared clock a test sets, as upstream's `let now`.
    fn clock(setup: &ChatSetup, start: f64) -> Arc<Mutex<f64>> {
        let now = Arc::new(Mutex::new(start));
        let read = now.clone();
        setup.set_now(move || *read.lock());
        now
    }

    fn deferred_setup(pending_fetches: Option<f64>, poll_after_ms: f64) -> ChatSetup {
        chat_setup(RegisterFauxProviderOptions {
            deferred: Some(FauxDeferredOptions {
                pending_fetches,
                poll_after_ms: Some(poll_after_ms),
            }),
            ..Default::default()
        })
    }

    async fn generation_deferred(harness: &dyn Harness) -> bool {
        live(harness)
            .await
            .is_some_and(|live| live["generation"].get("deferred").is_some())
    }

    #[tokio::test]
    async fn reruns_preparation_interrupted_before_its_commit() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let reached = deferred::<()>();
        let block = Arc::new(AtomicBool::new(true));
        {
            let reached = reached.clone();
            add_section(
                &setup.registry,
                "preamble",
                Arc::new(move |_input, ctx| {
                    let reached = reached.clone();
                    let block = block.clone();
                    async move {
                        if block.swap(false, Ordering::SeqCst) {
                            reached.resolve(());
                            aborted::<()>(ctx.abort_signal().unwrap().clone()).await?;
                        }
                        Ok(Some("p".to_owned()))
                    }
                    .boxed()
                }),
                None,
                None,
            );
        }
        setup.faux.set_responses(vec![answer("answer")]);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let id = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        reached.promise.clone().await.unwrap();
        let task_id = run_task_id(opened.harness.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        assert_eq!(
            checkpoint(opened.harness.as_ref(), task_id).await,
            Some(json!({ "phase": "prepare", "attempt": 1 }))
        );
        opened.harness.resume().unwrap();
        assert_eq!(status(opened.harness.as_ref(), id).await["status"], "done");
        assert_eq!(
            kinds(opened.root.as_ref()).await,
            ["pi.user", "pi.system", "pi.assistant"]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resends_a_request_interrupted_before_any_partial_without_repeating_preparation() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_section(
            &setup.registry,
            "preamble",
            text("p"),
            Some(SectionOptions { tag: Some(false) }),
            None,
        );
        let busy = unanswered();
        let sent: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
        let timeouts: Arc<Mutex<Vec<Option<f64>>>> = Arc::default();
        {
            let (sent, timeouts) = (sent.clone(), timeouts.clone());
            setup.faux.set_responses(vec![
                busy.step,
                FauxResponseStep::factory(move |request, options, _state, _model| {
                    sent.lock().push(roles(&request.messages));
                    timeouts
                        .lock()
                        .push(options.and_then(|options| options.base.base.timeout_ms));
                    Ok(faux_assistant_message(
                        "answer",
                        FauxAssistantMessageOptions::default(),
                    ))
                }),
            ]);
        }
        let opened = open(&path, &setup).await;
        setup.settings.lock().stream = stream(json!({ "timeoutMs": 1234 }));
        opened.harness.resume().unwrap();
        let id = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        busy.reached.clone().await.unwrap();
        let task_id = run_task_id(opened.harness.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        assert_match_object(
            &checkpoint(opened.harness.as_ref(), task_id).await.unwrap(),
            &json!({
                "phase": "request",
                "attempt": 1,
                "thinkingLevel": "off",
                "streamOptions": { "timeoutMs": 1234 },
            }),
        );
        // The resend uses the pinned request, not options changed after preparation.
        setup.settings.lock().stream = stream(json!({ "timeoutMs": 999 }));
        assert_match_object(
            &live(opened.harness.as_ref()).await.unwrap(),
            &json!({ "generation": { "attempt": 1 } }),
        );
        opened.harness.resume().unwrap();
        assert_eq!(status(opened.harness.as_ref(), id).await["status"], "done");
        assert_eq!(*sent.lock(), [["system", "user"]]);
        assert_eq!(*timeouts.lock(), [Some(1234.0)]);
        assert_eq!(
            kinds(opened.root.as_ref()).await,
            ["pi.user", "pi.system", "pi.assistant"]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn converts_a_committed_partial_into_an_aborted_entry_and_resends_the_same_messages() {
        let (_directory, path) = sqlite_path();
        let slow = chat_setup(RegisterFauxProviderOptions {
            tokens_per_second: Some(20.0),
            token_size: Some(FauxTokenSize {
                min: Some(1.0),
                max: Some(1.0),
            }),
            ..Default::default()
        });
        slow.faux.set_responses(vec![answer(&"z".repeat(400))]);
        let opened = open(&path, &slow).await;
        opened.harness.resume().unwrap();
        let watch = opened
            .harness
            .watch_doc(
                &LIVE_DOC.erased(),
                DocArgs::owned(opened.root.id()),
                &context(),
            )
            .await
            .unwrap()
            .unwrap();
        let watched: Arc<Mutex<Option<String>>> = Arc::default();
        {
            let watched = watched.clone();
            watch
                .start(Arc::new(on_value(
                    move |call: crate::session_support::ValueCall<Json>, _| {
                        let value = call.value.to_value();
                        let text = serde_json::from_value::<Message>(
                            value["generation"]["message"].clone(),
                        )
                        .ok()
                        .and_then(|message| text_of(Some(&message)));
                        if text.is_some() {
                            *watched.lock() = text;
                        }
                        async { Ok(()) }
                    },
                )))
                .unwrap();
        }
        let id = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        wait_for(|| watched.lock().is_some(), None).await;
        opened.harness.close(&context()).await.unwrap();

        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let sent: Arc<Mutex<Vec<Vec<String>>>> = Arc::default();
        {
            let sent = sent.clone();
            setup
                .faux
                .set_responses(vec![FauxResponseStep::factory(move |request, _, _, _| {
                    sent.lock().push(roles(&request.messages));
                    Ok(faux_assistant_message(
                        "answer",
                        FauxAssistantMessageOptions::default(),
                    ))
                })]);
        }
        let opened = open(&path, &setup).await;
        let stored = live(opened.harness.as_ref()).await.unwrap();
        let partial = text_of(Some(
            &serde_json::from_value::<Message>(stored["generation"]["message"].clone()).unwrap(),
        ))
        .unwrap();
        // Everything observers saw before the crash is durable.
        assert!(partial.starts_with(watched.lock().as_deref().unwrap()));
        opened.harness.resume().unwrap();
        assert_eq!(status(opened.harness.as_ref(), id).await["status"], "done");
        assert_eq!(*sent.lock(), [["user"]]);
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.kind.as_str())
                .collect::<Vec<_>>(),
            ["pi.user", "pi.assistant", "pi.assistant"]
        );
        let converted = first_model(Some(&entries[1])).unwrap();
        let Message::Assistant(assistant) = converted else {
            panic!("expected an assistant message");
        };
        assert_eq!(assistant.stop_reason, StopReason::Aborted);
        assert_eq!(text_of(Some(converted)), Some(partial));
        assert_eq!(live(opened.harness.as_ref()).await, Some(json!({})));
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn resumes_a_retry_backoff_after_reopen() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let now = clock(&setup, 1_000.0);
        setup
            .faux
            .set_responses(vec![error_503(), answer("recovered")]);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(2.0),
            base_delay_ms: Some(60_000.0),
            max_agent_delay_ms: None,
        });
        let id = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        {
            let harness = opened.harness.clone();
            wait_for(
                move || {
                    let harness = harness.clone();
                    async move {
                        live(harness.as_ref())
                            .await
                            .is_some_and(|live| live["generation"].get("retry").is_some())
                    }
                    .boxed()
                },
                None,
            )
            .await;
        }
        let task_id = run_task_id(opened.harness.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        assert_eq!(
            task_state(opened.harness.as_ref(), task_id).await,
            Some(json!({
                "status": "sleeping",
                "checkpoint": { "phase": "retry", "attempt": 1, "until": 61_000 },
                "until": 61_000,
            }))
        );
        {
            let harness = opened.harness.clone();
            eventually(move || !harness.wake().active).await;
        }
        assert_eq!(
            js(&serde_json::to_value(opened.harness.wake()).unwrap()),
            json!({ "active": false, "at": 61_000 })
        );
        // An early wake retries nothing.
        opened.harness.resume().unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(setup.faux.state.lock().call_count, 1);
        let current = live(opened.harness.as_ref()).await.unwrap();
        assert_eq!(
            current,
            json!({
                "run": { "taskId": task_id, "inputs": [id], "turns": 0, "first": current["run"]["first"] },
                "generation": { "attempt": 1, "retry": { "at": 61_000, "error": "503 Service Unavailable" } },
            })
        );
        assert!(current["run"]["first"].is_number());
        *now.lock() = 61_000.0;
        opened.harness.resume().unwrap();
        assert_eq!(status(opened.harness.as_ref(), id).await["status"], "done");
        assert_eq!(
            kinds(opened.root.as_ref()).await,
            ["pi.user", "pi.assistant", "pi.assistant"]
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn sleeps_again_for_a_retry_stored_as_a_running_phase_by_an_earlier_version() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        let now = clock(&setup, 1_000.0);
        setup
            .faux
            .set_responses(vec![error_503(), answer("recovered")]);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        setup.settings.lock().retry = Some(PartialRetryPolicy {
            enabled: Some(true),
            max_retries: Some(2.0),
            base_delay_ms: Some(60_000.0),
            max_agent_delay_ms: None,
        });
        let id = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        {
            let harness = opened.harness.clone();
            wait_for(
                move || {
                    let harness = harness.clone();
                    async move {
                        let Some(live) = live(harness.as_ref()).await else {
                            return false;
                        };
                        let Ok(task) =
                            serde_json::from_value::<TaskId>(live["run"]["taskId"].clone())
                        else {
                            return false;
                        };
                        task_state(harness.as_ref(), task)
                            .await
                            .is_some_and(|state| state["status"] == "sleeping")
                    }
                    .boxed()
                },
                None,
            )
            .await;
        }
        let task_id = run_task_id(opened.harness.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();
        // Earlier versions slept inside a running `retry` phase.
        {
            let database = rusqlite::Connection::open(&path).unwrap();
            database
                .execute(
                    "UPDATE tasks SET status = 'running', record = json_set(json_remove(record, '$.state.until'), '$.state.status', 'running') WHERE id = ?",
                    [serde_json::to_value(task_id).unwrap().as_i64().unwrap()],
                )
                .unwrap();
        }

        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        {
            let harness = opened.harness.clone();
            wait_for(
                move || {
                    let harness = harness.clone();
                    async move {
                        task_state(harness.as_ref(), task_id)
                            .await
                            .is_some_and(|state| state["status"] == "sleeping")
                    }
                    .boxed()
                },
                None,
            )
            .await;
        }
        assert_match_object(
            &task_state(opened.harness.as_ref(), task_id).await.unwrap(),
            &json!({ "status": "sleeping", "until": 61_000 }),
        );
        assert_eq!(setup.faux.state.lock().call_count, 1);
        *now.lock() = 61_000.0;
        opened.harness.resume().unwrap();
        assert_eq!(status(opened.harness.as_ref(), id).await["status"], "done");
        assert_eq!(setup.faux.state.lock().call_count, 2);
        opened.harness.close(&context()).await.unwrap();
    }

    async fn wait_deferred(harness: &Arc<dyn Harness>) {
        let harness = harness.clone();
        wait_for(
            move || -> BoxFuture<'static, bool> {
                let harness = harness.clone();
                async move { generation_deferred(harness.as_ref()).await }.boxed()
            },
            None,
        )
        .await;
    }

    #[tokio::test]
    async fn resumes_polling_a_deferred_response_after_reopen() {
        let (_directory, path) = sqlite_path();
        let setup = deferred_setup(None, 60_000.0);
        let now = clock(&setup, 1_000.0);
        setup.faux.set_responses(vec![answer("deferred answer")]);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        setup.settings.lock().stream = stream(json!({ "deferred": true }));
        let id = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        wait_deferred(&opened.harness).await;
        let task_id = run_task_id(opened.harness.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        assert_match_object(
            &checkpoint(opened.harness.as_ref(), task_id).await.unwrap(),
            &json!({ "phase": "poll", "attempt": 1, "pollAt": 61_000 }),
        );
        assert_match_object(
            &task_state(opened.harness.as_ref(), task_id).await.unwrap(),
            &json!({ "status": "sleeping", "until": 61_000 }),
        );
        {
            let harness = opened.harness.clone();
            eventually(move || !harness.wake().active).await;
        }
        assert_eq!(
            js(&serde_json::to_value(opened.harness.wake()).unwrap()),
            json!({ "active": false, "at": 61_000 })
        );
        *now.lock() = 61_000.0;
        opened.harness.resume().unwrap();
        let settled = status(opened.harness.as_ref(), id).await;
        let answer = assistant_entry(opened.root.as_ref(), answer_of(&settled)).await;
        assert_eq!(
            text_of(first_model(answer.as_ref())),
            Some("deferred answer".to_owned())
        );
        assert_eq!(setup.faux.state.lock().deferred_fetch_count, 1);
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn polls_a_checkpoint_stored_without_a_thinking_level_and_records_none() {
        let (_directory, path) = sqlite_path();
        let setup = deferred_setup(None, 60_000.0);
        let now = clock(&setup, 1_000.0);
        setup.faux.set_responses(vec![answer("deferred answer")]);
        let opened = open(&path, &setup).await;
        opened
            .root
            .configure(
                AgentChange {
                    thinking_level: Some(Some(ModelThinkingLevel::High)),
                    ..Default::default()
                },
                &context(),
            )
            .await
            .unwrap();
        opened.harness.resume().unwrap();
        setup.settings.lock().stream = stream(json!({ "deferred": true }));
        let id = opened
            .root
            .submit(input("hi"), &context())
            .await
            .unwrap()
            .id();
        wait_deferred(&opened.harness).await;
        let task_id = run_task_id(opened.harness.as_ref()).await;
        assert_match_object(
            &checkpoint(opened.harness.as_ref(), task_id).await.unwrap(),
            &json!({ "phase": "poll", "thinkingLevel": "high" }),
        );
        opened.harness.close(&context()).await.unwrap();
        // Earlier versions stored poll checkpoints without the field.
        {
            let database = rusqlite::Connection::open(&path).unwrap();
            database
                .execute(
                    "UPDATE tasks SET record = json_remove(record, '$.state.checkpoint.thinkingLevel') WHERE id = ?",
                    [serde_json::to_value(task_id).unwrap().as_i64().unwrap()],
                )
                .unwrap();
        }

        let opened = open(&path, &setup).await;
        assert!(
            checkpoint(opened.harness.as_ref(), task_id)
                .await
                .unwrap()
                .get("thinkingLevel")
                .is_none()
        );
        *now.lock() = 61_000.0;
        opened.harness.resume().unwrap();
        let settled = status(opened.harness.as_ref(), id).await;
        let entry = assistant_entry(opened.root.as_ref(), answer_of(&settled)).await;
        let answer = first_model(entry.as_ref());
        assert_eq!(text_of(answer), Some("deferred answer".to_owned()));
        assert!(
            serde_json::to_value(answer.unwrap())
                .unwrap()
                .get("thinkingLevel")
                .is_none()
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn fails_no_model_when_the_pinned_model_is_gone_after_reopen_in_request_and_in_poll() {
        let (_directory, path) = sqlite_path();
        let setup = deferred_setup(None, 60_000.0);
        let now = clock(&setup, 1_000.0);
        let busy = unanswered();
        setup
            .faux
            .set_responses(vec![busy.step, answer("deferred")]);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let requesting = opened
            .root
            .submit(input("one"), &context())
            .await
            .unwrap()
            .id();
        busy.reached.clone().await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        // Reopened without the faux provider: the request's pinned model is unknown.
        let empty = ChatSetup {
            faux: setup.faux.clone(),
            models: create_models(None),
            registry: setup.registry.clone(),
            reports: setup.reports.clone(),
            infos: setup.infos.clone(),
            settings: setup.settings.clone(),
            now: setup.now.clone(),
            identity: setup.identity.clone(),
        };
        let opened = open(&path, &empty).await;
        opened.harness.resume().unwrap();
        assert_match_object(
            &status(opened.harness.as_ref(), requesting).await,
            &json!({ "status": "unanswered", "reason": "no_model" }),
        );
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        setup.settings.lock().stream = stream(json!({ "deferred": true }));
        opened.harness.resume().unwrap();
        let polling = opened
            .root
            .submit(input("two"), &context())
            .await
            .unwrap()
            .id();
        wait_deferred(&opened.harness).await;
        opened.harness.close(&context()).await.unwrap();

        // The poll sleeps until it is due; then the model is resolved.
        *now.lock() = 61_000.0;
        let opened = open(&path, &empty).await;
        opened.harness.resume().unwrap();
        assert_match_object(
            &status(opened.harness.as_ref(), polling).await,
            &json!({ "status": "unanswered", "reason": "no_model" }),
        );
        opened.harness.close(&context()).await.unwrap();
    }

    #[tokio::test]
    async fn runs_a_print_style_turn_and_reads_the_durable_answer_after_reopen() {
        let (_directory, path) = sqlite_path();
        let setup = chat_setup(RegisterFauxProviderOptions::default());
        add_section(
            &setup.registry,
            "preamble",
            text("You are terse."),
            Some(SectionOptions { tag: Some(false) }),
            None,
        );
        setup.faux.set_responses(vec![answer("42")]);
        let opened = open(&path, &setup).await;
        opened.harness.resume().unwrap();
        let submission = opened
            .root
            .submit(input("answer?"), &context())
            .await
            .unwrap();
        let settled = submission.wait(&context()).await.unwrap();
        let settled_json = serde_json::to_value(&settled).unwrap();
        let answer = assistant_entry(opened.root.as_ref(), answer_of(&settled_json)).await;
        assert_eq!(text_of(first_model(answer.as_ref())), Some("42".to_owned()));
        opened.harness.close(&context()).await.unwrap();

        let opened = open(&path, &setup).await;
        assert_eq!(
            opened
                .harness
                .submission(submission.id(), &context())
                .await
                .unwrap()
                .unwrap()
                .status(&context())
                .await
                .unwrap(),
            settled
        );
        assert_eq!(
            assistant_entry(opened.root.as_ref(), answer_of(&settled_json)).await,
            answer
        );
        opened.harness.close(&context()).await.unwrap();
    }
}
