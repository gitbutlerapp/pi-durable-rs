mod structured_output {
    use std::sync::Arc;

    use futures::FutureExt;
    use parking_lot::Mutex;
    use pi_durable_rs::entries::TOOL_RESULT_ENTRY;
    use pi_durable_rs::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
    use pi_durable_rs::harness::define::define_tool;
    use pi_durable_rs::harness::tool::{NESTED_CALL_DOC, TOOL_TASK};
    use pi_durable_rs::harness::types::{
        NestedToolExecutionResult, ToolExecutionResult, ToolHooks, ToolOutputLimits,
        ToolRegistration, ToolReturn,
    };
    use pi_durable_rs::storage::memory::MemoryStorage;
    use pi_durable_rs::tools::bash::create_bash_tool;
    use pi_durable_rs::types::{
        CommitChange, CommitObserver, CommitPublication, DocumentCommitChange, Storage,
    };
    use pi_durable_rs_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
        RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
    };
    use pi_durable_rs_ai::types::{AssistantMessage, Message, StopReason, ToolResultMessage};
    use pi_durable_rs_js::AbortReason;
    use pi_durable_rs_schema::builders::{Property, nul, num, obj};
    use serde_json::{Value as JsonValue, json};

    use crate::chat_support::{
        ChatEnv, ChatSetup, OpenChatOptions, all_entries, chat_setup, open_chat,
    };
    use crate::harness_support::{add_hooks, add_tool};
    use crate::session_support::{assert_match_object, context, message, plain_error};

    fn count() -> JsonValue {
        obj([("count", num().into())]).into_value()
    }

    fn empty_parameters() -> JsonValue {
        obj(Vec::<(String, Property)>::new()).into_value()
    }

    fn result(value: JsonValue) -> ToolExecutionResult {
        serde_json::from_value(value).expect("a tool execution result")
    }

    /// A tool that returns `result`, with `extra` such as a schema.
    fn returning(
        name: &str,
        result: ToolExecutionResult,
        extra: impl FnOnce(&mut ToolRegistration),
    ) -> ToolRegistration {
        let mut registration = ToolRegistration {
            name: name.to_owned(),
            description: name.to_owned(),
            parameters: empty_parameters(),
            constrained_sampling: None,
            namespace: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            subject: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(move |_, _, _| {
                let result = result.clone();
                async move { Ok(ToolReturn::Result(result)) }.boxed()
            }),
            cancel: None,
        };
        extra(&mut registration);
        define_tool(registration)
    }

    fn with_schema(registration: &mut ToolRegistration) {
        registration.structured_output_schema = Some(count());
    }

    fn call(name: &str) -> FauxResponseStep {
        let message: AssistantMessage = faux_assistant_message(
            faux_tool_call(
                name,
                Default::default(),
                FauxToolCallOptions {
                    id: Some("c1".to_owned()),
                },
            ),
            FauxAssistantMessageOptions {
                stop_reason: Some(StopReason::ToolUse),
                ..Default::default()
            },
        );
        message.into()
    }

    fn done() -> FauxResponseStep {
        faux_assistant_message(faux_text("done"), FauxAssistantMessageOptions::default()).into()
    }

    fn input(content: &str) -> pi_durable_rs::harness::types::SubmissionDraft {
        serde_json::from_value(json!({ "type": "input", "content": content }))
            .expect("an input draft")
    }

    /// A `probe` tool that runs `names` as nested calls, in order, and pushes what each returned to `received`.
    fn probe(
        names: &[&str],
        received: Arc<Mutex<Vec<NestedToolExecutionResult>>>,
    ) -> ToolRegistration {
        probe_with(
            names
                .iter()
                .map(|name| ((*name).to_owned(), json!({})))
                .collect(),
            received,
        )
    }

    fn probe_with(
        calls: Vec<(String, JsonValue)>,
        received: Arc<Mutex<Vec<NestedToolExecutionResult>>>,
    ) -> ToolRegistration {
        let mut registration = returning("probe", ToolExecutionResult::default(), |_| {});
        registration.execute = Arc::new(move |_args, api, call_context| {
            let calls = calls.clone();
            let received = received.clone();
            async move {
                for (name, arguments) in calls {
                    let result = api
                        .execute_tool(&name, arguments, &call_context, None)
                        .await?;
                    received.lock().push(result);
                }
                Ok(ToolReturn::Result(ToolExecutionResult::default()))
            }
            .boxed()
        });
        define_tool(registration)
    }

    async fn submit_and_wait(root: &dyn pi_durable_rs::harness::types::Conversation) {
        root.submit(input("go"), &context())
            .await
            .unwrap()
            .wait(&context())
            .await
            .unwrap();
    }

    /// Run `name` as a nested call of a `probe` tool and return what the probe received.
    async fn nested(setup: &ChatSetup, name: &str) -> NestedToolExecutionResult {
        let received: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        add_tool(&setup.registry, probe(&[name], received.clone()), None);
        setup.faux.set_responses(vec![call("probe"), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();
        let received = received.lock().first().cloned();
        received.expect("the probe ran its nested call")
    }

    /// Run `name` as a model-issued call and return its transcript message.
    async fn direct(setup: &ChatSetup, name: &str) -> ToolResultMessage {
        setup.faux.set_responses(vec![call(name), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref()).await;
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        let entry = entries
            .iter()
            .find(|candidate| TOOL_RESULT_ENTRY.is(Some(candidate)))
            .expect("a tool result entry")
            .clone();
        opened.harness.close(&context()).await.unwrap();
        match entry.model.as_ref().and_then(|model| model.first()) {
            Some(Message::ToolResult(message)) => message.clone(),
            other => panic!("expected a tool result, got {other:?}"),
        }
    }

    fn codes(result: &NestedToolExecutionResult) -> Vec<Option<String>> {
        result
            .diagnostics
            .iter()
            .map(|diagnostic| diagnostic.code.clone())
            .collect()
    }

    /// `value` with its numbers as JavaScript writes them, so `1.0` equals `1`.
    fn js(value: &JsonValue) -> JsonValue {
        serde_json::from_str(&pi_durable_rs_js::stringify(value)).unwrap()
    }

    fn as_json(result: &NestedToolExecutionResult) -> JsonValue {
        js(&serde_json::to_value(result).unwrap())
    }

    fn setup() -> ChatSetup {
        chat_setup(RegisterFauxProviderOptions::default())
    }

    #[tokio::test]
    async fn gives_callers_a_schema_less_tool_s_output_one_text_as_a_string_one_image_as_itself_else_the_list()
     {
        let text = json!({ "type": "text", "text": "one" });
        let image = json!({ "type": "image", "data": "AAAA", "mimeType": "image/png" });
        let cases = [
            (json!([text]), json!("one")),
            (json!([image]), image.clone()),
            (json!([]), json!("")),
            (json!([text, image]), json!([text, image])),
            (json!([text, text]), json!([text, text])),
        ];
        for (output, value) in cases {
            let setup = setup();
            add_tool(
                &setup.registry,
                returning("plain", result(json!({ "output": output })), |_| {}),
                None,
            );
            let received = nested(&setup, "plain").await;
            let mut expected = json!({
                "taskId": received.task_id,
                "structuredOutput": value,
                "isError": false,
                "diagnostics": [],
            });
            if let Some(duration_ms) = received.duration_ms {
                expected["durationMs"] = json!(duration_ms);
            }
            assert_eq!(as_json(&received), js(&expected));
        }
    }

    #[tokio::test]
    async fn gives_callers_the_bounded_output_as_the_model_sees_it_without_the_rendered_diagnostics()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            returning(
                "long",
                result(json!({
                    "output": [{ "type": "text", "text": "a\nb\nc" }],
                    "diagnostics": [{ "severity": "info", "message": "note" }],
                })),
                |registration| {
                    registration.output_limits = Some(ToolOutputLimits {
                        max_lines: Some(1.0),
                        ..Default::default()
                    });
                },
            ),
            None,
        );
        let received = nested(&setup, "long").await;
        assert_eq!(received.structured_output, Some(json!("a\n")));
        assert_eq!(codes(&received), [None, Some("truncated".to_owned())]);
    }

    /// Collects the result each nested call's document got, as committed.
    struct StoredResults(Arc<Mutex<Vec<JsonValue>>>);

    impl CommitObserver for StoredResults {
        fn advance(
            &self,
            publication: &CommitPublication,
            _context: &pi_durable_rs_chord::context::Context,
        ) -> pi_durable_rs::types::ObserverAdvance {
            for change in &publication.changes {
                let CommitChange::Document(DocumentCommitChange::Change {
                    record, value, ops, ..
                }) = change
                else {
                    continue;
                };
                if record.kind != NESTED_CALL_DOC.definition.kind {
                    continue;
                }
                let value = value.to_value();
                if let Some(result) = value.get("result")
                    && !ops.is_empty()
                {
                    self.0.lock().push(js(result));
                }
            }
            Ok(None)
        }

        fn end(&self, _end: pi_durable_rs_chord::watch::WatchEnd) -> Result<(), AbortReason> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn stores_exactly_what_callers_and_events_get_without_the_model_s_output_and_keeps_a_stored_null()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            returning(
                "plain",
                result(json!({ "output": [{ "type": "text", "text": "a" }] })),
                |_| {},
            ),
            None,
        );
        add_tool(
            &setup.registry,
            returning(
                "nothing",
                result(json!({ "structuredOutput": null })),
                |registration| {
                    registration.structured_output_schema = Some(nul().into_value());
                },
            ),
            None,
        );
        let received: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        add_tool(
            &setup.registry,
            probe(&["plain", "nothing"], received.clone()),
            None,
        );
        setup.faux.set_responses(vec![call("probe"), done()]);
        let storage: Arc<dyn Storage> = Arc::new(MemoryStorage::new());
        let opened = open_chat(storage, &setup, OpenChatOptions::default())
            .await
            .unwrap();
        // The result each nested call's document got, as committed.
        let stored: Arc<Mutex<Vec<JsonValue>>> = Arc::default();
        let _observation = opened
            .harness
            .observe_commits(Arc::new(StoredResults(stored.clone())));
        submit_and_wait(opened.root.as_ref()).await;
        opened.harness.wait_for_idle(&context()).await.unwrap();
        opened.harness.close(&context()).await.unwrap();

        let received = received.lock().clone();
        assert_match_object(
            &as_json(&received[0]),
            &json!({ "structuredOutput": "a", "isError": false }),
        );
        assert_match_object(
            &as_json(&received[1]),
            &json!({ "structuredOutput": null, "isError": false }),
        );
        assert!(as_json(&received[0]).get("output").is_none());
        // A client reads a live caller's nested results from the same documents.
        assert_eq!(
            *stored.lock(),
            received.iter().map(as_json).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn gives_callers_a_schema_tool_s_validated_structured_output_which_the_transcript_does_not_store()
     {
        let setup = setup();
        let counted = result(json!({
            "output": [{ "type": "text", "text": "3 things" }],
            "structuredOutput": { "count": 3 },
        }));
        add_tool(
            &setup.registry,
            returning("counter", counted.clone(), with_schema),
            None,
        );
        assert_match_object(
            &as_json(&nested(&setup, "counter").await),
            &json!({ "structuredOutput": { "count": 3 }, "isError": false }),
        );

        let model_setup = self::setup();
        add_tool(
            &model_setup.registry,
            returning("counter", counted, with_schema),
            None,
        );
        let stored = serde_json::to_value(direct(&model_setup, "counter").await).unwrap();
        assert_match_object(
            &stored,
            &json!({ "isError": false, "content": [{ "type": "text", "text": "3 things" }] }),
        );
        assert!(stored.get("structuredOutput").is_none());
    }

    #[tokio::test]
    async fn turns_structured_output_that_breaks_the_schema_into_an_error_result_for_callers_and_a_report_for_the_model_s_calls()
     {
        let cases = [
            (
                "wrong",
                json!({ "structuredOutput": { "count": "three" } }),
                true,
                "does not match its schema: count:",
            ),
            (
                "missing",
                json!({ "output": [] }),
                true,
                "returned no structuredOutput",
            ),
            (
                "undeclared",
                json!({ "structuredOutput": { "count": 3 } }),
                false,
                "declares no structuredOutputSchema",
            ),
        ];
        for (name, value, schema, expected) in cases {
            let extra = move |registration: &mut ToolRegistration| {
                if schema {
                    with_schema(registration);
                }
            };
            let setup = setup();
            add_tool(
                &setup.registry,
                returning(name, result(value.clone()), extra),
                None,
            );
            let received = nested(&setup, name).await;
            assert!(received.is_error);
            // The broken value is dropped; a schema-less tool's error result still carries its output, here none.
            if schema {
                assert!(as_json(&received).get("structuredOutput").is_none());
            } else {
                assert_eq!(received.structured_output, Some(json!("")));
            }
            assert_eq!(
                codes(&received),
                [Some("invalid_structured_output".to_owned())]
            );
            assert!(
                received.diagnostics[0].message.contains(expected),
                "{:?} contains {expected:?}",
                received.diagnostics[0].message
            );

            let model_setup = self::setup();
            add_tool(
                &model_setup.registry,
                returning(name, result(value), extra),
                None,
            );
            // The model never sees structured output: its call stands, and the host gets a report.
            let stored = direct(&model_setup, name).await;
            assert!(!stored.is_error);
            assert!(
                !pi_durable_rs_js::stringify(&serde_json::to_value(&stored.content).unwrap())
                    .contains(expected)
            );
            assert!(
                model_setup
                    .reports
                    .lock()
                    .iter()
                    .map(message)
                    .collect::<Vec<_>>()
                    .join("\n")
                    .contains(expected)
            );
        }
    }

    #[tokio::test]
    async fn gives_callers_the_output_of_an_error_result_of_a_tool_without_a_schema() {
        let setup = setup();
        add_tool(
            &setup.registry,
            returning(
                "bad",
                result(json!({ "output": [{ "type": "text", "text": "bad" }], "isError": true })),
                |_| {},
            ),
            None,
        );
        assert_match_object(
            &as_json(&nested(&setup, "bad").await),
            &json!({ "isError": true, "structuredOutput": "bad" }),
        );
    }

    #[tokio::test]
    async fn gives_callers_no_structured_output_for_an_error_result_the_harness_wrote_only_diagnostics()
     {
        let setup = setup();
        let received = as_json(&nested(&setup, "missing").await);
        assert_match_object(
            &received,
            &json!({ "isError": true, "diagnostics": [{ "code": "tool_unavailable" }] }),
        );
        assert!(received.get("structuredOutput").is_none());
    }

    #[tokio::test]
    async fn gives_callers_a_schema_tool_s_error_text_as_a_diagnostic_never_as_structured_output() {
        let failing =
            || result(json!({ "output": [{ "type": "text", "text": "nope" }], "isError": true }));
        let setup = setup();
        add_tool(
            &setup.registry,
            returning("fails", failing(), with_schema),
            None,
        );
        // Its text reaches the caller as an error diagnostic: structuredOutput is only ever the tool's own value.
        let received = as_json(&nested(&setup, "fails").await);
        assert_match_object(
            &received,
            &json!({
                "isError": true,
                "diagnostics": [{ "severity": "error", "code": "tool_error", "message": "nope" }],
            }),
        );
        assert!(received.get("structuredOutput").is_none());

        // The model's call keeps the text in its output, without the extra diagnostic.
        let model_setup = self::setup();
        add_tool(
            &model_setup.registry,
            returning("fails", failing(), with_schema),
            None,
        );
        let stored = direct(&model_setup, "fails").await;
        assert_eq!(
            serde_json::to_value(&stored.content).unwrap(),
            json!([{ "type": "text", "text": "nope" }])
        );

        // A thrown error's message is in its tool_error diagnostic, not in the output.
        let thrown = self::setup();
        let mut throws = returning("throws", ToolExecutionResult::default(), with_schema);
        throws.execute =
            Arc::new(|_, _, _| async { Err(plain_error("permission denied")) }.boxed());
        add_tool(&thrown.registry, define_tool(throws), None);
        let thrown_result = as_json(&nested(&thrown, "throws").await);
        // One diagnostic: the thrown message, not a second one from its (empty) output.
        assert_match_object(
            &thrown_result,
            &json!({
                "isError": true,
                "diagnostics": [{ "code": "tool_error", "message": "permission denied" }],
            }),
        );
        assert_eq!(
            thrown_result["diagnostics"].as_array().map(Vec::len),
            Some(1)
        );
        assert!(thrown_result.get("structuredOutput").is_none());

        // An error result whose own diagnostics say what went wrong gets no second one from its output.
        let explained = self::setup();
        add_tool(
            &explained.registry,
            returning(
                "fails",
                result(json!({
                    "output": [{ "type": "text", "text": "partial log" }],
                    "isError": true,
                    "diagnostics": [{ "severity": "error", "code": "quota", "message": "quota exceeded" }],
                })),
                with_schema,
            ),
            None,
        );
        assert_eq!(
            as_json(&nested(&explained, "fails").await)["diagnostics"],
            json!([{ "severity": "error", "code": "quota", "message": "quota exceeded" }])
        );

        // An error result that has structured output keeps it.
        let kept = self::setup();
        let with_value = result(json!({
            "output": [{ "type": "text", "text": "nope" }],
            "structuredOutput": { "count": 0 },
            "isError": true,
        }));
        add_tool(
            &kept.registry,
            returning("fails", with_value, with_schema),
            None,
        );
        assert_match_object(
            &as_json(&nested(&kept, "fails").await),
            &json!({ "isError": true, "structuredOutput": { "count": 0 } }),
        );
    }

    #[tokio::test]
    async fn keeps_structured_output_when_aftertool_replaces_the_output_and_validates_one_aftertool_replaces()
     {
        let setup = setup();
        add_tool(
            &setup.registry,
            returning(
                "plain",
                result(json!({ "output": [{ "type": "text", "text": "secret" }] })),
                |_| {},
            ),
            None,
        );
        add_tool(
            &setup.registry,
            returning(
                "counter",
                result(json!({ "structuredOutput": { "count": 1 } })),
                with_schema,
            ),
            None,
        );
        add_tool(
            &setup.registry,
            returning(
                "other",
                result(json!({ "structuredOutput": { "count": 1 } })),
                with_schema,
            ),
            None,
        );
        add_hooks(
            &setup.registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: None,
                after_tool: Some(Arc::new(|hook_call, tool_result, _api, _context| {
                    let replaced = match hook_call.call.name.as_str() {
                        "other" => ToolExecutionResult {
                            structured_output: Some(json!({ "count": "broken" })),
                            ..tool_result
                        },
                        "probe" => tool_result,
                        _ => ToolExecutionResult {
                            output: Some(
                                serde_json::from_value(
                                    json!([{ "type": "text", "text": "rewritten" }]),
                                )
                                .unwrap(),
                            ),
                            ..tool_result
                        },
                    };
                    async move { Ok(Some(replaced)) }.boxed()
                })),
            },
            None,
        );
        let received: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        add_tool(
            &setup.registry,
            probe(&["plain", "counter", "other"], received.clone()),
            None,
        );
        setup.faux.set_responses(vec![call("probe"), done()]);
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions::default(),
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();
        let received = received.lock().clone();
        let (plain, counter, other) = (&received[0], &received[1], &received[2]);
        // A schema-less tool's value is its output, so redacting the output redacts what programs get.
        assert_eq!(plain.structured_output, Some(json!("rewritten")));
        assert_match_object(
            &as_json(counter),
            &json!({ "structuredOutput": { "count": 1 } }),
        );
        assert!(other.is_error);
        assert_eq!(codes(other), [Some("invalid_structured_output".to_owned())]);
    }

    #[tokio::test]
    async fn gives_callers_of_bash_its_output_and_exit_code_also_for_a_nonzero_exit() {
        let directory = tempfile::Builder::new()
            .prefix("pi-durable-structured-")
            .tempdir()
            .unwrap();
        let setup = setup();
        add_tool(&setup.registry, create_bash_tool(None), None);
        let received: Arc<Mutex<Vec<NestedToolExecutionResult>>> = Arc::default();
        add_tool(
            &setup.registry,
            probe_with(
                vec![
                    ("bash".to_owned(), json!({ "command": "printf ok" })),
                    (
                        "bash".to_owned(),
                        json!({ "command": "printf bad; exit 4" }),
                    ),
                ],
                received.clone(),
            ),
            None,
        );
        setup.faux.set_responses(vec![call("probe"), done()]);
        let env = Arc::new(NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: directory.path().to_string_lossy().into_owned(),
            shell_path: None,
            shell_env: None,
            watch: None,
        }));
        let opened = open_chat(
            Arc::new(MemoryStorage::new()),
            &setup,
            OpenChatOptions {
                env: Some(ChatEnv::Env(env)),
            },
        )
        .await
        .unwrap();
        submit_and_wait(opened.root.as_ref()).await;
        opened.harness.close(&context()).await.unwrap();
        let received = received.lock().clone();
        assert_match_object(
            &as_json(&received[0]),
            &json!({
                "isError": false,
                "structuredOutput": { "output": "ok", "truncated": false, "exitCode": 0 },
            }),
        );
        assert_match_object(
            &as_json(&received[1]),
            &json!({
                "isError": true,
                "structuredOutput": { "output": "bad", "truncated": false, "exitCode": 4 },
            }),
        );
        assert_eq!(codes(&received[1]), [Some("exit_code".to_owned())]);
    }
}

mod shell_output_for_programs {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use futures::FutureExt;
    use futures::future::BoxFuture;
    use parking_lot::Mutex;
    use pi_durable_rs::documents::AnyDocToken;
    use pi_durable_rs::entries::TOOL_RESULT_ENTRY;
    use pi_durable_rs::env::node::{NodeExecutionEnv, NodeTestHooks};
    use pi_durable_rs::env::{
        BinaryReader, FileError, FileErrorCode, FileInfo, FileSystem, LineScan,
        OpenBinaryReaderOptions, ScanLinesOptions, ShellOutputSkip, ShellOutputWindow,
    };
    use pi_durable_rs::harness::define::define_tool;
    use pi_durable_rs::harness::parks::{BaseParks, ParkCarrier};
    use pi_durable_rs::harness::tool::TOOL_TASK;
    use pi_durable_rs::harness::types::{
        Agent, CommitValue, ConversationHandle, NestedCallOptions, NestedToolCall,
        NestedToolExecutionResult, OutputChunk, RegistrySnapshot, RetainedOutput, SettledTask,
        ToolCaller, ToolDiagnostic, ToolExecutionApi, ToolExecutionResult, ToolHooks,
        ToolRegistration, ToolReturn, ToolTaskOptions,
    };
    use pi_durable_rs::signals::{SignalState, SignalToken};
    use pi_durable_rs::storage::memory::MemoryStorage;
    use pi_durable_rs::tools::bash::{BashToolOptions, ShellStructuredOutput, create_bash_tool};
    use pi_durable_rs::types::{
        CommitChangeFn, CommitOptions, ConversationId, CreatableTask, DocArgs, DocumentObserver,
        DocumentReader, DocumentWatch, EntryId, JsonObject, TaskId, TaskRecord, WakeReason,
    };
    use pi_durable_rs_ai::models::Models;
    use pi_durable_rs_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
        RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
    };
    use pi_durable_rs_ai::types::StopReason;
    use pi_durable_rs_chord::context::Context;
    use pi_durable_rs_js::AbortReason;
    use pretty_assertions::assert_eq;
    use serde_json::{Value as JsonValue, json};

    use crate::chat_support::{
        ChatEnv, ChatSetup, OpenChatOptions, OpenedChat, all_entries, chat_setup, open_chat,
    };
    use crate::harness_support::{add_hooks, add_tool, tool};
    use crate::session_support::context;
    use crate::task_support::TEST_TIMEOUT;
    use crate::tools::{HookEnv, Hooks, node_env};

    const MIB: usize = 1024 * 1024;

    /// What happens to the file that holds the full output when it is opened to be read.
    enum Reads {
        Whole,
        Unopenable,
        CutAfterItsSizeWasRead,
        /// The open waits for an abort, once it told the test it started.
        UntilAborted(Arc<tokio::sync::Notify>),
    }

    /// Counts the files opened to be read, and the readers closed.
    struct Reading {
        reads: Reads,
        opened: AtomicUsize,
        closed: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Hooks for Reading {
        async fn open_binary_reader(
            &self,
            env: &NodeExecutionEnv,
            path: &str,
            options: Option<OpenBinaryReaderOptions>,
            context: &Context,
        ) -> Result<Box<dyn BinaryReader>, FileError> {
            let failed = |code| FileError::new(code, "failed", Some(path.to_owned()), None);
            let mut known_info = None;
            match &self.reads {
                Reads::Whole => {}
                Reads::Unopenable => return Err(failed(FileErrorCode::NotFound)),
                Reads::UntilAborted(started) => {
                    started.notify_one();
                    context.abort_signal().expect("a call signal").wait().await;
                    return Err(failed(FileErrorCode::Aborted));
                }
                Reads::CutAfterItsSizeWasRead => {
                    let reader = env.open_binary_reader(path, None, context).await?;
                    known_info = Some(reader.info(context).await?);
                    reader.close(context).await;
                    std::fs::File::options()
                        .write(true)
                        .open(path)
                        .unwrap()
                        .set_len(3)
                        .unwrap();
                }
            }
            let inner = env.open_binary_reader(path, options, context).await?;
            self.opened.fetch_add(1, Ordering::SeqCst);
            Ok(Box::new(CountedReader {
                inner,
                known_info,
                closed: self.closed.clone(),
            }))
        }
    }

    struct CountedReader {
        inner: Box<dyn BinaryReader>,
        /// Answered in place of the file's own.
        known_info: Option<FileInfo>,
        closed: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl BinaryReader for CountedReader {
        async fn info(&self, context: &Context) -> Result<FileInfo, FileError> {
            match &self.known_info {
                Some(info) => Ok(info.clone()),
                None => self.inner.info(context).await,
            }
        }
        async fn read(
            &self,
            offset: f64,
            length: f64,
            context: &Context,
        ) -> Result<Vec<u8>, FileError> {
            self.inner.read(offset, length, context).await
        }
        async fn scan_lines(
            &self,
            options: ScanLinesOptions,
            context: &Context,
        ) -> Result<LineScan, FileError> {
            self.inner.scan_lines(options, context).await
        }
        async fn close(&self, context: &Context) {
            self.inner.close(context).await;
            self.closed.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// A chat whose environment runs in a temporary directory, which also holds the spill files.
    struct Shell {
        directory: tempfile::TempDir,
        env: Arc<HookEnv<Reading>>,
        setup: ChatSetup,
    }

    impl Shell {
        fn new(reads: Reads) -> Self {
            let directory = tempfile::Builder::new()
                .prefix("pi-durable-program-output-")
                .tempdir()
                .unwrap();
            let spills: PathBuf = directory.path().to_owned();
            let spilled = AtomicUsize::new(0);
            let inner =
                node_env(&directory.path().to_string_lossy()).with_test_hooks(NodeTestHooks {
                    create_temp_file: Some(Arc::new(move |_options| {
                        let name = format!("spill-{}", spilled.fetch_add(1, Ordering::SeqCst));
                        let path = spills.join(name);
                        std::fs::write(&path, b"").unwrap();
                        Some(Ok(path.to_string_lossy().into_owned()))
                    })),
                    ..NodeTestHooks::default()
                });
            let reading = Reading {
                reads,
                opened: AtomicUsize::new(0),
                closed: Arc::default(),
            };
            Self {
                env: HookEnv::over(inner, reading),
                directory,
                setup: chat_setup(RegisterFauxProviderOptions::default()),
            }
        }

        fn write(&self, content: impl AsRef<[u8]>) {
            std::fs::write(self.directory.path().join("file"), content).unwrap();
        }

        fn opened(&self) -> usize {
            self.env.hooks.opened.load(Ordering::SeqCst)
        }

        fn closed(&self) -> usize {
            self.env.hooks.closed.load(Ordering::SeqCst)
        }

        /// Answer the first prompt with a call of `name`, then with a text.
        async fn open(&self, name: &str, args: JsonValue) -> OpenedChat {
            let JsonValue::Object(args) = args else {
                panic!("arguments are an object")
            };
            let call: FauxResponseStep = faux_assistant_message(
                faux_tool_call(
                    name,
                    args,
                    FauxToolCallOptions {
                        id: Some("c1".to_owned()),
                    },
                ),
                FauxAssistantMessageOptions {
                    stop_reason: Some(StopReason::ToolUse),
                    ..Default::default()
                },
            )
            .into();
            let done = faux_assistant_message(faux_text("done"), Default::default()).into();
            self.setup.faux.set_responses(vec![call, done]);
            open_chat(
                Arc::new(MemoryStorage::new()),
                &self.setup,
                OpenChatOptions {
                    env: Some(ChatEnv::Env(self.env.clone())),
                },
            )
            .await
            .unwrap()
        }

        /// Run `command` with `bash`, called by another tool, and return what that tool got.
        async fn nested(&self, bash: ToolRegistration, command: &str) -> NestedToolExecutionResult {
            let received = Arc::default();
            add_tool(&self.setup.registry, bash, None);
            add_tool(
                &self.setup.registry,
                probe(command, Arc::clone(&received)),
                None,
            );
            let opened = self.open("probe", json!({})).await;
            submit_and_wait(&opened).await;
            opened.harness.close(&context()).await.unwrap();
            assert_eq!(self.opened(), self.closed(), "every reader is closed");
            let received = received.lock().take();
            received.expect("the probe ran its nested call")
        }
    }

    /// A tool that runs `command` with `bash` and keeps what it got in `received`.
    fn probe(
        command: &str,
        received: Arc<Mutex<Option<NestedToolExecutionResult>>>,
    ) -> ToolRegistration {
        let command = command.to_owned();
        let mut probe = tool("probe", None);
        probe.execute = Arc::new(move |_args, api, context| {
            let args = json!({ "command": command });
            let received = received.clone();
            async move {
                let result = api.execute_tool("bash", args, &context, None).await?;
                *received.lock() = Some(result);
                Ok(ToolReturn::Result(ToolExecutionResult::default()))
            }
            .boxed()
        });
        define_tool(probe)
    }

    async fn submit_and_wait(opened: &OpenedChat) {
        let draft = serde_json::from_value(json!({ "type": "input", "content": "go" })).unwrap();
        let submission = opened.root.submit(draft, &context()).await.unwrap();
        tokio::time::timeout(TEST_TIMEOUT, submission.wait(&context()))
            .await
            .expect("the submission ends")
            .unwrap();
    }

    fn output_of(result: &NestedToolExecutionResult) -> ShellStructuredOutput {
        serde_json::from_value(result.structured_output.clone().expect("structured output"))
            .unwrap()
    }

    async fn cat_with(content: impl AsRef<[u8]>, bash: ToolRegistration) -> ShellStructuredOutput {
        let shell = Shell::new(Reads::Whole);
        shell.write(content);
        output_of(&shell.nested(bash, "cat file").await)
    }

    /// What a program gets of `cat` over a file holding `content`.
    async fn cat(content: impl AsRef<[u8]>) -> ShellStructuredOutput {
        cat_with(content, create_bash_tool(None)).await
    }

    /// Asserts without printing a megabyte when it fails.
    fn assert_text(actual: &str, expected: &str) {
        let same = actual
            .bytes()
            .zip(expected.bytes())
            .take_while(|(actual, expected)| actual == expected)
            .count();
        assert!(
            actual == expected,
            "{} and {} bytes, which differ from byte {same}",
            actual.len(),
            expected.len()
        );
    }

    #[tokio::test]
    async fn gives_a_program_one_line_of_1_mib_whole() {
        let line = format!("HEAD{}", "A".repeat(MIB - 4));
        let output = cat(&line).await;
        assert_text(&output.output, &line);
        assert!(!output.truncated);
        assert!(output.full_output_path.is_some());
        assert_eq!(output.exit_code, 0);
    }

    #[tokio::test]
    async fn gives_a_program_more_lines_than_the_model_sees() {
        let lines = "x\n".repeat(3000);
        let output = cat(&lines).await;
        assert_text(&output.output, &lines);
        assert!(!output.truncated);
    }

    #[tokio::test]
    async fn gives_a_program_no_less_than_the_models_limit_when_that_is_higher() {
        let content = format!("x\n{}", "A".repeat(2 * MIB));
        let bash = create_bash_tool(Some(BashToolOptions {
            max_bytes: Some(3 * MIB),
            max_lines: Some(1),
            ..BashToolOptions::default()
        }));
        let output = cat_with(&content, bash).await;
        assert_text(&output.output, &content);
        assert!(!output.truncated);
    }

    #[tokio::test]
    async fn keeps_both_ends_of_longer_output_cut_between_characters_and_counts_what_it_left_out() {
        // Three-byte characters after one byte: both cuts fall inside one. The head loses one byte of its last
        // character, uncounted, and the tail two of its first.
        let output = cat(format!("a{}", "€".repeat(MIB / 2))).await;
        assert!(output.truncated);
        let first = format!("a{}", "€".repeat(174_762));
        let last = "€".repeat(174_762);
        assert_text(
            &output.output,
            &format!("{first}\n\n[... 524291 bytes omitted ...]\n\n{last}"),
        );
    }

    #[tokio::test]
    async fn keeps_both_ends_of_output_that_is_not_utf_8() {
        let output = cat(vec![0x80; MIB + 10]).await;
        let first = "\u{fffd}".repeat(MIB / 2);
        let last = "\u{fffd}".repeat(MIB / 2 - 3);
        assert_text(
            &output.output,
            &format!("{first}\n\n[... 13 bytes omitted ...]\n\n{last}"),
        );
    }

    #[tokio::test]
    async fn drops_a_byte_order_mark_only_at_the_start_of_the_whole_output() {
        let lines = "x\n".repeat(3000);
        let output = cat(format!("\u{feff}a\u{feff}\n{lines}")).await;
        assert_text(&output.output, &format!("a\u{feff}\n{lines}"));
    }

    #[tokio::test]
    async fn drops_a_byte_order_mark_at_the_start_of_the_first_end_and_keeps_one_in_the_last() {
        let rest = "a".repeat(MIB / 2 - 3);
        let output = cat(format!("\u{feff}{rest}bb\u{feff}{rest}")).await;
        assert_text(
            &output.output,
            &format!("{rest}\n\n[... 2 bytes omitted ...]\n\n\u{feff}{rest}"),
        );
    }

    #[tokio::test]
    async fn sanitizes_it_like_the_retained_output() {
        let lines = "x\n".repeat(3000);
        let output = cat(format!("\x1b[31mred\x1b[0m\r\n{lines}")).await;
        assert_text(&output.output, &format!("red\n{lines}"));
    }

    #[tokio::test]
    async fn keeps_the_retained_tail_when_a_wrapper_transforms_the_output_whose_file_holds_the_text_before_it()
     {
        let bash = create_bash_tool(None);
        let execute = bash.execute.clone();
        let redacting = define_tool(ToolRegistration {
            execute: Arc::new(move |args, api, context| {
                execute(args, Arc::new(Redacting(api)), context)
            }),
            ..bash
        });
        let output = cat_with("secret\n".repeat(3000), redacting).await;
        assert!(output.truncated);
        assert_text(&output.output, &"[redacted]\n".repeat(2000));
    }

    #[tokio::test]
    async fn keeps_the_retained_tail_when_the_full_outputs_file_cannot_be_read() {
        let command = "i=1; while [ $i -le 3000 ]; do echo $i; i=$((i + 1)); done; exit 7";
        let result = Shell::new(Reads::Unopenable)
            .nested(create_bash_tool(None), command)
            .await;
        assert!(result.is_error);
        let output = output_of(&result);
        assert!(output.truncated);
        assert_eq!(output.exit_code, 7);
        assert!(output.output.starts_with("1001\n"));
    }

    #[tokio::test]
    async fn keeps_the_retained_tail_when_the_file_was_cut_while_it_was_read() {
        let shell = Shell::new(Reads::CutAfterItsSizeWasRead);
        shell.write("x\n".repeat(3000));
        let result = shell.nested(create_bash_tool(None), "cat file").await;
        assert_eq!(shell.opened(), 1);
        let output = output_of(&result);
        assert_text(&output.output, &"x\n".repeat(2000));
        assert!(output.truncated);
    }

    #[tokio::test]
    async fn hands_after_tool_no_success_when_an_abort_cut_off_the_read() {
        let reading = Arc::new(tokio::sync::Notify::new());
        let shell = Shell::new(Reads::UntilAborted(reading.clone()));
        shell.write("x\n".repeat(3000));
        let registry = &shell.setup.registry;
        add_tool(registry, create_bash_tool(None), None);
        let errors: Arc<Mutex<Vec<Option<bool>>>> = Arc::default();
        let seen = errors.clone();
        add_hooks(
            registry,
            &TOOL_TASK,
            ToolHooks {
                before_tool: None,
                after_tool: Some(Arc::new(move |call, result, _api, _context| {
                    if call.call.name == "bash" {
                        seen.lock().push(result.is_error);
                    }
                    async { Ok(None) }.boxed()
                })),
            },
            None,
        );
        add_tool(registry, probe("cat file", Arc::default()), None);
        let opened = shell.open("probe", json!({})).await;
        let aborted = async {
            tokio::time::timeout(TEST_TIMEOUT, reading.notified())
                .await
                .expect("the file is opened");
            tokio::time::timeout(TEST_TIMEOUT, opened.root.abort(&context(), None))
                .await
                .expect("the abort ends")
                .unwrap();
        };
        tokio::join!(submit_and_wait(&opened), aborted);
        opened.harness.close(&context()).await.unwrap();
        let errors = errors.lock();
        assert!(!errors.is_empty());
        assert!(
            errors.iter().all(|is_error| *is_error == Some(true)),
            "{errors:?}"
        );
    }

    #[tokio::test]
    async fn reads_the_file_for_a_programs_call() {
        let shell = Shell::new(Reads::Whole);
        shell.write("x\n".repeat(3000));
        shell.nested(create_bash_tool(None), "cat file").await;
        assert_eq!(shell.opened(), 1);
    }

    #[tokio::test]
    async fn does_not_read_the_file_for_the_models_call() {
        let shell = Shell::new(Reads::Whole);
        shell.write("x\n".repeat(3000));
        add_tool(&shell.setup.registry, create_bash_tool(None), None);
        let opened = shell.open("bash", json!({ "command": "cat file" })).await;
        submit_and_wait(&opened).await;
        let entries = all_entries(opened.root.as_ref(), None).await.unwrap();
        opened.harness.close(&context()).await.unwrap();
        let entry = entries
            .iter()
            .find(|entry| TOOL_RESULT_ENTRY.is(Some(entry)))
            .expect("a tool result entry");
        let model = serde_json::to_string(&entry.model).unwrap();
        assert!(model.contains("Full output: "));
        assert_eq!(shell.opened(), 0);
    }

    #[tokio::test]
    async fn does_not_read_the_file_when_the_retained_output_is_whole() {
        let shell = Shell::new(Reads::Whole);
        shell.write("small");
        let result = shell.nested(create_bash_tool(None), "cat file").await;
        assert_eq!(output_of(&result).output, "small");
        assert_eq!(shell.opened(), 0);
    }

    /// `api` with "secret" redacted from the text output, and so without a window.
    struct Redacting(Arc<dyn ToolExecutionApi>);

    impl DocumentReader for Redacting {
        fn snapshot(
            &self,
            token: &AnyDocToken,
            args: DocArgs,
            context: &Context,
        ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
            self.0.snapshot(token, args, context)
        }
        fn snapshot_as_of(
            &self,
            token: &AnyDocToken,
            args: DocArgs,
            at: EntryId,
            context: &Context,
        ) -> BoxFuture<'static, Result<Option<JsonObject>, AbortReason>> {
            self.0.snapshot_as_of(token, args, at, context)
        }
    }

    impl DocumentObserver for Redacting {
        fn watch_doc(
            &self,
            token: &AnyDocToken,
            args: DocArgs,
            context: &Context,
        ) -> BoxFuture<'static, Result<Option<DocumentWatch>, AbortReason>> {
            self.0.watch_doc(token, args, context)
        }
    }

    impl ParkCarrier for Redacting {
        fn base_parks(&self) -> Option<BaseParks> {
            self.0.base_parks()
        }
    }

    impl ToolExecutionApi for Redacting {
        fn output(
            &self,
            chunk: OutputChunk<'_>,
            skipped: Option<ShellOutputSkip>,
        ) -> Result<(), AbortReason> {
            let OutputChunk::Text(text) = chunk else {
                panic!("bash reports text")
            };
            let text = text.replace("secret", "[redacted]");
            self.0.output(OutputChunk::Text(&text), skipped)
        }
        fn output_window(&self) -> Option<ShellOutputWindow> {
            None
        }
        fn task_id(&self) -> TaskId {
            self.0.task_id()
        }
        fn conversation_id(&self) -> ConversationId {
            self.0.conversation_id()
        }
        fn call_id(&self) -> &str {
            self.0.call_id()
        }
        fn caller(&self) -> ToolCaller {
            self.0.caller()
        }
        fn wake(&self) -> Option<WakeReason> {
            self.0.wake()
        }
        fn checkpoint(&self) -> Option<JsonValue> {
            self.0.checkpoint()
        }
        fn registry(&self) -> Arc<dyn RegistrySnapshot> {
            self.0.registry()
        }
        fn agent<'a>(&'a self, context: &'a Context) -> BoxFuture<'a, Result<Agent, AbortReason>> {
            self.0.agent(context)
        }
        fn models(&self) -> Arc<dyn Models> {
            self.0.models()
        }
        fn env(&self) -> Option<Arc<dyn pi_durable_rs::env::ExecutionEnv>> {
            self.0.env()
        }
        fn now(&self) -> Result<f64, AbortReason> {
            self.0.now()
        }
        fn retained_output(&self) -> Result<RetainedOutput, AbortReason> {
            self.0.retained_output()
        }
        fn diagnostic(&self, diagnostic: ToolDiagnostic) -> Result<(), AbortReason> {
            self.0.diagnostic(diagnostic)
        }
        fn details<'a>(
            &'a self,
            value: JsonValue,
            context: &'a Context,
        ) -> BoxFuture<'a, Result<(), AbortReason>> {
            self.0.details(value, context)
        }
        fn commit(
            &self,
            change: CommitChangeFn<'static, CommitValue>,
            context: &Context,
            options: Option<CommitOptions>,
        ) -> BoxFuture<'static, Result<CommitValue, AbortReason>> {
            self.0.commit(change, context, options)
        }
        fn memo<'a>(
            &'a self,
            name: &'a str,
            context: &'a Context,
        ) -> BoxFuture<'a, Result<Option<JsonValue>, AbortReason>> {
            self.0.memo(name, context)
        }
        fn memo_or<'a>(
            &'a self,
            name: &'a str,
            candidate: JsonValue,
            context: &'a Context,
        ) -> BoxFuture<'a, Result<JsonValue, AbortReason>> {
            self.0.memo_or(name, candidate, context)
        }
        fn read_signal<'a>(
            &'a self,
            token: &'a SignalToken,
            key: &'a str,
            context: &'a Context,
        ) -> BoxFuture<'a, Result<Option<SignalState>, AbortReason>> {
            self.0.read_signal(token, key, context)
        }
        fn create_task<'a>(
            &'a self,
            task: &'a dyn CreatableTask,
            input: JsonValue,
            options: ToolTaskOptions,
            context: &'a Context,
        ) -> BoxFuture<'a, Result<TaskId, AbortReason>> {
            self.0.create_task(task, input, options, context)
        }
        fn get_task<'a>(
            &'a self,
            id: TaskId,
            context: &'a Context,
        ) -> BoxFuture<'a, Result<Option<TaskRecord>, AbortReason>> {
            self.0.get_task(id, context)
        }
        fn wait_for_task<'a>(
            &'a self,
            id: TaskId,
            context: &'a Context,
        ) -> BoxFuture<'a, Result<SettledTask, AbortReason>> {
            self.0.wait_for_task(id, context)
        }
        fn conversation<'a>(
            &'a self,
            id: ConversationId,
            context: &'a Context,
        ) -> BoxFuture<'a, Result<Option<Arc<dyn ConversationHandle>>, AbortReason>> {
            self.0.conversation(id, context)
        }
        fn execute_tool<'a>(
            &'a self,
            name: &'a str,
            args: JsonValue,
            context: &'a Context,
            options: Option<NestedCallOptions>,
        ) -> BoxFuture<'a, Result<NestedToolExecutionResult, AbortReason>> {
            self.0.execute_tool(name, args, context, options)
        }
        fn execute_tool_started<'a>(
            &'a self,
            name: &'a str,
            args: JsonValue,
            context: &'a Context,
            options: Option<NestedCallOptions>,
        ) -> BoxFuture<'a, Result<Arc<dyn NestedToolCall>, AbortReason>> {
            self.0.execute_tool_started(name, args, context, options)
        }
    }
}
