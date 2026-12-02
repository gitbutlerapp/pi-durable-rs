//! Port of packages/durable/test/harness-structured-output.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Tool results are read from JSON literals in upstream's shape; nested results are compared as their JSON, so
//!   `not.toHaveProperty("structuredOutput")` checks that the member is absent.
//! - The temporary directory is a `tempfile` directory, removed when the test ends (upstream's `finally`).

mod structured_output {
    use std::sync::Arc;

    use futures::FutureExt;
    use parking_lot::Mutex;
    use pi_ai::providers::faux::{
        FauxAssistantMessageOptions, FauxResponseStep, FauxToolCallOptions,
        RegisterFauxProviderOptions, faux_assistant_message, faux_text, faux_tool_call,
    };
    use pi_ai::types::{AssistantMessage, Message, StopReason, ToolResultMessage};
    use pi_durable::entries::TOOL_RESULT_ENTRY;
    use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions};
    use pi_durable::harness::define::define_tool;
    use pi_durable::harness::tool::{NESTED_CALL_DOC, TOOL_TASK};
    use pi_durable::harness::types::{
        NestedToolExecutionResult, ToolExecutionResult, ToolHooks, ToolOutputLimits,
        ToolRegistration, ToolReturn,
    };
    use pi_durable::storage::memory::MemoryStorage;
    use pi_durable::tools::bash::create_bash_tool;
    use pi_durable::types::{
        CommitChange, CommitObserver, CommitPublication, DocumentCommitChange, Storage,
    };
    use pi_js::AbortReason;
    use pi_schema::builders::{Property, nul, num, obj};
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
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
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

    fn input(content: &str) -> pi_durable::harness::types::SubmissionDraft {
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

    async fn submit_and_wait(root: &dyn pi_durable::harness::types::Conversation) {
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
        serde_json::from_str(&pi_js::stringify(value)).unwrap()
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
            _context: &chord::context::Context,
        ) -> pi_durable::types::ObserverAdvance {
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

        fn end(&self, _end: chord::watch::WatchEnd) -> Result<(), AbortReason> {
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
                !pi_js::stringify(&serde_json::to_value(&stored.content).unwrap())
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
    async fn gives_callers_of_bash_its_retained_output_and_exit_code_also_for_a_nonzero_exit() {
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
