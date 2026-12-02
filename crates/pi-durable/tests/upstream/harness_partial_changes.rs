//! Port of packages/durable/test/harness-partial-changes.test.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `setup()` returns a [`Stream`] whose methods are upstream's closures. `copyJson(partial)` is a clone of the
//!   partial message, which `take()` may change without touching the provider's partial.
//! - `pieces()` keeps a surrogate pair in one piece where `slice()` would cut it (PORTING.md, lone surrogates).
//! - `committed()` returns the committed text and arguments as JSON, without the members that are `undefined`.

// #9265: partial commits reassigned the growing strings of a streamed answer, and Chord compared each one whole.

mod partialchanges {
    use chord::delta::{Json, Tracker, track};
    use pi_ai::types::{
        AssistantContent, AssistantMessage, AssistantMessageEvent, ToolCallArguments,
    };
    use pi_ai::utils::streaming_json::ToolCallArgumentsStream;
    use pi_durable::harness::partial_changes::PartialChanges;
    use serde_json::{Value as JsonValue, json};

    /// A response streaming one text block (started empty) and then one tool call, as a provider produces it: the
    /// partial message it mutates and the events it emits. Partial commits go into a tracked document, as Durable's
    /// generation does.
    struct Stream {
        partial: AssistantMessage,
        tracker: Tracker,
        changes: PartialChanges,
        args: ToolCallArgumentsStream,
        ops: Vec<Vec<JsonValue>>,
    }

    fn setup() -> Stream {
        let partial: AssistantMessage = serde_json::from_value(json!({
            "role": "assistant",
            "content": [{ "type": "text", "text": "" }],
            "api": "test",
            "provider": "test",
            "model": "test",
            "usage": {
                "input": 0,
                "output": 0,
                "cacheRead": 0,
                "cacheWrite": 0,
                "totalTokens": 0,
                "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
            },
            "stopReason": "pending",
            "timestamp": 0,
        }))
        .unwrap();
        Stream {
            partial,
            tracker: track(Json::from(json!({ "generation": { "attempt": 1 } }))),
            changes: PartialChanges::new(),
            args: ToolCallArgumentsStream::new(),
            ops: Vec::new(),
        }
    }

    fn tool_call(arguments: JsonValue) -> AssistantContent {
        serde_json::from_value(
            json!({ "type": "toolCall", "id": "c1", "name": "write", "arguments": arguments }),
        )
        .unwrap()
    }

    impl Stream {
        fn emit(&mut self, event: AssistantMessageEvent) {
            self.changes.observe(&event);
        }

        fn text_block(&mut self) -> &mut pi_ai::types::TextContent {
            match &mut self.partial.content[0] {
                AssistantContent::Text(text) => text,
                _ => unreachable!("the first block is text"),
            }
        }

        fn text(&mut self, delta: &str) {
            self.text_block().text.push_str(delta);
            let partial = self.partial.clone();
            self.emit(AssistantMessageEvent::TextDelta {
                content_index: 0,
                delta: delta.to_owned(),
                partial,
            });
        }

        fn argument(&mut self, delta: &str) {
            if self.partial.content.get(1).is_none() {
                self.partial.content.push(tool_call(json!({})));
                let partial = self.partial.clone();
                self.emit(AssistantMessageEvent::ToolcallStart {
                    content_index: 1,
                    partial,
                });
            }
            let arguments = ToolCallArguments::from(self.args.append(delta));
            match &mut self.partial.content[1] {
                AssistantContent::ToolCall(call) => call.arguments = arguments,
                _ => unreachable!("the second block is a tool call"),
            }
            let partial = self.partial.clone();
            self.emit(AssistantMessageEvent::ToolcallDelta {
                content_index: 1,
                delta: delta.to_owned(),
                partial,
            });
        }

        /// The provider ends both blocks.
        fn end_blocks(&mut self) {
            let content = self.text_block().text.to_string();
            let partial = self.partial.clone();
            self.emit(AssistantMessageEvent::TextEnd {
                content_index: 0,
                content,
                partial: partial.clone(),
            });
            let AssistantContent::ToolCall(call) = &self.partial.content[1] else {
                unreachable!("the second block is a tool call");
            };
            let tool_call = call.clone();
            self.emit(AssistantMessageEvent::ToolcallEnd {
                content_index: 1,
                tool_call,
                partial,
            });
        }

        /// One partial commit, as the generation's throttle makes it; `fail` aborts it like a rejected commit.
        fn commit(&mut self, fail: bool) {
            // As the generation copies it.
            let mut message = self.partial.clone();
            let taken = self.changes.take(&mut message);
            let mut change = self.tracker.begin_change();
            let generation = change.state().unwrap().at("generation").unwrap();
            self.changes
                .commit(&generation, &mut message, &taken)
                .unwrap();
            if fail {
                change.abort();
                self.changes.restore(taken);
                return;
            }
            let prepared = change.prepare().unwrap();
            self.ops.push(
                prepared
                    .ops()
                    .iter()
                    .map(|op| op.to_json().to_value())
                    .collect(),
            );
            self.tracker.adopt(&prepared).unwrap();
        }

        fn committed(&self) -> JsonValue {
            let value = self.tracker.value().to_value();
            let content = &value["generation"]["message"]["content"];
            let mut committed = serde_json::Map::new();
            if let Some(text) = content[0].get("text") {
                committed.insert("text".to_owned(), text.clone());
            }
            if let Some(arguments) = content[1].get("arguments") {
                committed.insert("arguments".to_owned(), arguments.clone());
            }
            JsonValue::Object(committed)
        }

        fn committed_arguments(&self) -> JsonValue {
            self.committed()["arguments"].clone()
        }
    }

    /// `text` in pieces of `size` UTF-16 code units, as `slice()` cuts it, except that a piece never ends between the
    /// two halves of a surrogate pair: a Rust string cannot hold a lone surrogate, so that piece takes the whole pair.
    fn pieces(text: &str, size: usize) -> Vec<String> {
        let mut result = Vec::new();
        let mut piece = String::new();
        let mut units = 0;
        for char in text.chars() {
            piece.push(char);
            units += char.len_utf16();
            if units >= size {
                result.push(std::mem::take(&mut piece));
                units = 0;
            }
        }
        if !piece.is_empty() {
            result.push(piece);
        }
        result
    }

    fn arguments() -> JsonValue {
        json!({
            "path": "src/a.ts",
            "n": 1234,
            "ok": true,
            "content": "line \"one\"\n\tline \\ two é 😀\n",
            "edits": [
                { "oldText": "a", "newText": "b\nc" },
                { "oldText": "", "newText": "x".repeat(50) },
            ],
            "nested": { "deep": { "list": [1, [2, "three"], { "four": null }] } },
        })
    }

    #[test]
    fn commits_tool_call_arguments_equal_to_the_final_parse_at_every_piece_size_and_commit_rhythm()
    {
        let text = pi_js::stringify(&arguments());
        for size in [1, 2, 3, 5, 7, 16] {
            for every in [1, 3, 10] {
                let mut stream = setup();
                for (index, piece) in pieces(&text, size).iter().enumerate() {
                    stream.argument(piece);
                    if index % every == every - 1 {
                        stream.commit(false);
                    }
                }
                stream.commit(false);
                assert_eq!(
                    stream.committed_arguments(),
                    arguments(),
                    "size {size}, every {every}"
                );
            }
        }
    }

    #[test]
    fn handles_a_number_ending_and_a_string_starting_in_one_piece_and_escapes_split_across_pieces()
    {
        let mut stream = setup();
        for piece in [
            "{\"n\":1",
            "2,\"s\":\"a",
            "b\\",
            "u00e9\\\"",
            "q\\u",
            "00",
            "41",
            "\",\"t\":tr",
            "ue,",
            "\"u\":\"\\ud83d",
            "\\ude00\"}",
        ] {
            stream.argument(piece);
            stream.commit(false);
        }
        assert_eq!(
            stream.committed_arguments(),
            json!({ "n": 12, "s": "abé\"qA", "t": true, "u": "😀" })
        );
    }

    #[test]
    fn appends_growing_argument_and_text_strings_instead_of_reassigning_them() {
        let mut stream = setup();
        stream.text("Hello");
        stream.argument("{\"path\":\"a.ts\",\"content\":\"x");
        stream.commit(false);
        for _ in 0..20 {
            stream.text(" more");
            stream.argument("yz");
            stream.commit(false);
        }
        for ops in &stream.ops[1..] {
            assert_eq!(
                *ops,
                vec![
                    json!([
                        "a",
                        ["generation", "message", "content", 0, "text"],
                        " more"
                    ]),
                    json!([
                        "a",
                        [
                            "generation",
                            "message",
                            "content",
                            1,
                            "arguments",
                            "content"
                        ],
                        "yz"
                    ]),
                ]
            );
        }
        assert_eq!(
            stream.committed(),
            json!({
                "text": format!("Hello{}", " more".repeat(20)),
                "arguments": { "path": "a.ts", "content": format!("x{}", "yz".repeat(20)) },
            })
        );
    }

    #[test]
    fn applies_the_changes_of_a_failed_commit_in_the_next_one() {
        let mut stream = setup();
        stream.argument("{\"a\":\"x");
        stream.commit(false);
        stream.argument("y\",\"b\":[1");
        stream.commit(true);
        stream.argument(",2],\"c\":\"z\"}");
        stream.commit(false);
        assert_eq!(
            stream.committed_arguments(),
            json!({ "a": "xy", "b": [1, 2], "c": "z" })
        );
    }

    #[test]
    fn re_applies_a_failed_commit_s_changes_even_when_it_would_have_added_the_call() {
        let mut stream = setup();
        stream.commit(false);
        stream.argument("{\"a\":\"x");
        stream.commit(true);
        stream.argument("y\"");
        stream.commit(false);
        assert_eq!(stream.committed_arguments(), json!({ "a": "xy" }));
    }

    #[test]
    fn falls_back_to_the_snapshot_when_the_committed_message_lost_a_call_whose_changes_were_committed()
     {
        let mut stream = setup();
        stream.argument("{\"a\":\"x");
        stream.commit(false);
        // Another writer resets the generation's partial.
        let mut change = stream.tracker.begin_change();
        change
            .state()
            .unwrap()
            .set("generation", Json::from(json!({ "attempt": 1 })))
            .unwrap();
        let prepared = change.prepare().unwrap();
        stream.tracker.adopt(&prepared).unwrap();
        stream.argument("y\"");
        stream.commit(false);
        assert_eq!(stream.committed_arguments(), json!({ "a": "xy" }));
        stream.argument(",\"b\":2}");
        stream.commit(false);
        assert_eq!(stream.committed_arguments(), json!({ "a": "xy", "b": 2 }));
    }

    #[test]
    fn commits_the_final_arguments_after_the_call_ends_and_drops_text_appends_when_a_block_ends() {
        let mut stream = setup();
        stream.text("draft");
        stream.argument("{\"a\":\"x");
        stream.commit(false);
        // Providers may replace a block's text and arguments as it ends; the last commit assigns what they ended
        // with.
        stream.text(" more");
        stream.text_block().text = "replaced".into();
        stream.partial.content[1] = tool_call(json!({ "a": "final" }));
        stream.end_blocks();
        stream.commit(false);
        assert_eq!(
            stream.committed(),
            json!({ "text": "replaced", "arguments": { "a": "final" } })
        );
    }
}
