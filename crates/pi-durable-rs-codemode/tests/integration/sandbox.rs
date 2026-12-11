//! The behavior tests run on the worker backend, in `worker_backend`.
//!
//! The "worker host" tests pass `CodemodeSandboxOptions::worker_url`, the function a worker thread runs:
//! `default_worker_url()` is the real worker, and `raw_worker()` stands in for it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_durable_rs_codemode::runtime::host::default_worker_url;
use pi_durable_rs_codemode::types::{
    CodemodeSandboxBaseOptions, CodemodeSandboxOptions, CodemodeToolError, CodemodeWasmPromise,
    CodemodeWorkerMain, CodemodeWorkerUrl,
};
use pi_durable_rs_codemode::{
    CodemodeExecuteOptions, CodemodeOutputItem, CodemodeResult, CodemodeSandbox,
    CodemodeSandboxError, CodemodeTool, MAX_OUTPUT_CHARS, MAX_OUTPUT_ITEMS,
};
use pi_durable_rs_js::abort::AbortReason;
use pi_durable_rs_js::{AbortController, AbortSignal};
use regex::Regex;
use serde_json::{Value, json};

use crate::worker_lifetime::Called;

/// Every test of a backend gets its own sandbox, closed when the test ends (`afterEach`).
fn new_sandbox(
    options: CodemodeSandboxBaseOptions,
) -> Result<CodemodeSandbox, CodemodeSandboxError> {
    CodemodeSandbox::new(CodemodeSandboxOptions {
        base: options,
        ..Default::default()
    })
}

fn create_sandbox(tools: Vec<CodemodeTool>) -> CodemodeSandbox {
    create_sandbox_with_timeout(tools, 10_000.0)
}

fn create_sandbox_with_timeout(tools: Vec<CodemodeTool>, timeout_ms: f64) -> CodemodeSandbox {
    new_sandbox(CodemodeSandboxBaseOptions {
        tools: Some(tools),
        timeout_ms: Some(timeout_ms),
        ..Default::default()
    })
    .unwrap()
}

/// A tool whose `execute` runs `f` on the arguments.
fn tool(
    name: &str,
    f: impl Fn(Option<Value>) -> Result<Option<Value>, CodemodeToolError> + Send + Sync + 'static,
) -> CodemodeTool {
    let f = Arc::new(f);
    CodemodeTool::new(
        name,
        Arc::new(move |args, _| {
            let f = Arc::clone(&f);
            Box::pin(async move { f(args) })
        }),
    )
}

fn echo() -> CodemodeTool {
    tool("echo", Ok)
}

// Base64 of the leading bytes of each format. image() only inspects the signature.
const PNG: &str = "iVBORw0KGgo=";
const JPEG: &str = "/9j/4A==";
const GIF: &str = "R0lGODlh";
const WEBP: &str = "UklGRgAAAABXRUJQ";

async fn execute(sandbox: &CodemodeSandbox, code: &str) -> CodemodeResult {
    sandbox.execute(code, Default::default()).await.unwrap()
}

async fn execute_with(
    sandbox: &CodemodeSandbox,
    code: &str,
    options: CodemodeExecuteOptions,
) -> CodemodeResult {
    sandbox.execute(code, options).await.unwrap()
}

fn with_timeout(timeout_ms: f64) -> CodemodeExecuteOptions {
    CodemodeExecuteOptions {
        timeout_ms: Some(timeout_ms),
        ..Default::default()
    }
}

fn with_store(store: Value) -> CodemodeExecuteOptions {
    let Value::Object(store) = store else {
        panic!("a store is an object");
    };
    CodemodeExecuteOptions {
        store: Some(store),
        ..Default::default()
    }
}

fn to_value(result: &CodemodeResult) -> Value {
    serde_json::to_value(result).unwrap()
}

/// `toMatchObject`: objects match on the expected keys, arrays element by element.
fn matches(actual: &Value, expected: &Value) -> bool {
    match (actual, expected) {
        (Value::Object(actual), Value::Object(expected)) => expected
            .iter()
            .all(|(key, value)| actual.get(key).is_some_and(|actual| matches(actual, value))),
        (Value::Array(actual), Value::Array(expected)) => {
            actual.len() == expected.len()
                && actual
                    .iter()
                    .zip(expected)
                    .all(|(actual, expected)| matches(actual, expected))
        }
        _ => actual == expected,
    }
}

#[track_caller]
fn assert_match(result: &CodemodeResult, expected: Value) {
    let actual = to_value(result);
    assert!(
        matches(&actual, &expected),
        "expected {actual:#} to match {expected:#}"
    );
}

/// `result.ok ? result.value : undefined`, with `undefined` as `None`.
fn value(result: &CodemodeResult) -> Option<Value> {
    match result {
        CodemodeResult::Ok(result) => result.value.clone(),
        CodemodeResult::Err(result) => panic!("expected success, got {:?}", result.error),
    }
}

fn error(result: &CodemodeResult) -> &pi_durable_rs_codemode::CodemodeError {
    match result {
        CodemodeResult::Ok(result) => panic!("expected failure, got {:?}", result.value),
        CodemodeResult::Err(result) => &result.error,
    }
}

fn text(text: &str) -> CodemodeOutputItem {
    CodemodeOutputItem::Text {
        text: text.to_owned(),
        console: None,
    }
}

fn image(data: &str, mime_type: &str) -> CodemodeOutputItem {
    CodemodeOutputItem::Image {
        data: data.to_owned(),
        mime_type: mime_type.to_owned(),
    }
}

#[track_caller]
fn assert_regex(text: &str, pattern: &str) {
    assert!(
        Regex::new(pattern).unwrap().is_match(text),
        "{text:?} does not match /{pattern}/"
    );
}

#[derive(Debug)]
struct Reason(&'static str);

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for Reason {}

mod embedded_sources {
    use pi_durable_rs_codemode::runtime::host::{EvalFlags, QuickJS, QuickJSOptions};
    use pi_durable_rs_codemode::runtime::prelude_source::PRELUDE_SOURCE;
    use pi_durable_rs_codemode::runtime::worker::run_on_execution_thread;

    /// QuickJS compiles the prelude without running it.
    #[test]
    fn parse_as_javascript() {
        run_on_execution_thread(|| {
            let mut qjs = QuickJS::create(QuickJSOptions::new(
                pi_durable_rs_codemode::load_quickjs_wasm(None).unwrap(),
            ))
            .unwrap();
            let mut vm = qjs.vm();
            vm.eval_code(PRELUDE_SOURCE, "prelude.js", EvalFlags::COMPILE_ONLY)
                .unwrap();
        });
    }
}

mod worker_backend {
    mod script_execution {
        use super::super::*;

        #[tokio::test]
        async fn returns_the_script_s_return_value_after_a_json_round_trip() {
            let sandbox = create_sandbox(vec![]);
            assert_match(
                &execute(&sandbox, "return { a: 1, b: [true, 'x'] }").await,
                json!({ "ok": true, "value": { "a": 1, "b": [true, "x"] }, "output": [], "calls": [] }),
            );
            assert_match(
                &execute(&sandbox, "return 'plain'").await,
                json!({ "ok": true, "value": "plain" }),
            );
            let empty = execute(&sandbox, "").await;
            assert!(empty.ok());
            assert_eq!(value(&empty), None);
        }

        #[tokio::test]
        async fn supports_top_level_await() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                "const x = await Promise.resolve(41); return x + 1",
            )
            .await;
            assert_match(&result, json!({ "ok": true, "value": 42 }));
        }

        async fn allows_a_local_declaration(declaration: &str, name: &str) {
            let sandbox = create_sandbox(vec![echo()]);
            let result = execute(
                &sandbox,
                &format!(
                    r#"
				{declaration} {name} = await globalThis.tools.echo("local");
				text({name});
				globalThis.console.log("global");
				return await globalThis.tools.echo("global");
			"#
                ),
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "value": "global",
                    "output": [
                        { "type": "text", "text": "local" },
                        { "type": "text", "text": "global", "console": true },
                    ],
                    "calls": [
                        { "name": "echo", "status": "ok" },
                        { "name": "echo", "status": "ok" },
                    ],
                }),
            );
        }

        #[tokio::test]
        async fn allows_a_local_const_tools_declaration() {
            allows_a_local_declaration("const", "tools").await;
        }

        #[tokio::test]
        async fn allows_a_local_let_tools_declaration() {
            allows_a_local_declaration("let", "tools").await;
        }

        #[tokio::test]
        async fn allows_a_local_const_console_declaration() {
            allows_a_local_declaration("const", "console").await;
        }

        #[tokio::test]
        async fn allows_a_local_let_console_declaration() {
            allows_a_local_declaration("let", "console").await;
        }

        #[tokio::test]
        async fn collects_text_image_and_console_output_in_order() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                &format!(
                    r#"
				console.log("hello", 1, {{ a: 1 }});
				text({{ json: true }});
				text(undefined);
				text(7);
				image("data:image/png;base64,{PNG}");
				image({{ image_url: "data:image/jpeg;base64,{JPEG}" }});
				image({{ type: "image", data: "{GIF}", mimeType: "image/gif" }});
				image("data:image/png;base64,{WEBP}");
				image({{ type: "image", data: "{PNG}" }});
				console.error(new Error("bad"));
				return null;
			"#
                ),
            )
            .await;
            assert!(result.ok());
            let output = result.output();
            assert_eq!(
                output[..output.len() - 1],
                [
                    CodemodeOutputItem::Text {
                        text: r#"hello 1 {"a":1}"#.to_owned(),
                        console: Some(pi_durable_rs_codemode::types::True),
                    },
                    text(r#"{"json":true}"#),
                    text("undefined"),
                    text("7"),
                    image(PNG, "image/png"),
                    image(JPEG, "image/jpeg"),
                    image(GIF, "image/gif"),
                    // The MIME type comes from the data, not from the declared type.
                    image(WEBP, "image/webp"),
                    image(PNG, "image/png"),
                ]
            );
            let CodemodeOutputItem::Text { text, console } = output.last().unwrap() else {
                panic!("expected a text item");
            };
            assert_regex(text, "^Error: bad");
            assert_eq!(*console, Some(pi_durable_rs_codemode::types::True));
        }

        // #11901
        #[tokio::test]
        async fn prints_non_finite_numbers_in_console_output_and_thrown_values_like_text() {
            let sandbox = create_sandbox(vec![]);
            let logged = execute(
                &sandbox,
                r#"console.log("avg", 0 / 0, 1 / 0, -1 / 0, { a: 1 }); text(0 / 0);"#,
            )
            .await;
            assert_eq!(
                serde_json::to_value(logged.output()).unwrap(),
                json!([
                    { "type": "text", "text": r#"avg NaN Infinity -Infinity {"a":1}"#, "console": true },
                    { "type": "text", "text": "NaN" },
                ])
            );
            let thrown = execute(&sandbox, "throw NaN").await;
            assert_match(
                &thrown,
                json!({ "ok": false, "error": { "kind": "script", "message": "NaN" } }),
            );
        }

        #[tokio::test]
        async fn rejects_invalid_text_and_image_arguments() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                r#"
				const errors = [];
				const circular = {};
				circular.self = circular;
				for (const run of [
					() => text(circular),
					() => image(""),
					() => image("https://example.com/a.png"),
					() => image("data:image/png,raw"),
					() => image({ type: "text", text: "x" }),
					() => image({ type: "image", data: "" }),
					() => image(42),
					() => image("data:image/png;base64,AAAA!"),
					() => image("data:image/png;base64,AAAAA"),
					() => image("data:image/png;base64,AA=A"),
					() => image("data:image/png;base64,"),
					() => image("data:image/png;base64,AAAA\n[Output truncated]"),
					() => image({ type: "image", data: "AAAA!", mimeType: "image/png" }),
					() => image("data:image/png;base64,AAAA"),
					() => image("data:image/png;base64,QUJD"),
					() => image("data:image/jpeg;base64,/9j/9w=="),
				]) {
					try { run(); errors.push("no error"); } catch (error) { errors.push(error.name + ": " + error.message); }
				}
				return errors;
			"#,
            )
            .await;
            assert!(result.ok());
            assert_eq!(result.output(), []);
            let errors: Vec<String> = serde_json::from_value(value(&result).unwrap()).unwrap();
            assert_regex(&errors[0], "^TypeError: .*circular");
            let mut expected = vec![
                r#"TypeError: image expects a non-empty image URL string, an object with image_url, or an image block { type: "image", data, mimeType }"#.to_owned(),
                "TypeError: remote image URLs are not supported in tool outputs. Pass a base64 data URI instead".to_owned(),
                "TypeError: invalid image output. Pass a base64 data URI instead".to_owned(),
                r#"TypeError: image only accepts image blocks, got "text""#.to_owned(),
                "TypeError: image expected image block data".to_owned(),
                r#"TypeError: image expects a non-empty image URL string, an object with image_url, or an image block { type: "image", data, mimeType }"#.to_owned(),
            ];
            expected.extend(std::iter::repeat_n(
                "TypeError: invalid image output. The image data is not valid base64 (truncated or corrupted?)"
                    .to_owned(),
                6,
            ));
            expected.extend(std::iter::repeat_n(
                "TypeError: invalid image output. The image data is not a PNG, JPEG, GIF, or WebP image"
                    .to_owned(),
                3,
            ));
            assert_eq!(errors[1..], expected);
        }

        // https://github.com/earendil-works/pi/issues/10215
        #[tokio::test]
        async fn accepts_wrapped_and_large_base64_image_data() {
            let sandbox = create_sandbox(vec![]);
            let large = format!("iVBORw0KGgoA{}", "QUJD".repeat(256 * 1024));
            let result = execute(
                &sandbox,
                &format!(
                    r#"
				image("data:image/png;base64,iVBORw0K\r\nGgo=\n");
				image("data:image/png;base64,{large}");
			"#
                ),
            )
            .await;
            assert!(result.ok());
            assert_eq!(
                result.output(),
                [image(PNG, "image/png"), image(&large, "image/png")]
            );
        }

        #[tokio::test]
        async fn ends_the_script_successfully_on_exit_keeping_output_and_store_writes() {
            let sandbox = create_sandbox(vec![echo()]);
            let result = execute(
                &sandbox,
                r#"
				text("before");
				store("k", 1);
				await tools.echo(1);
				try { exit(); } catch {}
				text("after");
				return "unreachable";
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "output": [{ "type": "text", "text": "before" }],
                    "storeWrites": { "set": { "k": 1 }, "delete": [] },
                }),
            );
            assert_eq!(value(&result), None);
        }

        #[tokio::test]
        async fn keeps_output_produced_before_a_failure() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(&sandbox, "text(\"partial\");\nthrow new Error(\"boom\")").await;
            assert_match(
                &result,
                json!({ "ok": false, "output": [{ "type": "text", "text": "partial" }] }),
            );
        }

        #[tokio::test]
        async fn reports_syntax_errors_with_the_script_s_line_number() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(&sandbox, "const a = 1;\nconst b = ;\nreturn a").await;
            assert!(!result.ok());
            let error = error(&result);
            assert_eq!(
                error.kind,
                pi_durable_rs_codemode::CodemodeErrorKind::Script
            );
            assert_eq!(error.name.as_deref(), Some("SyntaxError"));
            assert_regex(error.stack.as_deref().unwrap(), r"codemode\.js:2");
        }

        #[tokio::test]
        async fn reports_thrown_errors_with_the_script_s_line_number() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(&sandbox, "const a = 1;\nthrow new TypeError('boom ' + a)").await;
            assert!(!result.ok());
            assert_match(
                &result,
                json!({ "error": { "kind": "script", "name": "TypeError", "message": "boom 1" } }),
            );
            assert_regex(error(&result).stack.as_deref().unwrap(), r"codemode\.js:2");
        }

        #[tokio::test]
        async fn formats_stacks_like_v8_without_prelude_frames() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                "console.log(new Error('inner'));\nthrow new RangeError('outer')",
            )
            .await;
            assert!(!result.ok());
            let stack = error(&result).stack.clone().unwrap();
            assert_regex(&stack, r"^RangeError: outer\n {4}at .*codemode\.js:2");
            assert!(!stack.contains("codemode-prelude.js"));
            let CodemodeOutputItem::Text { text, .. } = &result.output()[0] else {
                panic!("expected a text item");
            };
            assert_regex(text, r"^Error: inner\n {4}at .*codemode\.js:1");
            assert!(
                !serde_json::to_string(result.output())
                    .unwrap()
                    .contains("codemode-prelude.js")
            );
        }

        #[tokio::test]
        async fn reports_non_error_throws() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(&sandbox, "throw { code: 7 }").await;
            assert_match(
                &result,
                json!({ "ok": false, "error": { "kind": "script", "message": r#"{"code":7}"# } }),
            );
        }

        #[tokio::test]
        async fn reports_a_non_serializable_return_value_as_a_script_error() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(&sandbox, "return 10n").await;
            assert_match(
                &result,
                json!({ "ok": false, "error": { "kind": "script", "name": "TypeError" } }),
            );
        }
    }

    mod tools {
        use super::super::*;

        #[tokio::test]
        async fn exposes_tools_as_async_functions_and_records_calls() {
            let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
            let recorded = Arc::clone(&seen);
            let sandbox = create_sandbox(vec![tool("add", move |args| {
                let args = args.unwrap();
                recorded.lock().unwrap().push(args.clone());
                let sum = args["a"].as_f64().unwrap() + args["b"].as_f64().unwrap();
                Ok(Some(json!({ "sum": sum })))
            })]);
            let result = execute(
                &sandbox,
                r#"
				const first = await tools.add({ a: 1, b: 2 });
				const second = await tools.add({ a: first.sum, b: 10 });
				return second.sum;
			"#,
            )
            .await;
            assert_match(&result, json!({ "ok": true, "value": 13 }));
            assert_eq!(
                *seen.lock().unwrap(),
                [json!({ "a": 1, "b": 2 }), json!({ "a": 3, "b": 10 })]
            );
            let calls: Vec<_> = result
                .calls()
                .iter()
                .map(|call| (call.name.as_str(), call.status))
                .collect();
            assert_eq!(
                calls,
                [
                    ("add", pi_durable_rs_codemode::CodemodeCallStatus::Ok),
                    ("add", pi_durable_rs_codemode::CodemodeCallStatus::Ok)
                ]
            );
            assert!(result.calls().iter().all(|call| call.duration_ms >= 0.0));
        }

        #[tokio::test]
        async fn runs_concurrent_calls_and_lists_tool_names() {
            let delay = CodemodeTool::new(
                "delay",
                Arc::new(|args, _| {
                    Box::pin(async move {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        Ok(args)
                    })
                }),
            );
            let sandbox = create_sandbox(vec![echo(), delay]);
            let result = execute(
                &sandbox,
                r#"
				const [a, b, c] = await Promise.all([tools.delay(1), tools.delay(2), tools.echo(3)]);
				return { values: [a, b, c], names: Object.keys(tools) };
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": true, "value": { "values": [1, 2, 3], "names": ["echo", "delay"] } }),
            );
        }

        #[tokio::test]
        async fn exposes_tools_under_normalized_identifiers_and_lists_them_in_all_tools() {
            let described =
                |name: &str, description: Option<&str>, value: &'static str| CodemodeTool {
                    description: description.map(str::to_owned),
                    ..tool(name, move |_| Ok(Some(json!(value))))
                };
            let sandbox = create_sandbox(vec![
                described("my-tool", Some("Dashes"), "dash"),
                described("my_tool", Some("Shadowed"), "underscore"),
                described("mcp__docs__search", None, "mcp"),
            ]);
            let result = execute(
                &sandbox,
                r#"
				try { ALL_TOOLS.push({}); } catch {}
				return {
					all: ALL_TOOLS,
					calls: [await tools.my_tool(), await tools["my-tool"](), await tools.mcp__docs__search()],
				};
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "value": {
                        "all": [
                            { "name": "my_tool", "description": "Dashes" },
                            { "name": "mcp__docs__search", "description": "" },
                        ],
                        "calls": ["dash", "dash", "mcp"],
                    },
                }),
            );
        }

        #[tokio::test]
        async fn passes_undefined_arguments_and_results_through() {
            let sandbox = create_sandbox(vec![tool("noop", Ok)]);
            let result = execute(
                &sandbox,
                "return [await tools.noop(), await tools.noop(null)]",
            )
            .await;
            assert_match(&result, json!({ "ok": true, "value": [null, null] }));
        }

        #[tokio::test]
        async fn turns_tool_errors_into_catchable_errors_in_the_script() {
            let sandbox = create_sandbox(vec![tool("fail", |_| {
                Err(CodemodeToolError::new("tool exploded"))
            })]);
            let result = execute(
                &sandbox,
                r#"
				try {
					await tools.fail();
					return "no error";
				} catch (error) {
					return { isError: error instanceof Error, message: error.message };
				}
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": true, "value": { "isError": true, "message": "tool exploded" } }),
            );
            assert_match(
                &result,
                json!({ "calls": [{ "name": "fail", "status": "error" }] }),
            );
        }

        #[tokio::test]
        async fn rejects_calls_to_unknown_tools() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(&sandbox, "return await tools.missing()").await;
            assert_match(
                &result,
                json!({ "ok": false, "error": { "kind": "script", "name": "TypeError" } }),
            );
        }

        #[tokio::test]
        async fn aborts_unawaited_calls_when_the_script_returns() {
            let aborted = Arc::new(Mutex::new(false));
            let flag = Arc::clone(&aborted);
            let slow = CodemodeTool::new(
                "slow",
                Arc::new(move |_, context| {
                    let flag = Arc::clone(&flag);
                    Box::pin(async move {
                        context.signal.wait().await;
                        *flag.lock().unwrap() = true;
                        Err(CodemodeToolError::new("aborted"))
                    })
                }),
            );
            let sandbox = create_sandbox(vec![slow]);
            let result = execute(&sandbox, "tools.slow(); return 'early'").await;
            assert_match(&result, json!({ "ok": true, "value": "early" }));
            assert_match(
                &result,
                json!({ "calls": [{ "name": "slow", "status": "cancelled" }] }),
            );
            // The tool's listener runs on the runtime once the signal fires.
            for _ in 0..100 {
                if *aborted.lock().unwrap() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(*aborted.lock().unwrap());
        }

        #[tokio::test]
        async fn calls_the_one_tool_a_member_names_but_for_case_and_punctuation_as_models_trained_on_other_harnesses_write()
         {
            let sandbox = create_sandbox(vec![
                echo(),
                tool("web-search", |_| Ok(Some(json!("found")))),
            ]);
            let resolved = execute(
                &sandbox,
                "return [tools.Echo === tools.echo, await tools.WebSearch({})];",
            )
            .await;
            assert_match(&resolved, json!({ "ok": true, "value": [true, "found"] }));
            let namespaced = create_sandbox(vec![tool("mcp__radius__members_list", |_| {
                Ok(Some(json!("members")))
            })]);
            let member =
                execute(&namespaced, "return await tools.mcp__radius.MembersList();").await;
            assert_match(&member, json!({ "ok": true, "value": "members" }));
            let models = new_sandbox(CodemodeSandboxBaseOptions {
                globals: Some(vec![tool("models.classify", |_| {
                    Ok(Some(json!("classified")))
                })]),
                ..Default::default()
            })
            .unwrap();
            assert_match(
                &execute(&models, "return await models.Classify();").await,
                json!({ "ok": true, "value": "classified" }),
            );
        }

        #[tokio::test]
        async fn names_close_matches_when_a_script_reads_a_tool_that_does_not_exist() {
            let sandbox = create_sandbox(vec![
                echo(),
                tool("e-cho", |_| Ok(Some(json!("")))),
                tool("web-search", |_| Ok(Some(json!("")))),
            ]);
            let attempt = async |expression: &str| -> Value {
                let result = execute(&sandbox, &format!("return {expression};")).await;
                match result {
                    CodemodeResult::Ok(result) => result.value.unwrap_or(Value::Null),
                    CodemodeResult::Err(result) => Value::String(result.error.message),
                }
            };
            // Two tools are spelled `echo` but for punctuation: neither is called.
            assert_eq!(
                attempt("tools.Echo").await,
                json!(
                    r#"tools.Echo does not exist. Did you mean tools.echo, tools.e_cho? ALL_TOOLS lists every tool. Check for a member with "Echo" in tools."#
                )
            );
            assert!(
                attempt("tools.search")
                    .await
                    .as_str()
                    .unwrap()
                    .contains("Did you mean tools.web_search?")
            );
            let with_api = new_sandbox(CodemodeSandboxBaseOptions {
                tools: Some(vec![echo()]),
                globals: Some(vec![CodemodeTool {
                    spread: Some(true),
                    ..tool("api", |_| Ok(Some(json!(""))))
                }]),
                ..Default::default()
            })
            .unwrap();
            let missing = execute(&with_api, "return tools.billing;").await;
            assert!(
                error(&missing)
                    .message
                    .contains(r#"await api("billing") shows the APIs it may mean."#),
                "{}",
                error(&missing).message
            );
            assert!(
                attempt("tools.nothing")
                    .await
                    .as_str()
                    .unwrap()
                    .contains("Available: echo, e_cho, web_search.")
            );
            assert_eq!(
                attempt("['echo' in tools, 'nothing' in tools, String(tools.toString), JSON.stringify(tools)]")
                    .await,
                json!([true, false, "undefined", "{}"])
            );
        }

        #[tokio::test]
        async fn says_when_the_script_s_own_declaration_hides_a_global() {
            let result = execute(
                &create_sandbox(vec![]),
                r#"const text = text("a"); return text;"#,
            )
            .await;
            assert_eq!(
                error(&result).message,
                "text is not initialized: the script declares its own text, which hides the global text; name the variable differently"
            );
            let local = execute(
                &create_sandbox(vec![]),
                "const value = later; const later = 1; return value;",
            )
            .await;
            assert_eq!(error(&local).message, "later is not initialized");
        }

        #[tokio::test]
        async fn reads_a_dotted_namespace_as_the_flat_tool_names_below_it() {
            let sandbox = create_sandbox(vec![
                tool("mcp__radius__members_list", |_| Ok(Some(json!("members")))),
                tool("mcp__radius__orgs_list", |_| Ok(Some(json!("orgs")))),
            ]);
            let result = execute(
                &sandbox,
                r#"
				return {
					calls: [await tools.mcp__radius.members_list(), await tools.mcp.radius.orgs_list(), await tools.mcp.radius__orgs_list()],
					truthy: Boolean(tools.mcp__radius),
					same: tools.mcp__radius === tools.mcp.radius,
					listed: ['mcp__radius' in tools, Object.keys(tools)],
					members: Object.keys(tools.mcp__radius),
				};
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "value": {
                        "calls": ["members", "orgs", "orgs"],
                        "truthy": true,
                        "same": true,
                        "listed": [false, ["mcp__radius__members_list", "mcp__radius__orgs_list"]],
                        "members": ["members_list", "orgs_list"],
                    },
                }),
            );
            let typo = execute(&sandbox, "return tools.mcp__radius.member_list;").await;
            assert_eq!(
                error(&typo).message,
                r#"tools.mcp__radius.member_list does not exist. Available: members_list, orgs_list. ALL_TOOLS lists every tool. Check for a member with "member_list" in tools.mcp__radius."#
            );
            let called = execute(
                &sandbox,
                r#"return await tools.mcp__radius({ query: "members" });"#,
            )
            .await;
            assert_eq!(
                error(&called).message,
                "tools.mcp__radius is a namespace, not a tool: call one of its tools, tools.mcp__radius.members_list(args). ALL_TOOLS lists every tool."
            );
            let none = execute(&sandbox, "return tools.mcp__radiu;").await;
            assert!(
                error(&none)
                    .message
                    .contains("tools.mcp__radiu does not exist.")
            );
        }

        #[tokio::test]
        async fn calls_a_pending_namespaces_tools_by_name_however_the_script_spells_them() {
            let sandbox = create_sandbox(vec![
                tool("mcp__radius__members_list", |_| Ok(Some(json!("members")))),
                tool("mcp__docs__list", |_| Ok(Some(json!("listed")))),
            ]);
            let called = Arc::new(Mutex::new(Vec::<String>::new()));
            let pending = || CodemodeExecuteOptions {
                pending_namespaces: Some(vec![
                    "mcp__docs".to_owned(),
                    "mcp__docs__deep".to_owned(),
                ]),
                execute_pending: Some(Arc::new({
                    let called = Arc::clone(&called);
                    move |name: String, args, _| {
                        called.lock().unwrap().push(name.clone());
                        Box::pin(async move { Ok(Some(json!({ "name": name, "args": args }))) })
                    }
                })),
                ..Default::default()
            };
            let result = execute_with(
                &sandbox,
                r#"
				return [
					await tools.mcp__docs__search({ q: 1 }),
					await tools.mcp__docs.search({ q: 2 }),
					await tools.mcp.docs.search({ q: 3 }),
					await tools.MCP.Docs.Search({ q: 4 }),
					await tools.MCP__Docs__Search({ q: 5 }),
					// A tool already there wins over a pending call, also spelled otherwise.
					await tools.mcp.docs.List(),
					await tools.MCP.Radius.members_list(),
					// The longest pending namespace, and names below a pending tool's.
					await tools.mcp.docs.deep.x({ q: 6 }),
					await tools.mcp.docs.a.b({ q: 7 }),
					"mcp__docs__search" in tools,
				];
			"#,
                pending(),
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "value": [
                        { "name": "mcp__docs__search", "args": { "q": 1 } },
                        { "name": "mcp__docs__search", "args": { "q": 2 } },
                        { "name": "mcp__docs__search", "args": { "q": 3 } },
                        // The namespace's name, the rest as written: the host matches it to a tool.
                        { "name": "mcp__docs__Search", "args": { "q": 4 } },
                        { "name": "mcp__docs__Search", "args": { "q": 5 } },
                        "listed",
                        "members",
                        { "name": "mcp__docs__deep__x", "args": { "q": 6 } },
                        { "name": "mcp__docs__a__b", "args": { "q": 7 } },
                        false,
                    ],
                }),
            );
            assert_eq!(called.lock().unwrap().len(), 7);
            let namespace = execute_with(
                &sandbox,
                "return await tools.mcp__docs__deep({});",
                pending(),
            )
            .await;
            assert_match(
                &namespace,
                json!({ "ok": true, "value": { "name": "mcp__docs__deep" } }),
            );
            let mcp = execute_with(&sandbox, "return await tools.mcp({});", pending()).await;
            assert!(
                error(&mcp)
                    .message
                    .contains("tools.mcp is a namespace, not a tool")
            );
            let other = execute_with(&sandbox, "return tools.mcp__other__search;", pending()).await;
            assert!(
                error(&other)
                    .message
                    .contains("tools.mcp__other__search does not exist.")
            );
            let without = execute(&sandbox, "return tools.mcp__docs__search;").await;
            assert!(
                error(&without)
                    .message
                    .contains("tools.mcp__docs__search does not exist.")
            );
        }

        #[tokio::test]
        async fn matches_a_namespaces_members_in_any_spelling_once_its_tools_are_there() {
            let sandbox = create_sandbox(vec![tool("mcp__docs__search", |_| {
                Ok(Some(json!("found")))
            })]);
            let result = execute(
                &sandbox,
                "return [await tools.MCP.Docs.Search(), await tools.mcp.DOCS.search()];",
            )
            .await;
            assert_match(&result, json!({ "ok": true, "value": ["found", "found"] }));
        }

        #[tokio::test]
        async fn supports_register_and_unregister_between_executions() {
            let sandbox = create_sandbox(vec![]);
            sandbox.register_tool(echo()).unwrap();
            let error = sandbox.register_tool(echo()).unwrap_err();
            assert_regex(&error.message, "already registered");
            let names: Vec<String> = sandbox.tools().into_iter().map(|tool| tool.name).collect();
            assert_eq!(names, ["echo"]);
            assert_match(
                &execute(&sandbox, "return await tools.echo('a')").await,
                json!({ "ok": true, "value": "a" }),
            );
            assert!(sandbox.unregister_tool("echo"));
            assert_match(
                &execute(&sandbox, "return 'echo' in tools").await,
                json!({ "ok": true, "value": false }),
            );
        }
    }

    mod store_and_load {
        use super::super::*;

        #[tokio::test]
        async fn reads_the_snapshot_and_reports_writes() {
            let sandbox = create_sandbox(vec![]);
            let result = execute_with(
                &sandbox,
                r#"
				const seen = load("counter");
				store("counter", seen + 1);
				store("list", [1, { a: null }]);
				store("old", undefined);
				return [seen, load("counter"), load("missing"), load("old")];
			"#,
                with_store(json!({ "counter": 41, "old": "x" })),
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    // undefined array elements become null in the JSON round trip of the return value.
                    "value": [41, 42, null, null],
                    "storeWrites": { "set": { "counter": 42, "list": [1, { "a": null }] }, "delete": ["old"] },
                }),
            );
        }

        #[tokio::test]
        async fn returns_copies_so_mutating_a_loaded_value_does_not_change_the_store() {
            let sandbox = create_sandbox(vec![]);
            let result = execute_with(
                &sandbox,
                r#"const value = load("obj"); value.a = 2; const kept = { b: 1 }; store("kept", kept); kept.b = 2;
				return [load("obj").a, load("kept").b];"#,
                with_store(json!({ "obj": { "a": 1 } })),
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": true, "value": [1, 1], "storeWrites": { "set": { "kept": { "b": 1 } } } }),
            );
        }

        #[tokio::test]
        async fn rejects_invalid_keys_values_and_oversized_writes_inside_the_script() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                r#"
				const attempt = (fn) => { try { fn(); return "ok"; } catch (error) { return error.name; } };
				return [
					attempt(() => store(1, "x")),
					attempt(() => load({})),
					attempt(() => store("fn", () => 1)),
					attempt(() => store("big", "x".repeat(300 * 1024))),
					attempt(() => { for (let i = 0; i < 8; i++) store("k" + i, "x".repeat(200 * 1024)); }),
				];
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "value": ["TypeError", "TypeError", "TypeError", "RangeError", "RangeError"],
                }),
            );
        }

        #[tokio::test]
        async fn explains_oversized_writes() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(&sandbox, r#"store("img", "x".repeat(300 * 1024));"#).await;
            assert!(!result.ok());
            let message = &error(&result).message;
            assert!(
                message.contains(r#"store("img") value has 307202 characters of JSON"#),
                "{message}"
            );
            assert!(message.contains("Show images with image()"), "{message}");
        }

        #[tokio::test]
        async fn reserves_the_store_and_load_names() {
            for name in ["store", "load"] {
                let error = new_sandbox(CodemodeSandboxBaseOptions {
                    globals: Some(vec![tool(name, |_| Ok(None))]),
                    ..Default::default()
                })
                .err()
                .unwrap();
                assert_regex(&error.message, "Invalid global");
            }
        }
    }

    mod globals {
        use super::super::*;

        #[tokio::test]
        async fn exposes_globals_as_top_level_functions_without_recording_them_as_calls() {
            let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
            let recorded = Arc::clone(&seen);
            let sandbox = new_sandbox(CodemodeSandboxBaseOptions {
                tools: Some(vec![echo()]),
                globals: Some(vec![tool("attach", move |args| {
                    recorded.lock().unwrap().push(args.unwrap());
                    Ok(None)
                })]),
                ..Default::default()
            })
            .unwrap();
            let result = execute(
                &sandbox,
                r#"
				await attach({ ref: 1 });
				attach("not awaited");
				return [typeof attach, typeof globalThis.attach, await tools.echo(2)];
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": true, "value": ["function", "function", 2] }),
            );
            let names: Vec<&str> = result
                .calls()
                .iter()
                .map(|call| call.name.as_str())
                .collect();
            assert_eq!(names, ["echo"]);
            // Messages are handled in order, so an unawaited global still runs before the script settles.
            assert_eq!(
                *seen.lock().unwrap(),
                [json!({ "ref": 1 }), json!("not awaited")]
            );
        }

        #[tokio::test]
        async fn groups_namespaced_globals_and_spreads_arguments_on_request() {
            let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
            let recorded = Arc::clone(&seen);
            let sandbox = new_sandbox(CodemodeSandboxBaseOptions {
                globals: Some(vec![
                    CodemodeTool {
                        spread: Some(true),
                        ..tool("models.list", move |args| {
                            recorded.lock().unwrap().push(args.unwrap());
                            Ok(None)
                        })
                    },
                    tool("models.first", Ok),
                ]),
                ..Default::default()
            })
            .unwrap();
            let result = execute(
                &sandbox,
                r#"
				await models.list("classifier", undefined, 3);
				await models.list();
				try { models.extra = 1; } catch {}
				return [Object.keys(models), await models.first("a", "ignored"), "extra" in models];
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": true, "value": [["list", "first"], "a", false] }),
            );
            // undefined array elements become null in the JSON round trip.
            assert_eq!(
                *seen.lock().unwrap(),
                [json!(["classifier", null, 3]), json!([])]
            );
        }

        #[tokio::test]
        async fn names_the_members_of_a_namespace_when_a_script_reads_one_that_does_not_exist() {
            let sandbox = new_sandbox(CodemodeSandboxBaseOptions {
                globals: Some(vec![
                    tool("models.classify", |_| Ok(None)),
                    tool("models.generateImages", |_| Ok(None)),
                ]),
                ..Default::default()
            })
            .unwrap();
            let result = execute(&sandbox, "await models.generateImage();").await;
            assert!(!result.ok());
            assert_eq!(
                error(&result).message,
                r#"models.generateImage does not exist. Did you mean models.generateImages? Check for a member with "generateImage" in models."#
            );
        }

        #[tokio::test]
        async fn rejects_invalid_and_reserved_global_names() {
            let globals = |names: &[&str]| {
                new_sandbox(CodemodeSandboxBaseOptions {
                    globals: Some(names.iter().map(|name| tool(name, |_| Ok(None))).collect()),
                    ..Default::default()
                })
                .err()
                .unwrap_or_else(|| panic!("{names:?} should be refused"))
                .message
            };
            for name in ["a.b.c", "a.", ".a", "tools.x", "store.x", "a.not-valid"] {
                assert_regex(&globals(&[name]), "Invalid global");
            }
            assert_regex(
                &globals(&["models", "models.list"]),
                "conflicts with the namespace",
            );
            assert_regex(&globals(&["not-valid"]), "Invalid global");
            assert_regex(&globals(&["tools"]), "Invalid global");
            assert_regex(&globals(&["console"]), "Invalid global");
        }
    }

    mod limits_and_lifetime {
        use super::super::*;

        #[tokio::test]
        async fn terminates_a_synchronous_infinite_loop_on_timeout() {
            let sandbox = create_sandbox(vec![]);
            let timeout_ms = 200.0;
            let started = std::time::Instant::now();
            let result = execute_with(&sandbox, "while (true) {}", with_timeout(timeout_ms)).await;
            assert_match(
                &result,
                json!({ "ok": false, "error": { "kind": "timeout" } }),
            );
            // The loop never ends, so any limit tells a timeout from a hang. This allows 100 times the timeout, for a
            // loaded machine.
            assert!(
                started.elapsed() < Duration::from_secs_f64(timeout_ms * 100.0 / 1000.0),
                "{:?}",
                started.elapsed()
            );
        }

        #[tokio::test]
        async fn runs_without_a_deadline_when_timeoutms_is_infinity() {
            let wait = CodemodeTool::new(
                "wait",
                Arc::new(|_, _| {
                    Box::pin(async {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Ok(Some(json!("late")))
                    })
                }),
            );
            let sandbox = create_sandbox(vec![wait]);
            let result = execute_with(
                &sandbox,
                "return await tools.wait()",
                with_timeout(f64::INFINITY),
            )
            .await;
            assert_match(&result, json!({ "ok": true, "value": "late" }));
        }

        #[tokio::test]
        async fn fails_a_script_that_waits_on_a_promise_nothing_can_settle() {
            let sandbox = create_sandbox(vec![echo()]);
            let result = execute_with(
                &sandbox,
                "await tools.echo(1); await new Promise(() => {}); return 'never'",
                with_timeout(f64::INFINITY),
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": false, "error": { "kind": "script" } }),
            );
            assert!(error(&result).message.contains("can never settle"));
            // Returning while a call is still pending is not a stall.
            let returned = execute_with(
                &sandbox,
                "tools.echo(2); return 'early'",
                with_timeout(f64::INFINITY),
            )
            .await;
            assert_match(&returned, json!({ "ok": true, "value": "early" }));
        }

        #[tokio::test]
        async fn terminates_a_microtask_spinning_loop_on_timeout() {
            let sandbox = create_sandbox(vec![]);
            let result =
                execute_with(&sandbox, "while (true) await null", with_timeout(200.0)).await;
            assert_match(
                &result,
                json!({ "ok": false, "error": { "kind": "timeout" } }),
            );
        }

        // On tokio's paused clock, held still while the test waits for a call (`Called`), so the sandbox's 10 s
        // timeout cannot end a run before its call on a loaded machine and leave the test waiting forever.
        #[tokio::test(start_paused = true)]
        async fn aborts_via_signal_and_cancels_in_flight_calls() {
            let controller = AbortController::new();
            let tool_signal = Arc::new(Mutex::new(None::<AbortSignal>));
            // Notified on each call, so the test waits for the worker instead of a fixed delay.
            let mut called = Called::new();
            let hang = {
                let tool_signal = Arc::clone(&tool_signal);
                let called = called.notifier();
                CodemodeTool::new(
                    "hang",
                    Arc::new(move |_, context| {
                        *tool_signal.lock().unwrap() = Some(context.signal);
                        called();
                        Box::pin(futures::future::pending())
                    }),
                )
            };
            let sandbox = Arc::new(create_sandbox(vec![hang]));
            let mut promise = tokio::spawn({
                let sandbox = Arc::clone(&sandbox);
                async move { execute(&sandbox, "await tools.hang(); return 'never'").await }
            });
            called.next(&mut promise).await;
            controller.abort(Some(AbortReason::error(Reason("user cancelled"))));
            let aborted_signal = || tool_signal.lock().unwrap().as_ref().unwrap().aborted();
            assert!(!aborted_signal());
            let result = execute_with(
                &sandbox,
                "await tools.hang()",
                CodemodeExecuteOptions {
                    signal: Some(controller.signal().clone()),
                    ..Default::default()
                },
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": false, "error": { "kind": "aborted", "message": "user cancelled" } }),
            );

            let second = AbortController::new();
            let mut pending = tokio::spawn({
                let sandbox = Arc::clone(&sandbox);
                let signal = second.signal().clone();
                async move {
                    execute_with(
                        &sandbox,
                        "await tools.hang(); return 'never'",
                        CodemodeExecuteOptions {
                            signal: Some(signal),
                            ..Default::default()
                        },
                    )
                    .await
                }
            });
            called.next(&mut pending).await;
            second.abort(None);
            let aborted = pending.await.unwrap();
            assert_match(
                &aborted,
                json!({ "ok": false, "error": { "kind": "aborted" } }),
            );
            assert_match(
                &aborted,
                json!({ "calls": [{ "name": "hang", "status": "cancelled" }] }),
            );
            assert!(aborted_signal());

            sandbox.close().await;
            assert_match(
                &promise.await.unwrap(),
                json!({ "ok": false, "error": { "kind": "aborted", "message": "Sandbox closed" } }),
            );
        }

        // #10283: the host keeps all output, so a script that prints in a loop must not grow it without bound.
        #[tokio::test]
        async fn fails_a_script_whose_output_passes_the_limits_even_if_it_catches_the_error() {
            let sandbox = create_sandbox(vec![]);
            for print in [
                "text(s)",
                "console.log(s)",
                r#"image("data:image/png;base64," + p)"#,
            ] {
                let result = execute(
                    &sandbox,
                    &format!(
                        r#"
					const s = "x".repeat(1 << 20);
					const p = "iVBORw0KGgoA" + "A".repeat(1 << 20);
					for (;;) {{ try {{ {print}; }} catch {{}} }}
				"#
                    ),
                )
                .await;
                assert_match(
                    &result,
                    json!({ "ok": false, "error": { "kind": "script", "name": "RangeError" } }),
                );
                assert!(error(&result).message.contains("script output exceeded"));
                let chars: usize = result
                    .output()
                    .iter()
                    .map(|item| match item {
                        CodemodeOutputItem::Text { text, .. } => pi_durable_rs_js::utf16_len(text),
                        CodemodeOutputItem::Image { data, .. } => pi_durable_rs_js::utf16_len(data),
                    })
                    .sum();
                assert!(chars <= MAX_OUTPUT_CHARS, "{print}: {chars}");
                assert!(chars > MAX_OUTPUT_CHARS - (2 << 20), "{print}: {chars}");
            }

            let empty = execute(&sandbox, r#"for (;;) text("");"#).await;
            assert_match(
                &empty,
                json!({ "ok": false, "error": { "name": "RangeError" } }),
            );
            assert_eq!(empty.output().len(), MAX_OUTPUT_ITEMS);
        }

        #[tokio::test]
        async fn rejects_execute_after_close() {
            let sandbox = create_sandbox(vec![]);
            sandbox.close().await;
            let error = sandbox
                .execute("return 1", Default::default())
                .await
                .unwrap_err();
            assert_regex(&error.message, "closed");
        }

        #[tokio::test]
        async fn runs_executions_in_parallel_without_sharing_state() {
            let sandbox = create_sandbox(vec![]);
            let results = futures::future::join_all([
                execute(
                    &sandbox,
                    "globalThis.shared = 'a'; await null; return globalThis.shared",
                ),
                execute(
                    &sandbox,
                    "globalThis.shared = 'b'; await null; return globalThis.shared",
                ),
                execute(&sandbox, "return typeof globalThis.shared"),
            ])
            .await;
            let values: Vec<Value> = results
                .iter()
                .map(|result| match result {
                    CodemodeResult::Ok(result) => result.value.clone().unwrap(),
                    CodemodeResult::Err(result) => serde_json::to_value(&result.error).unwrap(),
                })
                .collect();
            assert_eq!(values, [json!("a"), json!("b"), json!("undefined")]);
        }

        #[tokio::test]
        async fn turns_deep_recursion_into_a_catchable_rangeerror() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                r#"
				let depth = 0;
				function dive() { depth++; dive(); }
				try { dive(); } catch (error) { return [error.name, depth > 1000]; }
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": true, "value": ["RangeError", true] }),
            );
        }
    }

    mod escape_hatches {
        use super::super::*;

        #[tokio::test]
        async fn has_no_host_globals() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                r#"
				return [
					typeof process, typeof require, typeof module, typeof setTimeout, typeof fetch,
					typeof WebAssembly, typeof std, typeof os, typeof globalThis.constructor,
				]
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "value": [
                        "undefined", "undefined", "undefined", "undefined", "undefined",
                        "undefined", "undefined", "undefined", "function",
                    ],
                }),
            );
        }

        #[tokio::test]
        async fn keeps_eval_and_function_inside_the_vm() {
            // Code generation is allowed: it can only produce more code in the same wasm instance.
            let sandbox = create_sandbox(vec![echo()]);
            let result = execute(
                &sandbox,
                r#"
				return [
					eval("typeof process"),
					new Function("return typeof process")(),
					tools.echo.constructor("return typeof require")(),
					(async () => {}).constructor("return typeof setTimeout")() instanceof Promise,
				];
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": true, "value": ["undefined", "undefined", "undefined", true] }),
            );
        }

        #[tokio::test]
        async fn rejects_dynamic_import() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                r#"
				try { await import("node:fs"); return "imported"; } catch (error) { return error.constructor.name; }
			"#,
            )
            .await;
            assert!(result.ok());
            assert_ne!(value(&result), Some(json!("imported")));
        }

        // #10444: the prelude shares the built-ins with the script, so patching them could corrupt what
        // the prelude sends to the host.
        #[tokio::test]
        async fn ignores_patches_to_built_ins_and_built_in_globals() {
            let sandbox = create_sandbox(vec![echo()]);
            let result = execute(
                &sandbox,
                r#"
				Array.prototype.toJSON = () => null;
				Object.prototype.toJSON = () => 5;
				Promise.prototype.then = () => {};
				Map.prototype.get = () => undefined;
				globalThis.JSON = { stringify: () => "x", parse: () => "x" };
				store("k", [1]);
				return [await tools.echo([2]), JSON.stringify({ a: 1 })];
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": true, "value": [[2], r#"{"a":1}"#], "storeWrites": { "set": { "k": [1] } } }),
            );
        }

        #[tokio::test]
        async fn freezes_intrinsics_that_are_only_reachable_from_instances() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                r#"
				return [
					Object.getPrototypeOf(function* () {}).prototype,
					Object.getPrototypeOf(async function () {}),
					Object.getPrototypeOf(Int8Array).prototype,
					Object.getPrototypeOf([][Symbol.iterator]()),
					Object.getPrototypeOf(Object.getPrototypeOf([][Symbol.iterator]())),
					Object.getPrototypeOf(new Map()[Symbol.iterator]()),
					Object.getPrototypeOf(/a/[Symbol.matchAll]("")),
				].every((object) => Object.isFrozen(object));
			"#,
            )
            .await;
            assert_match(&result, json!({ "ok": true, "value": true }));
        }

        #[tokio::test]
        async fn still_lets_instances_override_properties_of_frozen_prototypes() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                r#"
				const object = {};
				object.toString = () => "custom";
				function Legacy() {}
				Legacy.prototype = Object.create(Error.prototype);
				Legacy.prototype.constructor = Legacy;
				const bare = new Error();
				bare.message = "set later";
				class MyError extends Error {
					constructor(message) {
						super(message);
						this.name = "MyError";
					}
				}
				let patched = "silent";
				try { Error.prototype.name = "Patched"; } catch (error) { patched = error.constructor.name; }
				return [String(object), new Legacy().constructor === Legacy, bare.message, new MyError("x").name, Error.prototype.name, patched];
			"#,
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "value": ["custom", true, "set later", "MyError", "Error", "TypeError"],
                }),
            );
        }

        #[tokio::test]
        async fn reports_errors_whose_name_or_message_is_not_a_string() {
            let sandbox = create_sandbox(vec![]);
            let result = execute(
                &sandbox,
                "const error = new Error('x'); error.message = 42; throw error;",
            )
            .await;
            assert_match(
                &result,
                json!({ "ok": false, "error": { "kind": "script", "name": "Error", "message": "42" } }),
            );
        }

        #[tokio::test]
        async fn keeps_tools_and_console_frozen() {
            let sandbox = create_sandbox(vec![echo()]);
            let result = execute(
                &sandbox,
                r#"
				try { tools.echo = () => 'nope'; } catch {}
				try { tools.extra = () => 'nope'; } catch {}
				try { globalThis.tools = null; } catch {}
				return ["extra" in tools, await tools.echo('still')];
			"#,
            )
            .await;
            assert_match(&result, json!({ "ok": true, "value": [false, "still"] }));
        }
    }
}

/// Stands in for the real worker in host tests. It posts the JSON message (or array of messages) passed as the script
/// source, so tests can send the host payloads the real prelude never produces.
fn raw_worker() -> CodemodeWorkerUrl {
    Arc::new(|| {
        let main: CodemodeWorkerMain = Box::new(|data, _context, post| {
            let messages: Value = serde_json::from_str(&data.data.code).unwrap();
            let messages = match messages {
                Value::Array(messages) => messages,
                message => vec![message],
            };
            for message in messages {
                post(message);
            }
        });
        Ok(main)
    })
}

fn worker_sandbox(worker_url: CodemodeWorkerUrl) -> CodemodeSandbox {
    CodemodeSandbox::new(CodemodeSandboxOptions {
        worker_url: Some(worker_url),
        ..Default::default()
    })
    .unwrap()
}

mod worker_host {
    use super::*;

    #[tokio::test]
    async fn accepts_a_worker_path_string() {
        let sandbox = worker_sandbox(default_worker_url());
        assert_match(
            &execute(&sandbox, "return 1").await,
            json!({ "ok": true, "value": 1 }),
        );
    }

    /// Node fails to load the missing module on the worker thread and emits `error`; the Rust worker's main fails
    /// the same way, by panicking on its thread.
    #[tokio::test]
    async fn reports_a_missing_worker_file_as_a_sandbox_error() {
        let sandbox = worker_sandbox(Arc::new(|| {
            let main: CodemodeWorkerMain = Box::new(|_, _, _| {
                panic!("Cannot find module './does-not-exist.js'");
            });
            Ok(main)
        }));
        assert_match(
            &execute(&sandbox, "return 1").await,
            json!({ "ok": false, "error": { "kind": "sandbox" } }),
        );
    }

    #[tokio::test]
    async fn reports_a_failing_wasm_module_as_a_sandbox_error() {
        let sandbox = CodemodeSandbox::new(CodemodeSandboxOptions {
            wasm: Some(CodemodeWasmPromise::reject("no wasm")),
            ..Default::default()
        })
        .unwrap();
        assert_match(
            &execute(&sandbox, "return 1").await,
            json!({
                "ok": false,
                "error": { "kind": "sandbox", "message": "Failed to load QuickJS: no wasm" },
            }),
        );
    }

    // #10725: Node 24/26 `--watch` posts dependency reports on the worker channel.
    #[tokio::test]
    async fn ignores_node_watch_notifications_from_the_worker() {
        let sandbox = worker_sandbox(raw_worker());
        let result = execute(
            &sandbox,
            &json!([
                { "watch:require": ["/worker.js"] },
                { "watch:import": ["file:///worker.js"] },
                { "type": "done", "ok": true, "value": "42", "writes": "[]" },
            ])
            .to_string(),
        )
        .await;
        assert_match(&result, json!({ "ok": true, "value": 42 }));
    }

    // #10444: a malformed payload from the worker must fail the run as a sandbox error instead of
    // throwing in the host's message listener and never settling.
    async fn reports_a_broken_bridge_as_a_sandbox_error(message: Value, reason: &str) {
        let sandbox = worker_sandbox(raw_worker());
        let result = execute(&sandbox, &message.to_string()).await;
        assert_match(
            &result,
            json!({ "ok": false, "error": { "kind": "sandbox" } }),
        );
        let error = &error(&result).message;
        assert!(
            error.contains(&format!("Sandbox bridge broken: {reason}")),
            "{error}"
        );
    }

    #[tokio::test]
    async fn reports_a_broken_bridge_as_a_sandbox_error_writes_null() {
        reports_a_broken_bridge_as_a_sandbox_error(
            json!({ "type": "done", "ok": true, "value": "1", "writes": "null" }),
            "store writes are not an array",
        )
        .await;
    }

    #[tokio::test]
    async fn reports_a_broken_bridge_as_a_sandbox_error_writes_with_a_number() {
        reports_a_broken_bridge_as_a_sandbox_error(
            json!({ "type": "done", "ok": true, "value": "1", "writes": "[1]" }),
            "store writes contain a malformed entry",
        )
        .await;
    }

    #[tokio::test]
    async fn reports_a_broken_bridge_as_a_sandbox_error_store_value_not_json() {
        reports_a_broken_bridge_as_a_sandbox_error(
            json!({ "type": "done", "ok": true, "value": "1", "writes": r#"[["k", "{"]]"# }),
            r#"store value for "k" is not valid JSON"#,
        )
        .await;
    }

    #[tokio::test]
    async fn reports_a_broken_bridge_as_a_sandbox_error_value_not_json() {
        reports_a_broken_bridge_as_a_sandbox_error(
            json!({ "type": "done", "ok": true, "value": "{", "writes": "[]" }),
            "return value is not valid JSON",
        )
        .await;
    }

    #[tokio::test]
    async fn reports_a_broken_bridge_as_a_sandbox_error_error_not_an_object() {
        reports_a_broken_bridge_as_a_sandbox_error(
            json!({ "type": "done", "ok": false, "error": "5" }),
            "script error is not an object",
        )
        .await;
    }

    #[tokio::test]
    async fn reports_a_broken_bridge_as_a_sandbox_error_error_malformed() {
        reports_a_broken_bridge_as_a_sandbox_error(
            json!({ "type": "done", "ok": false, "error": "{}" }),
            "script error is malformed",
        )
        .await;
    }

    #[tokio::test]
    async fn reports_a_broken_bridge_as_a_sandbox_error_unknown_message() {
        reports_a_broken_bridge_as_a_sandbox_error(
            json!({ "type": "nonsense" }),
            "unknown message from the worker",
        )
        .await;
    }
}

/// Values nested deeper than the host can hold. A script builds one in a line, and cloning, dropping and serializing a
/// `serde_json::Value` recurse once per level, so these tests run where a host runs, on a tokio worker thread of the
/// default size (2 MiB). Values that cross the bridge nest at most `MAX_VALUE_DEPTH` levels deep (the docs of
/// runtime/execution.rs say why).
mod deep_values {
    use super::*;
    use pi_durable_rs_codemode::runtime::execution::MAX_VALUE_DEPTH;
    use pi_durable_rs_codemode::types::{
        CodemodeDeclaredTool, CodemodeHostCall, CodemodeOutcome, CodemodeRunOptions, False, True,
    };
    use std::future::Future;
    use tokio::sync::mpsc;

    /// What the TypeScript worker reports when its engine runs out of stack, and what the host reports for bridge JSON
    /// nested deeper than `MAX_VALUE_DEPTH`.
    const OVERFLOW: &str = "RangeError: Maximum call stack size exceeded";

    /// Runs `body` on the worker thread of a multi-thread runtime, which has tokio's default stack size.
    fn on_tokio_worker(body: impl Future<Output = ()> + Send + 'static) {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async { tokio::spawn(body).await.unwrap() });
    }

    /// `[]` inside `depth - 1` arrays: `depth` levels.
    fn nested(depth: usize) -> Value {
        let mut value = json!([]);
        for _ in 1..depth {
            value = Value::Array(vec![value]);
        }
        value
    }

    /// The levels of nested arrays, as `nested` makes them.
    fn levels(mut value: &Value) -> usize {
        let mut levels = 0;
        while let Value::Array(items) = value {
            levels += 1;
            match items.first() {
                Some(item) => value = item,
                None => break,
            }
        }
        levels
    }

    /// A script that builds `[]` inside `depth - 1` arrays as `x`, then runs `body`.
    fn building(depth: usize, body: &str) -> String {
        format!("let x = []; for (let i = 1; i < {depth}; i++) x = [x]; {body}")
    }

    /// Recorded from the TypeScript sandbox: each of these scripts fails with
    /// `{ kind: "sandbox", message: "RangeError: Maximum call stack size exceeded" }` and no calls, because QuickJS's
    /// `JSON.stringify` runs out of the worker's native stack (about 20,500 levels on Node, 17,000 here). The script
    /// cannot catch it.
    #[test]
    fn fails_a_script_that_serializes_a_value_nested_100000_levels_deep_as_typescript_does() {
        on_tokio_worker(async {
            let sandbox = create_sandbox(vec![echo()]);
            for body in [
                "return x",
                "await tools.echo(x); return 1",
                "store('k', x); return 1",
                "try { return JSON.stringify(x).length } catch (e) { return String(e) }",
            ] {
                let result = execute(&sandbox, &building(100_000, body)).await;
                assert_match(
                    &result,
                    json!({
                        "ok": false,
                        "error": { "kind": "sandbox", "message": OVERFLOW },
                        "calls": [],
                    }),
                );
            }
        });
    }

    /// 10,000 levels: QuickJS serializes the value, and the host refuses to decode it, failing the execution as the
    /// TypeScript sandbox does for a value too deep for its engine. The TypeScript sandbox decodes this one: its return
    /// value and store write arrive, and the echo fails in the script with `Maximum call stack size exceeded`, from
    /// V8's `JSON.stringify` of the result.
    #[test]
    fn fails_a_script_that_hands_the_host_a_value_nested_deeper_than_max_value_depth() {
        on_tokio_worker(async {
            let sandbox = create_sandbox(vec![echo()]);
            for depth in [MAX_VALUE_DEPTH + 1, 10_000] {
                for body in [
                    "return x",
                    "await tools.echo(x); return 1",
                    "store('k', x); return 1",
                ] {
                    let result = execute(&sandbox, &building(depth, body)).await;
                    assert_match(
                        &result,
                        json!({
                            "ok": false,
                            "error": { "kind": "sandbox", "message": OVERFLOW },
                            "calls": [],
                        }),
                    );
                }
            }
        });
    }

    #[test]
    fn passes_values_nested_max_value_depth_levels_deep_both_ways() {
        on_tokio_worker(async {
            let sandbox = create_sandbox(vec![echo()]);
            let code = building(
                MAX_VALUE_DEPTH,
                "const y = await tools.echo(x); store('k', y); return y",
            );
            let CodemodeResult::Ok(result) = execute(&sandbox, &code).await else {
                panic!("the script fails");
            };
            assert_eq!(levels(result.value.as_ref().unwrap()), MAX_VALUE_DEPTH);
            assert_eq!(levels(&result.store_writes.set["k"]), MAX_VALUE_DEPTH);
            assert_eq!(
                result
                    .calls
                    .iter()
                    .map(|call| call.status)
                    .collect::<Vec<_>>(),
                [pi_durable_rs_codemode::types::CodemodeCallStatus::Ok]
            );
        });
    }

    /// Brackets inside strings do not nest.
    #[test]
    fn decodes_bridge_json_by_its_nesting_not_its_brackets() {
        on_tokio_worker(async {
            let sandbox = worker_sandbox(raw_worker());
            let deep = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
            let brackets = json!([format!("\\\"{}", "[".repeat(5 * MAX_VALUE_DEPTH))]).to_string();
            let message = json!({
                "type": "done",
                "ok": true,
                "value": deep(MAX_VALUE_DEPTH),
                "writes": json!([["k", brackets]]).to_string(),
            });
            let CodemodeResult::Ok(result) = execute(&sandbox, &message.to_string()).await else {
                panic!("the bridge JSON does not decode");
            };
            assert_eq!(levels(result.value.as_ref().unwrap()), MAX_VALUE_DEPTH);
            assert_eq!(
                result.store_writes.set["k"][0].as_str().unwrap().len(),
                2 + 5 * MAX_VALUE_DEPTH
            );

            for message in [
                json!({ "type": "done", "ok": true, "value": deep(MAX_VALUE_DEPTH + 1), "writes": "[]" }),
                json!({ "type": "done", "ok": true, "writes": json!([["k", deep(MAX_VALUE_DEPTH + 1)]]).to_string() }),
                json!({ "type": "done", "ok": false, "error": format!("{{\"message\":\"x\",\"p\":{}}}", deep(MAX_VALUE_DEPTH)) }),
                json!({ "type": "call", "id": 1, "target": "tool", "name": "echo", "args": deep(MAX_VALUE_DEPTH + 1) }),
            ] {
                assert_match(
                    &execute(&sandbox, &message.to_string()).await,
                    json!({
                        "ok": false,
                        "error": { "kind": "sandbox", "message": OVERFLOW },
                        "calls": [],
                    }),
                );
            }
        });
    }

    /// The TypeScript sandbox's `JSON.stringify` of a tool's result throws inside the call, and the script sees the
    /// call fail.
    #[test]
    fn fails_a_call_whose_result_nests_deeper_than_max_value_depth() {
        on_tokio_worker(async {
            let sandbox = create_sandbox(vec![tool("deep", |_| {
                Ok(Some(nested(MAX_VALUE_DEPTH + 1)))
            })]);
            let result = execute(
                &sandbox,
                "try { await tools.deep() } catch (e) { return `${e.name}: ${e.message}` }",
            )
            .await;
            assert_match(
                &result,
                json!({
                    "ok": true,
                    "value": "Error: Maximum call stack size exceeded",
                    "calls": [{ "name": "deep", "status": "error" }],
                }),
            );
        });
    }

    /// The TypeScript sandbox's `JSON.stringify` of the store snapshot throws, and `execute()` rejects.
    #[test]
    fn refuses_a_store_snapshot_nested_deeper_than_max_value_depth() {
        on_tokio_worker(async {
            let sandbox = create_sandbox(vec![]);
            let error = sandbox
                .execute(
                    "return load('k')",
                    with_store(json!({ "k": nested(MAX_VALUE_DEPTH + 1) })),
                )
                .await
                .unwrap_err();
            assert_eq!(error.message, "Maximum call stack size exceeded");
            assert_match(
                &execute_with(
                    &sandbox,
                    "return load('k').length",
                    with_store(json!({ "k": nested(MAX_VALUE_DEPTH) })),
                )
                .await,
                json!({ "ok": true, "value": 1 }),
            );
        });
    }

    /// The TypeScript sandbox's `JSON.stringify` of an answer throws in `deliver()`, before anything is recorded, so
    /// the call still waits for an answer.
    #[test]
    fn leaves_a_call_waiting_when_its_answer_nests_deeper_than_max_value_depth() {
        on_tokio_worker(async {
            let sandbox = create_sandbox(vec![]);
            let (calls, mut called) = mpsc::unbounded_channel::<CodemodeHostCall>();
            let run = sandbox
                .start(
                    "return await tools.wait()",
                    CodemodeRunOptions {
                        started_at: 1_700_000_000_000.0,
                        seed: 1,
                        tools: Some(vec![CodemodeDeclaredTool {
                            name: "wait".to_owned(),
                            js_name: None,
                            description: None,
                        }]),
                        globals: None,
                        pending_namespaces: None,
                        store: None,
                        signal: None,
                        // No deadline: a real-time one could end the run before its call on a loaded machine.
                        timeout_ms: None,
                        on_started: None,
                        on_call: Box::new(move |call| {
                            let _ = calls.send(call);
                        }),
                        on_idle: None,
                    },
                )
                .unwrap();
            // The run has no deadline, so the test bounds each wait in real time: a sandbox that never calls
            // `wait` or never settles fails the test instead of hanging it.
            const WAIT_LIMIT: Duration = Duration::from_secs(120);
            let call = tokio::time::timeout(WAIT_LIMIT, async {
                tokio::select! {
                    biased;
                    call = called.recv() => call.unwrap(),
                    settled = run.result() => panic!("the run settled before its call: {settled:?}"),
                }
            })
            .await
            .unwrap_or_else(|_| panic!("the tool was not called within {WAIT_LIMIT:?} of real time"));
            let now = 1_700_000_001_000.0;
            let refused = run
                .deliver(
                    1,
                    now,
                    call.id,
                    CodemodeOutcome::Ok {
                        ok: True,
                        value: Some(nested(MAX_VALUE_DEPTH + 1)),
                    },
                )
                .unwrap_err();
            assert_eq!(refused.0, "Maximum call stack size exceeded");
            let Value::Object(properties) = json!({ "p": nested(MAX_VALUE_DEPTH) }) else {
                unreachable!();
            };
            let refused = run
                .deliver(
                    1,
                    now,
                    call.id,
                    CodemodeOutcome::Err {
                        ok: False,
                        message: "x".to_owned(),
                        properties: Some(properties),
                    },
                )
                .unwrap_err();
            assert_eq!(refused.0, "Maximum call stack size exceeded");
            run.deliver(
                1,
                now,
                call.id,
                CodemodeOutcome::Ok {
                    ok: True,
                    value: Some(nested(MAX_VALUE_DEPTH)),
                },
            )
            .unwrap();
            let settled = tokio::time::timeout(WAIT_LIMIT, run.result())
                .await
                .unwrap_or_else(|_| {
                    panic!("the run did not settle within {WAIT_LIMIT:?} of real time")
                });
            let CodemodeResult::Ok(result) = settled else {
                panic!("the run fails");
            };
            assert_eq!(levels(result.value.as_ref().unwrap()), MAX_VALUE_DEPTH);
        });
    }
}
