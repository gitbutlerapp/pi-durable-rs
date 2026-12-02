//! Port of packages/durable/src/tools/edit.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `EditToolInput` is a struct the execute function reads from the validated arguments; `edits` stays JSON until
//!   `validate_edit_input` checks it, as upstream checks the value at run time.
//! - Thrown errors are [`ToolError`] (with the `FileError` as cause, as upstream's `{ cause }`) or
//!   [`EditDiffError`](crate::tools::edit_diff::EditDiffError) in an [`AbortReason`].

use std::sync::{Arc, LazyLock};

use chord::context::Context;
use chord::json::JsonValue;
use futures::FutureExt;
use pi_ai::types::{TextContent, TextOrImageContent};
use pi_js::AbortReason;
use pi_schema::builders::{arr, obj, str};
use serde::{Deserialize, Serialize};

use crate::env::{FileError, FileKind};
use crate::harness::define::define_tool;
use crate::harness::types::{ToolExecutionApi, ToolExecutionResult, ToolRegistration, ToolReturn};
use crate::tools::edit_diff::{
    Edit, apply_edits_to_normalized_content, detect_line_ending, generate_diff_string,
    generate_unified_patch, normalize_to_lf, restore_line_endings, strip_bom,
};
use crate::tools::env::{ToolError, require_env};
use crate::tools::file_mutation_queue::with_file_mutation_queue;
use crate::tools::path_utils::resolve_tool_path;

static REPLACE_EDIT_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([
        (
            "oldText",
            str()
                .description(
                    "Exact text for one targeted replacement. It must be unique in the original file and must not overlap with any other edits[].oldText in the same call.",
                )
                .into(),
        ),
        (
            "newText",
            str()
                .description("Replacement text for this targeted edit.")
                .into(),
        ),
    ])
    .open()
    .into_value()
});

static EDIT_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([
        (
            "path",
            str()
                .description("Path to the file to edit (relative or absolute)")
                .into(),
        ),
        (
            "edits",
            arr(pi_schema::builders::unsafe_::<JsonValue>(REPLACE_EDIT_SCHEMA.clone()))
                .description(
                    "One or more targeted replacements. Each edit is matched against the original file, not incrementally. Do not include overlapping or nested edits. If two changes touch the same block or nearby lines, merge them into one edit instead.",
                )
                .into(),
        ),
    ])
    .open()
    .into_value()
});

/// The arguments of `edit`, after validation.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EditToolInput {
    pub path: String,
    pub edits: JsonValue,
}

fn is_single_edit_input(value: &JsonValue) -> bool {
    let Some(edit) = value.as_object() else {
        return false;
    };
    edit.get("oldText").is_some_and(JsonValue::is_string)
        && edit.get("newText").is_some_and(JsonValue::is_string)
}

/// Repair shapes models commonly send: `edits` as a JSON string or as a single edit object, and a top-level
/// `oldText`/`newText` pair. Works on a copy; the call's arguments stay unchanged.
///
/// Rust-only: the arguments and the edits parsed from a string may nest as deep as the model's text, so the copy and
/// the values it replaces are made and dropped without recursion (`clone_value`, `drop_deep`). Upstream's repair never
/// throws, also for deep edits: they reach the schema check, whose copy of the arguments throws the RangeError for
/// edits nested more deeply than its stack holds (`validate_tool_argument_value` refuses them past `MAX_DEPTH`).
fn prepare_edit_arguments(input: &JsonValue) -> JsonValue {
    let Some(input) = input.as_object() else {
        return pi_js::depth::clone_value(input);
    };
    let mut args = pi_js::depth::clone_object(input);
    match args.get("edits") {
        Some(JsonValue::String(edits)) => {
            if let Ok(parsed) = pi_js::json_parse(edits) {
                if parsed.is_array() {
                    args.insert("edits".to_owned(), parsed);
                } else if is_single_edit_input(&parsed) {
                    args.insert("edits".to_owned(), JsonValue::Array(vec![parsed]));
                } else {
                    pi_js::drop_deep(parsed);
                }
            }
        }
        Some(edits) if is_single_edit_input(edits) => {
            let edit = pi_js::depth::clone_value(edits);
            if let Some(replaced) = args.insert("edits".to_owned(), JsonValue::Array(vec![edit])) {
                pi_js::drop_deep(replaced);
            }
        }
        _ => {}
    }

    let (Some(JsonValue::String(old_text)), Some(JsonValue::String(new_text))) =
        (args.get("oldText"), args.get("newText"))
    else {
        return JsonValue::Object(args);
    };
    let mut edit = serde_json::Map::new();
    edit.insert("oldText".to_owned(), JsonValue::String(old_text.clone()));
    edit.insert("newText".to_owned(), JsonValue::String(new_text.clone()));
    let mut rest = args;
    // `[...legacy.edits]`: the array's items move into the new one, which takes the key's place.
    let mut edits = match rest.get_mut("edits") {
        Some(JsonValue::Array(edits)) => std::mem::take(edits),
        _ => Vec::new(),
    };
    edits.push(JsonValue::Object(edit));
    rest.shift_remove("oldText");
    rest.shift_remove("newText");
    if let Some(replaced) = rest.insert("edits".to_owned(), JsonValue::Array(edits)) {
        pi_js::drop_deep(replaced);
    }
    JsonValue::Object(rest)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EditToolDetails {
    pub diff: String,
    pub patch: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_changed_line: Option<usize>,
}

fn validate_edit_input(input: &EditToolInput) -> Result<(String, Vec<Edit>), AbortReason> {
    let invalid = || {
        ToolError::new("Edit tool input is invalid. edits must contain at least one replacement.")
    };
    let Some(edits) = input.edits.as_array().filter(|edits| !edits.is_empty()) else {
        return Err(invalid().into());
    };
    let edits = edits
        .iter()
        .map(|edit| pi_js::from_value::<Edit>(edit.clone()))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| invalid())?;
    Ok((input.path.clone(), edits))
}

fn edit_access_error(path: &str, error: FileError) -> AbortReason {
    let message = format!("Could not edit file: {path}. Error code: {}.", error.code);
    ToolError::with_cause(message, Arc::new(error)).into()
}

fn aborted(context: &Context) -> bool {
    context
        .abort_signal()
        .is_some_and(|signal| signal.aborted())
}

fn operation_aborted() -> AbortReason {
    ToolError::new("Operation aborted").into()
}

async fn execute(
    args: JsonValue,
    api: Arc<dyn ToolExecutionApi>,
    context: Context,
) -> Result<ToolReturn, AbortReason> {
    let input: EditToolInput = pi_js::from_value(args)
        .map_err(|error| AbortReason::error(ToolError::new(error.to_string())))?;
    let (path, edits) = validate_edit_input(&input)?;
    let env = require_env(&*api)?;
    let absolute_path = resolve_tool_path(&*env, &path, &context).await?;
    with_file_mutation_queue(
        &*env,
        &absolute_path,
        || async {
            if aborted(&context) {
                return Err(operation_aborted());
            }
            let info = env
                .file_info(&absolute_path, &context)
                .await
                .map_err(|error| edit_access_error(&path, error))?;
            if info.kind != FileKind::File && info.kind != FileKind::Symlink {
                return Err(ToolError::new(format!(
                    "Could not edit file: {path}. Path is not a file."
                ))
                .into());
            }

            let read_result = env
                .read_text_file(&absolute_path, &context)
                .await
                .map_err(|error| edit_access_error(&path, error))?;
            if aborted(&context) {
                return Err(operation_aborted());
            }

            let (bom, content) = strip_bom(&read_result);
            let original_ending = detect_line_ending(content);
            let normalized_content = normalize_to_lf(content);
            let applied = apply_edits_to_normalized_content(&normalized_content, &edits, &path)
                .map_err(AbortReason::error)?;
            if aborted(&context) {
                return Err(operation_aborted());
            }

            let final_content = format!(
                "{bom}{}",
                restore_line_endings(&applied.new_content, original_ending)
            );
            env.write_file(&absolute_path, (&final_content).into(), &context)
                .await
                .map_err(|error| edit_access_error(&path, error))?;
            if aborted(&context) {
                return Err(operation_aborted());
            }

            let diff_result =
                generate_diff_string(&applied.base_content, &applied.new_content, None);
            let details = EditToolDetails {
                diff: diff_result.diff,
                patch: generate_unified_patch(
                    &path,
                    &applied.base_content,
                    &applied.new_content,
                    None,
                ),
                first_changed_line: diff_result.first_changed_line,
            };
            Ok(ToolReturn::Result(ToolExecutionResult {
                output: Some(
                    vec![TextOrImageContent::Text(TextContent::new(format!(
                        "Successfully replaced {} block(s) in {path}.",
                        edits.len()
                    )))]
                    .into(),
                ),
                details: Some(serde_json::to_value(details).expect("edit details are JSON")),
                ..ToolExecutionResult::default()
            }))
        },
        &context,
    )
    .await
}

pub fn create_edit_tool() -> ToolRegistration {
    define_tool(ToolRegistration {
        name: "edit".to_owned(),
        description: "Edit a single file using exact text replacement. Every edits[].oldText must match a unique, non-overlapping region of the original file. If two changes affect the same block or nearby lines, merge them into one edit instead of emitting overlapping edits. Do not include large unchanged regions just to connect distant changes.".to_owned(),
        parameters: EDIT_SCHEMA.clone(),
        constrained_sampling: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: Some(Arc::new(|input| Ok(prepare_edit_arguments(input)))),
        structured_output_schema: None,
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(|args, api, context| execute(args, api, context).boxed()),
        cancel: None,
    })
}

#[cfg(test)]
mod tests {
    use chord::context::BACKGROUND_CONTEXT;
    use serde_json::json;

    use super::*;
    use crate::tools::env::testing::{LocalEnv, RecordingApi};

    fn text_output(result: &ToolReturn) -> String {
        let ToolReturn::Result(result) = result else {
            panic!("parked")
        };
        match &result.output.as_ref().unwrap()[0] {
            TextOrImageContent::Text(text) => text.text.to_string(),
            other => panic!("not text: {other:?}"),
        }
    }

    #[test]
    fn repairs_edits_sent_as_a_json_string_a_single_object_or_top_level_old_text_new_text() {
        let edit = json!({ "oldText": "a", "newText": "b" });
        let as_string = json!({ "path": "f", "edits": edit.to_string() });
        assert_eq!(
            prepare_edit_arguments(&as_string),
            json!({ "path": "f", "edits": [edit] })
        );
        assert_eq!(as_string["edits"], json!(edit.to_string()));
        assert_eq!(
            prepare_edit_arguments(&json!({ "path": "f", "edits": edit })),
            json!({ "path": "f", "edits": [edit] })
        );
        assert_eq!(
            prepare_edit_arguments(
                &json!({ "path": "f", "edits": [edit], "oldText": "c", "newText": "d" })
            ),
            json!({ "path": "f", "edits": [edit, { "oldText": "c", "newText": "d" }] })
        );
        assert_eq!(
            prepare_edit_arguments(&json!({ "path": "f", "edits": "not json" })),
            json!({ "path": "f", "edits": "not json" })
        );
    }

    /// Edits sent as a JSON string nested 100,000 levels deep, repaired on a thread with a 2 MiB stack: an array
    /// becomes the edits, also before a top-level `oldText`/`newText` pair, and an object that is no edit leaves the
    /// string as it is, as upstream's repair does. The schema check refuses the deep edits (tools/harness/tool.rs
    /// compares that with upstream).
    #[test]
    fn edits_sent_as_a_json_string_nested_100_000_levels_deep_are_repaired_as_upstream() {
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(|| {
                let deep = format!("{}{}", "[".repeat(100_000), "]".repeat(100_000));
                let repaired = prepare_edit_arguments(&json!({ "path": "f", "edits": deep }));
                assert_eq!(pi_js::depth::depth_of(&repaired), 100_001);
                pi_js::drop_deep(repaired);
                let repaired = prepare_edit_arguments(
                    &json!({ "path": "f", "edits": deep, "oldText": "c", "newText": "d" }),
                );
                assert_eq!(
                    repaired.as_object().unwrap().keys().collect::<Vec<_>>(),
                    ["path", "edits"]
                );
                assert_eq!(repaired["edits"].as_array().unwrap().len(), 2);
                assert_eq!(pi_js::depth::depth_of(&repaired), 100_001);
                pi_js::drop_deep(repaired);
                let object = format!("{}null{}", "{\"a\":".repeat(100_000), "}".repeat(100_000));
                let input = json!({ "path": "f", "edits": object });
                assert_eq!(prepare_edit_arguments(&input), input);
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[tokio::test]
    async fn edits_a_file_and_keeps_bom_and_crlf() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("edit.txt"), "\u{FEFF}one\r\ntwo\r\n").unwrap();
        let env = LocalEnv::new("local", dir.path());
        let api = RecordingApi::new(Some(env));
        let tool = create_edit_tool();
        let result = (tool.execute)(
            json!({ "path": "edit.txt", "edits": [{ "oldText": "two", "newText": "TWO" }] }),
            api,
            BACKGROUND_CONTEXT.clone(),
        )
        .await
        .unwrap();
        assert_eq!(
            text_output(&result),
            "Successfully replaced 1 block(s) in edit.txt."
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("edit.txt")).unwrap(),
            "\u{FEFF}one\r\nTWO\r\n"
        );
        let ToolReturn::Result(result) = result else {
            unreachable!()
        };
        assert_eq!(
            result.details,
            Some(json!({
                "diff": " 1 one\n-2 two\n+2 TWO",
                "patch": "--- edit.txt\n+++ edit.txt\n@@ -1,2 +1,2 @@\n one\n-two\n+TWO\n",
                "firstChangedLine": 2,
            }))
        );
    }

    #[tokio::test]
    async fn reports_missing_files_with_their_error_code() {
        let dir = tempfile::tempdir().unwrap();
        let api = RecordingApi::new(Some(LocalEnv::new("local", dir.path())));
        let error = (create_edit_tool().execute)(
            json!({ "path": "missing.txt", "edits": [{ "oldText": "a", "newText": "b" }] }),
            api.clone(),
            BACKGROUND_CONTEXT.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Could not edit file: missing.txt. Error code: not_found."
        );
        let error = (create_edit_tool().execute)(
            json!({ "path": "missing.txt", "edits": [] }),
            api,
            BACKGROUND_CONTEXT.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "Edit tool input is invalid. edits must contain at least one replacement."
        );
    }
}
