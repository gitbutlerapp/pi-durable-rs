use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use pi_durable_rs_ai::types::{TextContent, TextOrImageContent};
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_js::AbortReason;
use pi_durable_rs_schema::builders::{obj, str};
use serde::{Deserialize, Serialize};

use crate::harness::define::define_tool;
use crate::harness::types::{ToolExecutionApi, ToolExecutionResult, ToolRegistration, ToolReturn};
use crate::tools::env::{ToolError, require_env};
use crate::tools::file_mutation_queue::with_file_mutation_queue;
use crate::tools::path_utils::{path_subject, resolve_write_tool_path};

static WRITE_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([
        (
            "path",
            str()
                .description("Path to the file to write (relative or absolute)")
                .into(),
        ),
        (
            "content",
            str().description("Content to write to the file").into(),
        ),
    ])
    .open()
    .into_value()
});

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WriteToolInput {
    pub path: String,
    pub content: String,
}

fn aborted(context: &Context) -> bool {
    context
        .abort_signal()
        .is_some_and(|signal| signal.aborted())
}

async fn execute(
    args: JsonValue,
    api: Arc<dyn ToolExecutionApi>,
    context: Context,
) -> Result<ToolReturn, AbortReason> {
    let WriteToolInput { path, content } = pi_durable_rs_js::from_value(args)
        .map_err(|error| AbortReason::error(ToolError::new(error.to_string())))?;
    let env = require_env(&*api)?;
    let absolute_path = resolve_write_tool_path(&*env, &path, &context).await?;
    with_file_mutation_queue(
        &*env,
        &absolute_path,
        || async {
            if aborted(&context) {
                return Err(ToolError::new("Operation aborted").into());
            }
            env.write_file(&absolute_path, (&content).into(), &context)
                .await
                .map_err(AbortReason::error)?;
            if aborted(&context) {
                return Err(ToolError::new("Operation aborted").into());
            }
            Ok(ToolReturn::Result(ToolExecutionResult {
                output: Some(
                    vec![TextOrImageContent::Text(TextContent::new(format!(
                        "Successfully wrote to {path}"
                    )))]
                    .into(),
                ),
                ..ToolExecutionResult::default()
            }))
        },
        &context,
    )
    .await
}

pub fn create_write_tool() -> ToolRegistration {
    define_tool(ToolRegistration {
        name: "write".to_owned(),
        description: "Write content to a file. Creates the file if it doesn't exist, overwrites if it does. Automatically creates parent directories.".to_owned(),
        parameters: WRITE_SCHEMA.clone(),
        constrained_sampling: None,
        namespace: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: None,
        // A caller listing its calls (code mode) keeps the file, which its cut arguments may lose behind the content.
        subject: Some(Arc::new(|args, _| Ok(path_subject(args)))),
        callers: None,
        deferred: false,
        output_limits: None,
        execute: Arc::new(|args, api, context| execute(args, api, context).boxed()),
        cancel: None,
    })
}

#[cfg(test)]
mod tests {
    use pi_durable_rs_chord::context::{BACKGROUND_CONTEXT, with_cancel};
    use serde_json::json;

    use super::*;
    use crate::tools::env::testing::{LocalEnv, RecordingApi};

    #[test]
    fn schema_is_an_open_object() {
        assert_eq!(
            pi_durable_rs_js::stringify(&create_write_tool().parameters),
            r#"{"type":"object","properties":{"path":{"type":"string","description":"Path to the file to write (relative or absolute)"},"content":{"type":"string","description":"Content to write to the file"}},"required":["path","content"]}"#
        );
    }

    #[tokio::test]
    async fn writes_a_file_and_creates_parent_directories() {
        let dir = tempfile::tempdir().unwrap();
        let api = RecordingApi::new(Some(LocalEnv::new("local", dir.path())));
        let result = (create_write_tool().execute)(
            json!({ "path": "nested/dir/file.txt", "content": "hello" }),
            api,
            BACKGROUND_CONTEXT.clone(),
        )
        .await
        .unwrap();
        let ToolReturn::Result(result) = result else {
            panic!("parked")
        };
        assert_eq!(
            result.output,
            Some(
                vec![TextOrImageContent::Text(TextContent::new(
                    "Successfully wrote to nested/dir/file.txt"
                ))]
                .into()
            )
        );
        assert_eq!(
            std::fs::read_to_string(dir.path().join("nested/dir/file.txt")).unwrap(),
            "hello"
        );
    }

    #[tokio::test]
    async fn an_aborted_call_writes_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let api = RecordingApi::new(Some(LocalEnv::new("local", dir.path())));
        let cancel = with_cancel(&BACKGROUND_CONTEXT);
        cancel.cancel(None);
        let error = (create_write_tool().execute)(
            json!({ "path": "file.txt", "content": "hello" }),
            api,
            cancel.context.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "Operation aborted");
        assert!(!dir.path().join("file.txt").exists());
    }
}
