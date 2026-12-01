# Audit of ai-models-schema at 60c197ed4

AUDIT: findings
FINDINGS:
- [format-differs] crates/pi-ai/src/utils/model_operations.rs:104 and :126: upstream `imageErrorResult` and `classifierErrorResult` set `errorMessage` to `error.message` for an Error, which is `""` when the message is empty, and to `String(error)` for anything else; Rust uses `format_thrown_value(error)`, which falls back to the error's name (`"Error"`, `"ModelsError"`, `"AbortError"`) when the message is empty, so the `errorMessage` in the `AssistantImages`/`ClassifierResult` JSON differs for an error with an empty message. The deviation note at lines 6-7 ("its message is `error.message`, as `format_thrown_value` gives it") is wrong for that case. Use `error.to_string()` to match upstream.
