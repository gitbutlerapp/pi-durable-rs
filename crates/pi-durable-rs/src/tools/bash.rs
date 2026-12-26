use std::sync::{Arc, LazyLock};

use futures::FutureExt;
use futures::future::BoxFuture;
use indexmap::IndexMap;
use pi_durable_rs_chord::context::Context;
use pi_durable_rs_chord::json::JsonValue;
use pi_durable_rs_chord::output::sanitize_output;
use pi_durable_rs_js::{AbortReason, Utf8Decoder};
use pi_durable_rs_schema::builders::{bool, num, obj, opt, str};
use serde::{Deserialize, Serialize};

use crate::env::{
    BinaryReader, ErrorCause, ExecCommand, ExecutionEnv, ExecutionErrorCode, ExitedProcess,
    ShellExecOptions, ShellExecResult, ShellSpillOptions,
};
use crate::errors::error_message;
use crate::harness::define::define_tool;
use crate::harness::types::{
    OutputChunk, OutputRetain, ToolCaller, ToolDiagnostic, ToolDiagnosticSeverity,
    ToolExecutionApi, ToolExecutionResult, ToolOutputLimits, ToolRegistration, ToolReturn,
};
use crate::tools::env::{ToolError, require_env};
use crate::truncate::{TextLimits, format_limit};

/// The error `api.output()` threw out of `onOutput`, as the cause of the environment's `callback_error`.
#[derive(Debug)]
struct OutputFailed(AbortReason);

impl std::fmt::Display for OutputFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&error_message(&self.0))
    }
}

impl std::error::Error for OutputFailed {}

const MAX_TIMEOUT_SECONDS: f64 = 2_147_483_647.0 / 1000.0;

// Open objects, as the tools accepted extra arguments when their schemas were TypeBox's.
static BASH_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([
        (
            "command",
            str().description("Bash command to execute").into(),
        ),
        (
            "timeout",
            opt(num().description("Timeout in seconds (optional, no default timeout)")).into(),
        ),
    ])
    .open()
    .into_value()
});

static POWERSHELL_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([
        (
            "command",
            str().description("PowerShell command to execute").into(),
        ),
        (
            "timeout",
            opt(num().description("Timeout in seconds (optional, no default timeout)")).into(),
        ),
    ])
    .open()
    .into_value()
});

/// What a program that calls `bash` or `powershell` receives.
static SHELL_STRUCTURED_OUTPUT_SCHEMA: LazyLock<JsonValue> = LazyLock::new(|| {
    obj([
        (
            "output",
            str()
                .description("Combined stdout and stderr, whole up to 1 MiB (or the tool's own byte limit, when higher). Longer output keeps its start and end around an omission marker; when the full output's file cannot be read, only its end.")
                .into(),
        ),
        (
            "truncated",
            bool()
                .description("Whether `output` omits part of the command's output")
                .into(),
        ),
        (
            "fullOutputPath",
            opt(str().description("File with the complete output, when it was spilled")).into(),
        ),
        ("exitCode", num().into()),
    ])
    .open()
    .into_value()
});

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BashToolInput {
    pub command: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
}

pub type PowerShellToolInput = BashToolInput;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShellStructuredOutput {
    pub output: String,
    pub truncated: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub full_output_path: Option<String>,
    pub exit_code: i32,
}

/// A command about to run, which `prepare` may change: the script, its working directory and environment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BashExecution {
    pub command: String,
    pub cwd: String,
    pub env: IndexMap<String, String>,
    pub inherit_env: bool,
}

pub type BashPrepare = Arc<
    dyn Fn(
            BashExecution,
            Arc<dyn ToolExecutionApi>,
            Context,
        ) -> BoxFuture<'static, Result<BashExecution, AbortReason>>
        + Send
        + Sync,
>;

/// The most output a shell call returns to the model, as its retained tail; past either, the whole output is spilled to
/// a file, from which a call another tool makes gets more, up to 1 MiB or `max_bytes`, whichever is higher.
/// [`BashToolOptions`] and [`PowerShellToolOptions`] carry the same fields.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShellOutputOptions {
    /// Default `DEFAULT_MAX_LINES`.
    pub max_lines: Option<usize>,
    /// Default `DEFAULT_MAX_BYTES`.
    pub max_bytes: Option<usize>,
}

#[derive(Clone, Default)]
pub struct BashToolOptions {
    pub command_prefix: Option<String>,
    pub prepare: Option<BashPrepare>,
    /// Default `DEFAULT_MAX_LINES`.
    pub max_lines: Option<usize>,
    /// Default `DEFAULT_MAX_BYTES`.
    pub max_bytes: Option<usize>,
}

#[derive(Clone, Default)]
pub struct PowerShellToolOptions {
    /// Lines run before each command.
    pub command_prefix: Option<String>,
    pub prepare: Option<BashPrepare>,
    /// PowerShell programs to try in order; default `pwsh`, then `powershell`. A program that cannot start is skipped.
    pub programs: Option<Vec<String>>,
    /// Default `DEFAULT_MAX_LINES`.
    pub max_lines: Option<usize>,
    /// Default `DEFAULT_MAX_BYTES`.
    pub max_bytes: Option<usize>,
}

/// What a shell tool's description says of its output.
fn output_line(limits: TextLimits) -> String {
    format!(
        "The output you see is truncated to last {} lines or {} (whichever is hit first). If truncated, full output is saved to a temp file.",
        limits.max_lines,
        format_limit(limits.max_bytes)
    )
}

/// A shell tool's output limits: `limits`, the tail retained.
fn output_limits(limits: TextLimits) -> ToolOutputLimits {
    ToolOutputLimits {
        max_bytes: Some(limits.max_bytes as f64),
        max_lines: Some(limits.max_lines as f64),
        retain: Some(OutputRetain::Tail),
    }
}

fn validate_timeout(timeout: Option<f64>) -> Result<(), AbortReason> {
    let Some(timeout) = timeout else {
        return Ok(());
    };
    if !timeout.is_finite() || timeout <= 0.0 {
        return Err(ToolError::new("Invalid timeout: must be a finite number of seconds").into());
    }
    if timeout > MAX_TIMEOUT_SECONDS {
        return Err(ToolError::new(format!(
            "Invalid timeout: maximum is {} seconds",
            pi_durable_rs_js::number_to_string(MAX_TIMEOUT_SECONDS)
        ))
        .into());
    }
    Ok(())
}

/// The execution of one call: the command with its prefix, in the environment's working directory, then `prepare`.
async fn prepare_execution(
    command: &str,
    command_prefix: Option<&str>,
    prepare: Option<&BashPrepare>,
    api: &Arc<dyn ToolExecutionApi>,
    context: &Context,
) -> Result<BashExecution, AbortReason> {
    let execution = BashExecution {
        command: match command_prefix {
            Some(prefix) if !prefix.is_empty() => format!("{prefix}\n{command}"),
            _ => command.to_owned(),
        },
        cwd: require_env(&**api)?.cwd().to_owned(),
        env: IndexMap::new(),
        inherit_env: true,
    };
    match prepare {
        Some(prepare) => prepare(execution, api.clone(), context.clone()).await,
        None => Ok(execution),
    }
}

/// Run each command form in turn until one starts, streaming output to `api.output()` within the retained window, and
/// turn the result into the tool's result: a spill diagnostic, an error result for a nonzero exit, and a thrown error
/// for a failure such as a timeout. The structured output has the output for programs ([`program_output`]) and the exit
/// code.
async fn run_command(
    commands: Vec<ExecCommand>,
    execution: &BashExecution,
    timeout: Option<f64>,
    limits: TextLimits,
    api: &Arc<dyn ToolExecutionApi>,
    context: &Context,
) -> Result<ToolReturn, AbortReason> {
    let env = require_env(&**api)?;
    let mut result = None;
    for command in commands {
        let output_api = api.clone();
        let options = ShellExecOptions {
            cwd: Some(execution.cwd.clone()),
            env: Some(execution.env.clone()),
            inherit_env: Some(execution.inherit_env),
            timeout,
            on_output: Some(Arc::new(move |text, _context, info| {
                // A failed `api.output()` fails `onOutput`, and the environment fails `exec` with the message
                // (`callback_error`).
                output_api
                    .output(OutputChunk::Text(text), info.skipped)
                    .map_err(|error| Arc::new(OutputFailed(error)) as ErrorCause)
            })),
            spill: Some(ShellSpillOptions {
                after_bytes: limits.max_bytes as f64,
                after_lines: limits.max_lines as f64,
            }),
            // An environment may then omit output outside the retained tail and report the omission.
            window: api.output_window(),
        };
        let attempt = env.exec(command, Some(options), context).await;
        // A program that could not start produced no output; the next form may.
        let spawn_error =
            matches!(&attempt, Err(error) if error.code == ExecutionErrorCode::SpawnError);
        result = Some(attempt);
        if !spawn_error {
            break;
        }
    }
    let Some(result) = result else {
        return Err(ToolError::new("No command to run").into());
    };
    let spill_path = match &result {
        Ok(value) => value.spill_path.clone(),
        Err(error) => error.spill_path.clone(),
    };
    if let Some(spill_path) = &spill_path {
        api.diagnostic(ToolDiagnostic {
            severity: ToolDiagnosticSeverity::Info,
            code: Some("full_output".to_owned()),
            message: format!("Full output: {spill_path}"),
            key_order: Default::default(),
        })?;
    }
    let ShellExecResult { exit_code, .. } = match result {
        Ok(value) => value,
        Err(error) => {
            let aborted = context
                .abort_signal()
                .is_some_and(|signal| signal.aborted());
            if error.code == ExecutionErrorCode::Aborted && aborted {
                return Err(AbortReason::error(error));
            }
            if error.code == ExecutionErrorCode::Timeout {
                return Err(ToolError::new(timeout_message(timeout, error.exited)).into());
            }
            if error.code == ExecutionErrorCode::Aborted {
                return Err(ToolError::new("Command aborted").into());
            }
            return Err(AbortReason::error(error));
        }
    };
    let output = program_output(&*env, spill_path.as_deref(), &**api, context).await?;
    let structured_output = ShellStructuredOutput {
        output: output.text,
        truncated: output.truncated,
        full_output_path: spill_path,
        exit_code,
    };
    let structured_output =
        Some(serde_json::to_value(structured_output).expect("shell structured output is JSON"));
    if exit_code == 0 {
        return Ok(ToolReturn::Result(ToolExecutionResult {
            structured_output,
            ..ToolExecutionResult::default()
        }));
    }
    let exited = ToolDiagnostic {
        severity: ToolDiagnosticSeverity::Error,
        code: Some("exit_code".to_owned()),
        message: format!("Command exited with code {exit_code}"),
        key_order: Default::default(),
    };
    Ok(ToolReturn::Result(ToolExecutionResult {
        structured_output,
        is_error: Some(true),
        diagnostics: Some(vec![exited]),
        ..ToolExecutionResult::default()
    }))
}

struct ProgramOutput {
    text: String,
    truncated: bool,
}

/// The most bytes of the spill file a program gets; more when the model's limit is higher, so it never gets less.
const PROGRAM_OUTPUT_BYTES: f64 = 1024.0 * 1024.0;

/// The output for `structured_output`: the retained tail, or, when that dropped something and another tool made the
/// call, what the spill file holds. No program reads the value of a model's call, so those calls don't pay for the
/// read. A wrapper that transforms the output unsets `output_window`; the file holds the text before its transform, so
/// the tail stands then, as it does when the file cannot be read: the command ran, and its result must not be lost to
/// that.
async fn program_output(
    env: &dyn ExecutionEnv,
    spill_path: Option<&str>,
    api: &dyn ToolExecutionApi,
    context: &Context,
) -> Result<ProgramOutput, AbortReason> {
    let retained = api.retained_output()?;
    let tail = ProgramOutput {
        text: retained.text,
        truncated: retained.truncated,
    };
    let (true, Some(spill_path), ToolCaller::Tools, Some(window)) = (
        tail.truncated,
        spill_path,
        api.caller(),
        api.output_window(),
    ) else {
        return Ok(tail);
    };
    let max_bytes = PROGRAM_OUTPUT_BYTES.max(window.max_bytes) as u64;
    let spilled = read_spill(env, spill_path, max_bytes, context).await;
    // An abort fails the read too; it ends the call, which must not reach `after_tool` as a success.
    if let Some(signal) = context.abort_signal() {
        signal.throw_if_aborted()?;
    }
    Ok(spilled.unwrap_or(tail))
}

/// The spilled output, sanitized like the retained one: whole within `max_bytes`, else its first and last halves of
/// that around a marker. `None` when the file cannot be read, or not all that is asked of it.
async fn read_spill(
    env: &dyn ExecutionEnv,
    path: &str,
    max_bytes: u64,
    context: &Context,
) -> Option<ProgramOutput> {
    let reader = env.open_binary_reader(path, None, context).await.ok()?;
    let output = read_opened_spill(&*reader, max_bytes, context).await;
    reader.close(context).await;
    output
}

async fn read_opened_spill(
    reader: &dyn BinaryReader,
    max_bytes: u64,
    context: &Context,
) -> Option<ProgramOutput> {
    let size = reader.info(context).await.ok()?.size;
    if size <= max_bytes {
        let whole = read_all(reader, 0, size, context).await?;
        return Some(ProgramOutput {
            text: sanitize_output(&decode_all(Utf8Decoder::new(), &whole)),
            truncated: false,
        });
    }
    let half = max_bytes / 2;
    let head = read_all(reader, 0, half, context).await?;
    let tail = read_all(reader, size - half, half, context).await?;
    // A character cut by the tail's start: at most three continuation bytes, though output that is not UTF-8 may have
    // any number in a row. The head's decoder holds back the one its end cuts, which `omitted` leaves uncounted.
    let cut = tail
        .iter()
        .take(3)
        .take_while(|&&byte| byte & 0xc0 == 0x80)
        .count();
    let first = sanitize_output(&Utf8Decoder::new().decode(&head));
    let last = sanitize_output(&decode_all(Utf8Decoder::keeping_bom(), &tail[cut..]));
    let omitted = size - 2 * half + cut as u64;
    Some(ProgramOutput {
        text: format!("{first}\n\n[... {omitted} bytes omitted ...]\n\n{last}"),
        truncated: true,
    })
}

/// Exactly `length` bytes at `offset`; `None` on a failure, or when the file ends before, cut since its size was read.
async fn read_all(
    reader: &dyn BinaryReader,
    offset: u64,
    length: u64,
    context: &Context,
) -> Option<Vec<u8>> {
    let bytes = reader
        .read(offset as f64, length as f64, context)
        .await
        .ok()?;
    (bytes.len() as u64 == length).then_some(bytes)
}

/// The text of `bytes` as one whole stream.
fn decode_all(mut decoder: Utf8Decoder, bytes: &[u8]) -> String {
    let mut text = decoder.decode(bytes);
    text.push_str(&decoder.finish());
    text
}

/// A timeout's message. When the shell had exited before the deadline, it gives the shell's exit code, so a command that
/// finished and failed is not taken for a slow one: only background processes kept writing to its output.
fn timeout_message(timeout: Option<f64>, exited: Option<ExitedProcess>) -> String {
    let timeout = timeout.map_or_else(
        || "undefined".to_owned(),
        pi_durable_rs_js::number_to_string,
    );
    let timed_out = format!("Command timed out after {timeout} seconds");
    let Some(ExitedProcess {
        exit_code,
        after_ms,
    }) = exited
    else {
        return timed_out;
    };
    let after_seconds = pi_durable_rs_js::number_to_string((after_ms / 100.0).round() / 10.0);
    format!(
        "{timed_out}. The shell exited with code {exit_code} after {after_seconds} seconds, but background processes it started kept writing output until the timeout."
    )
}

fn read_input(args: JsonValue) -> Result<BashToolInput, AbortReason> {
    pi_durable_rs_js::from_value(args)
        .map_err(|error| AbortReason::error(ToolError::new(error.to_string())))
}

/// Runs a command through the environment's shell. Its output streams to `api.output()`, where the Harness keeps the
/// tail within the limits (`options.max_lines` and `options.max_bytes`; the defaults without them); the result content
/// is that retained output. The retained window goes to the environment, which may omit output outside it and report
/// how much it omitted, so dropped counts stay exact. Output beyond the limits is spilled to a file whose path is
/// reported as a diagnostic. A nonzero exit is an error result with the exit code; a timeout throws, which makes an
/// error result that still carries the output and diagnostics.
pub fn create_bash_tool(options: Option<BashToolOptions>) -> ToolRegistration {
    let options = options.unwrap_or_default();
    let limits = TextLimits::of(options.max_lines, options.max_bytes);
    define_tool(ToolRegistration {
        name: "bash".to_owned(),
        description: format!(
            "Execute a bash command in the current working directory. Returns combined stdout and stderr. {} Optionally provide a timeout in seconds.",
            output_line(limits)
        ),
        parameters: BASH_SCHEMA.clone(),
        constrained_sampling: None,
        namespace: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: Some(SHELL_STRUCTURED_OUTPUT_SCHEMA.clone()),
        subject: None,
        callers: None,
        deferred: false,
        output_limits: Some(output_limits(limits)),
        execute: Arc::new(move |args, api, context| {
            let options = options.clone();
            async move {
                let args = read_input(args)?;
                validate_timeout(args.timeout)?;
                let execution = prepare_execution(
                    &args.command,
                    options.command_prefix.as_deref(),
                    options.prepare.as_ref(),
                    &api,
                    &context,
                )
                .await?;
                let commands = vec![ExecCommand::Shell(execution.command.clone())];
                run_command(commands, &execution, args.timeout, limits, &api, &context).await
            }
            .boxed()
        }),
        cancel: None,
    })
}

/// Output in UTF-8 whatever the console's code page, as the coding agent's `powershell` tool does.
const UTF8_OUTPUT: &str = "try { [Console]::OutputEncoding=[System.Text.Encoding]::UTF8 } catch {}";
const POWERSHELL_ARGS: [&str; 5] = [
    "-NoProfile",
    "-NonInteractive",
    "-ExecutionPolicy",
    "Bypass",
    "-Command",
];

/// Runs a PowerShell command, like `bash` but through PowerShell instead of the environment's shell: `pwsh` (PowerShell
/// 7), else Windows PowerShell, started directly with the command as an argument, so no other shell parses it.
/// PowerShell 7 telemetry is off unless `prepare` set `POWERSHELL_TELEMETRY_OPTOUT`.
pub fn create_power_shell_tool(options: Option<PowerShellToolOptions>) -> ToolRegistration {
    let options = options.unwrap_or_default();
    let programs = options
        .programs
        .clone()
        .unwrap_or_else(|| vec!["pwsh".to_owned(), "powershell".to_owned()]);
    let limits = TextLimits::of(options.max_lines, options.max_bytes);
    define_tool(ToolRegistration {
        name: "powershell".to_owned(),
        description: format!(
            "Execute a PowerShell command in the current working directory. Returns combined stdout and stderr. {} Optionally provide a timeout in seconds.",
            output_line(limits)
        ),
        parameters: POWERSHELL_SCHEMA.clone(),
        constrained_sampling: None,
        namespace: None,
        replay: None,
        execution_mode: None,
        prepare_arguments: None,
        structured_output_schema: Some(SHELL_STRUCTURED_OUTPUT_SCHEMA.clone()),
        subject: None,
        callers: None,
        deferred: false,
        output_limits: Some(output_limits(limits)),
        execute: Arc::new(move |args, api, context| {
            let options = options.clone();
            let programs = programs.clone();
            async move {
                let args = read_input(args)?;
                validate_timeout(args.timeout)?;
                let execution = prepare_execution(
                    &args.command,
                    options.command_prefix.as_deref(),
                    options.prepare.as_ref(),
                    &api,
                    &context,
                )
                .await?;
                let script = format!("{UTF8_OUTPUT}\n{}", execution.command);
                let commands = programs
                    .iter()
                    .map(|program| {
                        let mut command = vec![program.clone()];
                        command.extend(POWERSHELL_ARGS.iter().map(|arg| (*arg).to_owned()));
                        command.push(script.clone());
                        ExecCommand::Direct(command)
                    })
                    .collect();
                // pwsh spends ~25 ms of every start on telemetry, and this starts one per command.
                let mut env =
                    IndexMap::from([("POWERSHELL_TELEMETRY_OPTOUT".to_owned(), "1".to_owned())]);
                env.extend(execution.env);
                let execution = BashExecution { env, ..execution };
                run_command(commands, &execution, args.timeout, limits, &api, &context).await
            }
            .boxed()
        }),
        cancel: None,
    })
}

#[cfg(test)]
mod tests {
    use pi_durable_rs_chord::context::BACKGROUND_CONTEXT;
    use serde_json::json;

    use super::*;
    use crate::tools::env::testing::{LocalEnv, RecordingApi};

    fn result(value: ToolReturn) -> ToolExecutionResult {
        match value {
            ToolReturn::Result(result) => result,
            ToolReturn::Park(_) => panic!("parked"),
        }
    }

    #[test]
    fn description_names_the_default_limits() {
        assert!(create_bash_tool(None).description.contains(
            "The output you see is truncated to last 2000 lines or 50KB (whichever is hit first)."
        ));
    }

    #[tokio::test]
    async fn rejects_invalid_timeouts() {
        let dir = tempfile::tempdir().unwrap();
        let api = RecordingApi::new(Some(LocalEnv::new("local", dir.path())));
        for (timeout, message) in [
            (
                json!(0),
                "Invalid timeout: must be a finite number of seconds",
            ),
            (
                json!(-1),
                "Invalid timeout: must be a finite number of seconds",
            ),
            (
                json!(3_000_000),
                "Invalid timeout: maximum is 2147483.647 seconds",
            ),
        ] {
            let error = (create_bash_tool(None).execute)(
                json!({ "command": "echo hi", "timeout": timeout }),
                api.clone(),
                BACKGROUND_CONTEXT.clone(),
            )
            .await
            .unwrap_err();
            assert_eq!(error.to_string(), message);
        }
    }

    #[tokio::test]
    async fn runs_with_prefix_and_prepare_and_reports_exit_codes() {
        let dir = tempfile::tempdir().unwrap();
        let api = RecordingApi::new(Some(LocalEnv::new("local", dir.path())));
        let prepare: BashPrepare = Arc::new(|mut execution, _api, _context| {
            async move {
                execution
                    .env
                    .insert("GREETING".to_owned(), "hello".to_owned());
                Ok(execution)
            }
            .boxed()
        });
        let tool = create_bash_tool(Some(BashToolOptions {
            command_prefix: Some("PREFIX=from-prefix".to_owned()),
            prepare: Some(prepare),
            ..BashToolOptions::default()
        }));
        let ok = result(
            (tool.execute)(
                json!({ "command": "echo $GREETING $PREFIX" }),
                api.clone(),
                BACKGROUND_CONTEXT.clone(),
            )
            .await
            .unwrap(),
        );
        assert_eq!(
            ok.structured_output,
            Some(json!({ "output": "hello from-prefix\n", "truncated": false, "exitCode": 0 }))
        );
        assert_eq!(ok.is_error, None);

        let api = RecordingApi::new(Some(LocalEnv::new("local", dir.path())));
        let failed = result(
            (create_bash_tool(None).execute)(
                json!({ "command": "echo out; exit 3" }),
                api,
                BACKGROUND_CONTEXT.clone(),
            )
            .await
            .unwrap(),
        );
        assert_eq!(failed.is_error, Some(true));
        assert_eq!(
            failed.diagnostics,
            Some(vec![ToolDiagnostic {
                severity: ToolDiagnosticSeverity::Error,
                code: Some("exit_code".to_owned()),
                message: "Command exited with code 3".to_owned(),
                key_order: Default::default(),
            }])
        );
        assert_eq!(failed.structured_output.unwrap()["exitCode"], json!(3));
    }

    #[tokio::test]
    async fn powershell_skips_programs_that_cannot_start() {
        let dir = tempfile::tempdir().unwrap();
        let api = RecordingApi::new(Some(LocalEnv::new("local", dir.path())));
        let tool = create_power_shell_tool(Some(PowerShellToolOptions {
            programs: Some(vec![
                "/nonexistent/pwsh".to_owned(),
                "/nonexistent/powershell".to_owned(),
            ]),
            ..PowerShellToolOptions::default()
        }));
        let error = (tool.execute)(
            json!({ "command": "Write-Output hi" }),
            api,
            BACKGROUND_CONTEXT.clone(),
        )
        .await
        .unwrap_err();
        let error = error.downcast_ref::<crate::env::ExecutionError>().unwrap();
        assert_eq!(error.code, ExecutionErrorCode::SpawnError);
    }

    #[tokio::test]
    async fn a_timeout_throws_with_the_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let api = RecordingApi::new(Some(LocalEnv::new("local", dir.path())));
        let error = (create_bash_tool(None).execute)(
            json!({ "command": "sleep 5", "timeout": 0.1 }),
            api,
            BACKGROUND_CONTEXT.clone(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.to_string(), "Command timed out after 0.1 seconds");
    }
}
