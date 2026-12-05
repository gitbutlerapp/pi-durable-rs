//! Port of packages/durable/test/env-node-spill.test.ts at upstream 867444aa6.
//!
//! Upstream mocks `node:fs` so that the spill stream has a high-water mark of one byte and delays every write by
//! 600 ms, and counts the writes the stream refused. Rust gives the environment a `before_spill_write` test hook
//! (`NodeTestHooks`, env/node.rs) that delays every spill write by 600 ms while `exec` awaits it, and counts the
//! writes that waited.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chord::context::{BACKGROUND_CONTEXT, Context};
use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions, NodeTestHooks};
use pi_durable::env::{FileSystem, Shell, ShellExecOptions, ShellOutputInfo, ShellSpillOptions};

// Longer than the shell's post-exit stdio grace period plus the descendant's delayed write.
const SPILL_WRITE_DELAY_MS: u64 = 600;

mod nodeexecutionenv_spill_backpressure {
    use super::*;

    #[cfg_attr(windows, ignore = "upstream-skips: runs on POSIX systems only")]
    #[tokio::test]
    async fn keeps_inherited_stdio_open_past_the_exit_grace_period_while_a_spill_write_is_pending()
    {
        // The case's hang guard, vitest's testTimeout (120 s).
        tokio::time::timeout(Duration::from_millis(120_000), async {
            let root = tempfile::Builder::new()
                .prefix("pi-durable-env-spill-")
                .tempdir()
                .unwrap();
            let rejected_writes = Arc::new(AtomicUsize::new(0));
            let counter = Arc::clone(&rejected_writes);
            let hooks = NodeTestHooks {
                before_spill_write: Some(Arc::new(move || {
                    counter.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(SPILL_WRITE_DELAY_MS)).boxed()
                })),
                ..NodeTestHooks::default()
            };
            let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
                cwd: root.path().to_str().unwrap().to_owned(),
                ..NodeExecutionEnvOptions::default()
            })
            .with_test_hooks(hooks);
            // The shell exits after the first chunk crosses the spill threshold and backpressures the spill. A
            // background descendant retains stdout and writes after the post-exit grace period. Without the
            // pending-spill guard, settlement destroys stdout before that descendant output is read.
            let command = "printf '%020d' 0 | tr 0 a; (sleep 0.2; printf '%01000d' 0 | tr 0 b) &";

            let output = Arc::new(Mutex::new(String::new()));
            let sink = Arc::clone(&output);
            let result = env
                .exec(
                    command.into(),
                    Some(ShellExecOptions {
                        spill: Some(ShellSpillOptions {
                            after_bytes: 10.0,
                            after_lines: 10.0,
                        }),
                        on_output: Some(Arc::new(
                            move |text: &str, _: &Context, _: &ShellOutputInfo| {
                                sink.lock().push_str(text);
                                Ok(())
                            },
                        )),
                        ..ShellExecOptions::default()
                    }),
                    &BACKGROUND_CONTEXT,
                )
                .await
                .unwrap();

            assert!(rejected_writes.load(Ordering::SeqCst) > 0);
            assert_eq!(output.lock().len(), 1020);
            let spill_path = result.spill_path.expect("a spill path");
            let spilled = env
                .read_text_file(&spill_path, &BACKGROUND_CONTEXT)
                .await
                .unwrap();
            let _ = std::fs::remove_dir_all(std::path::Path::new(&spill_path).parent().unwrap());
            assert_eq!(spilled, format!("{}{}", "a".repeat(20), "b".repeat(1000)));
        })
        .await
        .expect("finishes within 10 seconds");
    }
}
