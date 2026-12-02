//! Port of packages/durable/test/env-node-list-race.test.ts at upstream 0b251093e.
//!
//! Upstream mocks `node:fs/promises` so that a one-shot callback runs right before the `lstat` of one path. Rust gives
//! the environment a `before_lstat` test hook instead (`NodeTestHooks`, env/node.rs), which only this environment
//! sees.

use std::sync::Arc;

use chord::context::BACKGROUND_CONTEXT;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_durable::env::FileSystem;
use pi_durable::env::node::{NodeExecutionEnv, NodeExecutionEnvOptions, NodeTestHooks};

mod nodeexecutionenv_listdir_under_concurrent_changes {
    use super::*;

    #[tokio::test]
    async fn leaves_out_an_entry_removed_between_enumeration_and_lstat() {
        let dir = tempfile::Builder::new()
            .prefix("pi-durable-list-race-")
            .tempdir()
            .unwrap();
        let root = dir.path().to_str().unwrap().to_owned();
        std::fs::write(dir.path().join("doc-1.jsonl"), "kept\n").unwrap();
        std::fs::write(dir.path().join("doc-2.jsonl.reclaim"), "replacement\n").unwrap();
        // A writer replaces a sidecar: the reclaim file is renamed over its target after the reader enumerated it.
        let race_path = format!("{root}/doc-2.jsonl.reclaim");
        let target = format!("{root}/doc-2.jsonl");
        let before_lstat: Arc<Mutex<Option<(String, String)>>> =
            Arc::new(Mutex::new(Some((race_path.clone(), target))));
        let hook = Arc::clone(&before_lstat);
        let hooks = NodeTestHooks {
            before_lstat: Some(Arc::new(move |path: &str| {
                let rename = {
                    let mut pending = hook.lock();
                    match pending.as_ref() {
                        Some((race, _)) if race == path => pending.take(),
                        _ => None,
                    }
                };
                async move {
                    if let Some((source, destination)) = rename {
                        tokio::fs::rename(source, destination).await.unwrap();
                    }
                }
                .boxed()
            })),
            ..NodeTestHooks::default()
        };

        let env = NodeExecutionEnv::new(NodeExecutionEnvOptions {
            cwd: root,
            ..NodeExecutionEnvOptions::default()
        })
        .with_test_hooks(hooks);
        let entries = env.list_dir(".", &BACKGROUND_CONTEXT).await.unwrap();

        assert!(before_lstat.lock().is_none());
        let names: Vec<&str> = entries.iter().map(|entry| entry.name.as_str()).collect();
        assert_eq!(names, ["doc-1.jsonl"]);
    }
}
