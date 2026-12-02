//! Port of packages/durable/src/tools/file-mutation-queue.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - The tail of each chain is a shared future; releasing the slot is a guard's drop, so a mutation whose future is
//!   dropped (Rust's cancellation, which a promise has no counterpart of) still lets the next one run, after the
//!   previous one, as upstream's `finally` does.
//! - A failed environment call (`getOrThrow`) returns its `FileError` in an [`AbortReason`].

use std::collections::HashMap;
use std::future::Future;
use std::sync::LazyLock;

use chord::context::Context;
use futures::FutureExt;
use futures::future::{BoxFuture, Shared};
use parking_lot::Mutex;
use pi_js::AbortReason;

use crate::env::{ExecutionEnv, FileErrorCode};

type Tail = Shared<BoxFuture<'static, ()>>;

/// Tail of the mutation chain of each file, keyed by file system id and canonical path.
static QUEUES: LazyLock<Mutex<HashMap<String, Tail>>> = LazyLock::new(Default::default);

async fn mutation_key(
    env: &dyn ExecutionEnv,
    path: &str,
    context: &Context,
) -> Result<String, AbortReason> {
    let absolute_path = env
        .absolute_path(path, context)
        .await
        .map_err(AbortReason::error)?;
    Ok(format!(
        "{}\0{}",
        env.id(),
        canonical(env, &absolute_path, context).await?
    ))
}

/// The canonical path; for a file that does not exist yet, its canonical parent joined with its name, so a `write` that
/// creates a file and a later mutation of it share one key even under a symlinked directory.
fn canonical<'a>(
    env: &'a dyn ExecutionEnv,
    absolute_path: &'a str,
    context: &'a Context,
) -> BoxFuture<'a, Result<String, AbortReason>> {
    async move {
        let error = match env.canonical_path(absolute_path, context).await {
            Ok(value) => return Ok(value),
            Err(error) => error,
        };
        if error.code == FileErrorCode::NotSupported {
            return Ok(absolute_path.to_owned());
        }
        if error.code != FileErrorCode::NotFound {
            return Err(AbortReason::error(error));
        }
        // The file system splits the path, so a name may contain characters that are separators elsewhere.
        let parent = env
            .join_path(&[absolute_path, ".."], context)
            .await
            .map_err(AbortReason::error)?;
        if parent == absolute_path || !absolute_path.starts_with(&parent) {
            return Ok(absolute_path.to_owned());
        }
        let separator = if parent.ends_with('/') || parent.ends_with('\\') {
            0
        } else {
            1
        };
        let name = absolute_path.get(parent.len() + separator..).unwrap_or("");
        let canonical_parent = canonical(env, &parent, context).await?;
        env.join_path(&[&canonical_parent, name], context)
            .await
            .map_err(AbortReason::error)
    }
    .boxed()
}

/// Releases a slot of the queue: resolves this call's part of the chain and drops the key once it is the last.
struct Release {
    key: String,
    tail: Tail,
    done: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for Release {
    fn drop(&mut self) {
        if let Some(done) = self.done.take() {
            let _ = done.send(());
        }
        let mut queues = QUEUES.lock();
        if queues
            .get(&self.key)
            .is_some_and(|tail| tail.ptr_eq(&self.tail))
        {
            queues.remove(&self.key);
        }
    }
}

/// Serialize `edit` and `write` mutations of one file within this process: same file system id and canonical path,
/// whichever environment object the call got. Other files, and other file systems, never wait. Concurrent calls on one
/// file run in the order their keys resolve. Not a lock against `bash` or other processes.
pub async fn with_file_mutation_queue<T, F, Fut>(
    env: &dyn ExecutionEnv,
    path: &str,
    f: F,
    context: &Context,
) -> Result<T, AbortReason>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<T, AbortReason>>,
{
    let key = mutation_key(env, path, context).await?;
    // Take the slot without awaiting, so no other call can take it in between.
    let (done, released) = tokio::sync::oneshot::channel::<()>();
    let (previous, release) = {
        let mut queues = QUEUES.lock();
        let previous = queues
            .get(&key)
            .cloned()
            .unwrap_or_else(|| futures::future::ready(()).boxed().shared());
        let tail = {
            let previous = previous.clone();
            async move {
                previous.await;
                let _ = released.await;
            }
            .boxed()
            .shared()
        };
        queues.insert(key.clone(), tail.clone());
        (
            previous,
            Release {
                key,
                tail,
                done: Some(done),
            },
        )
    };
    previous.await;
    let result = f().await;
    drop(release);
    result
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use chord::context::BACKGROUND_CONTEXT;

    use super::*;
    use crate::tools::env::testing::LocalEnv;

    #[tokio::test]
    async fn keys_a_missing_file_by_its_canonical_parent() {
        let dir = tempfile::tempdir().unwrap();
        let real = dir.path().join("real");
        std::fs::create_dir(&real).unwrap();
        std::os::unix::fs::symlink(&real, dir.path().join("link")).unwrap();
        let env = LocalEnv::new("local", dir.path());
        let through_link = mutation_key(&*env, "link/new.txt", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        let direct = mutation_key(&*env, "real/new.txt", &BACKGROUND_CONTEXT)
            .await
            .unwrap();
        assert_eq!(through_link, direct);
        let canonical_real = std::fs::canonicalize(&real).unwrap();
        assert_eq!(
            direct,
            format!(
                "local\0{}",
                canonical_real.join("new.txt").to_string_lossy()
            )
        );
    }

    #[tokio::test]
    async fn serializes_mutations_of_one_file_and_not_of_others() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.txt"), "a").unwrap();
        let env = LocalEnv::new("local", dir.path());
        let order = Arc::new(Mutex::new(Vec::new()));
        let (open, gate) = tokio::sync::oneshot::channel::<()>();

        let first = {
            let env = env.clone();
            let order = order.clone();
            tokio::spawn(async move {
                with_file_mutation_queue(
                    &*env,
                    "a.txt",
                    || async {
                        order.lock().push("first start");
                        let _ = gate.await;
                        order.lock().push("first end");
                        Ok::<_, AbortReason>(1)
                    },
                    &BACKGROUND_CONTEXT,
                )
                .await
            })
        };
        tokio::task::yield_now().await;
        while order.lock().is_empty() {
            tokio::task::yield_now().await;
        }
        let second = {
            let env = env.clone();
            let order = order.clone();
            tokio::spawn(async move {
                with_file_mutation_queue(
                    &*env,
                    "a.txt",
                    || async {
                        order.lock().push("second");
                        Ok::<_, AbortReason>(2)
                    },
                    &BACKGROUND_CONTEXT,
                )
                .await
            })
        };
        let other = with_file_mutation_queue(
            &*env,
            "b.txt",
            || async {
                order.lock().push("other");
                Ok::<_, AbortReason>(3)
            },
            &BACKGROUND_CONTEXT,
        )
        .await
        .unwrap();
        assert_eq!(other, 3);
        open.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap(), 1);
        assert_eq!(second.await.unwrap().unwrap(), 2);
        assert_eq!(
            *order.lock(),
            vec!["first start", "other", "first end", "second"]
        );
        assert!(
            !QUEUES
                .lock()
                .keys()
                .any(|key| key.contains(&*dir.path().to_string_lossy()))
        );
    }
}
