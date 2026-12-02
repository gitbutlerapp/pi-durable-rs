//! Guarantees the Rust port states for callers on other threads (crates/pi-durable/src/session/core_thread.rs and
//! session.rs), where upstream's come from JavaScript's single thread.

use std::sync::Arc;

use futures::FutureExt;
use futures::future::BoxFuture;
use pi_durable::types::Session;
use pi_js::AbortReason;

use crate::support::{
    Log, TestStorage, conversations, ctx, eventually, follow, new_session, on_threads, tagged,
    tags_of,
};

const CALLERS: usize = 6;

/// core_thread.rs:12-14, session.rs:13-16: a call from another thread enters the core as one task, and the calls of
/// one thread enter in the order it makes them; a job takes its place in line order at the call. Each caller makes
/// commits and line reads one after the other without awaiting in between; the line runs each caller's jobs in the
/// order it made them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_calls_of_one_thread_take_their_places_on_the_line_in_call_order() {
    const PER_CALLER: usize = 12;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(100, iteration + 61);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let jobs: Vec<BoxFuture<'static, Result<(), AbortReason>>> = (0..PER_CALLER)
                    .map(|i| {
                        let tag = format!("{k}.{i}");
                        if i % 2 == 1 {
                            let line = line.clone();
                            session.read_on_line(move |_| {
                                async move {
                                    line.lock().push(tag);
                                    Ok(())
                                }
                                .boxed()
                            })
                        } else {
                            tagged(&session, ids[k * PER_CALLER + i], tag, &line, None)
                                .map(|result| result.map(|_| ()))
                                .boxed()
                        }
                    })
                    .collect();
                for result in futures::future::join_all(jobs).await {
                    result.expect("the job resolves");
                }
            }
        })
        .await;
        let line = line.lock().clone();
        for k in 0..CALLERS {
            let order: Vec<usize> = line
                .iter()
                .filter_map(|tag| {
                    let (caller, i) = tag.split_once('.')?;
                    (caller.parse::<usize>().ok()? == k).then(|| i.parse().ok())?
                })
                .collect();
            assert_eq!(
                order,
                (0..PER_CALLER).collect::<Vec<_>>(),
                "iteration {iteration}: caller {k}"
            );
        }
        session.close(&ctx()).await.unwrap();
    }
}

/// session.rs:274-277, types.rs:2357-2358: a job runs in line order whether or not its caller polls the future the
/// call returned; dropping it does not withdraw the commit. Callers on several threads drop every commit future at
/// once; every commit runs, is published, and in line order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_runs_in_line_order_whether_or_not_its_caller_polls_it() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(200, iteration + 67);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        let published = follow(&session);
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                for i in 0..PER_CALLER {
                    drop(tagged(
                        &session,
                        ids[k * PER_CALLER + i],
                        format!("{k}.{i}"),
                        &line,
                        None,
                    ));
                }
            }
        })
        .await;
        let total = CALLERS * PER_CALLER;
        eventually(|| tags_of(&published).len() == total).await;
        let line = line.lock().clone();
        assert_eq!(line.len(), total, "iteration {iteration}");
        assert_eq!(tags_of(&published), line, "iteration {iteration}");
        session.close(&ctx()).await.unwrap();
    }
}
