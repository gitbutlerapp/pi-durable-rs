//! Guarantees of packages/durable/docs/group-commit.md about the writer and outcomes.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use pi_durable::types::Session;

use crate::support::{
    Log, TestStorage, Violations, conversations, ctx, follow, new_session, on_threads, tagged,
};

const CALLERS: usize = 6;

/// group-commit.md:26, spec.md:1894-1895: a commit's promise resolves only once it is durable and published. At each
/// commit's continuation on a host thread, Storage has a receipt for its seq and the Session's own observers have it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_resolves_only_once_it_is_durable_and_published() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 53);
        let session = new_session(storage.clone());
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let line = Log::default();
        let published = follow(&session);
        let violations = Violations::default();
        on_threads(CALLERS, |k| {
            let (session, ids, line, published, storage, violations) = (
                session.clone(),
                ids.clone(),
                line.clone(),
                published.clone(),
                storage.clone(),
                violations.clone(),
            );
            async move {
                for i in 0..PER_CALLER {
                    let tag = format!("{k}.{i}");
                    tagged(&session, ids[k * PER_CALLER + i], tag.clone(), &line, None)
                        .await
                        .expect("the commit resolves");
                    let mine = published
                        .lock()
                        .iter()
                        .find(|p| p.tags.contains(&tag))
                        .and_then(|p| p.seq);
                    match mine {
                        None => violations.push(format!("{tag} resolved before it was published")),
                        Some(seq) if storage.call_of(seq).is_none() => violations
                            .push(format!("{tag} resolved without a receipt for seq {seq:?}")),
                        Some(_) => {}
                    }
                }
            }
        })
        .await;
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}

/// group-commit.md:150-151, writer.ts:72-73: the writer sends the pending batch when no call is in flight and the
/// previous call's parts are published. Storage sees one call at a time, and at the start of each call the Session's
/// own observers have every batch Storage made durable before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_writer_sends_one_call_at_a_time_once_the_previous_one_is_published() {
    const PER_CALLER: usize = 8;
    for iteration in 0..20 {
        let storage = TestStorage::with_latency(300, iteration + 59);
        let session = new_session(storage.clone());
        let published = follow(&session);
        let ids = Arc::new(conversations(&session, CALLERS * PER_CALLER).await);
        let violations = Violations::default();
        {
            let (published, violations) = (published.clone(), violations.clone());
            *storage.on_call_start.lock() = Some(Arc::new(move |durable| {
                let stored = published.lock().iter().filter(|p| p.seq.is_some()).count();
                if stored != durable {
                    violations.push(format!(
                        "a call started with {stored} of {durable} durable commits published"
                    ));
                }
            }));
        }
        let line = Log::default();
        on_threads(CALLERS, |k| {
            let (session, ids, line) = (session.clone(), ids.clone(), line.clone());
            async move {
                let commits: Vec<_> = (0..PER_CALLER)
                    .map(|i| {
                        tagged(
                            &session,
                            ids[k * PER_CALLER + i],
                            format!("{k}.{i}"),
                            &line,
                            None,
                        )
                    })
                    .collect();
                for result in futures::future::join_all(commits).await {
                    result.expect("the commit resolves");
                }
            }
        })
        .await;
        assert_eq!(
            storage.max_in_flight.load(Ordering::SeqCst),
            1,
            "iteration {iteration}"
        );
        violations.assert_none();
        session.close(&ctx()).await.unwrap();
    }
}
