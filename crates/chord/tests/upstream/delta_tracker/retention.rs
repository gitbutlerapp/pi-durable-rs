//! Port of packages/chord/test/delta-tracker/retention.test.ts at upstream 867444aa6.
//!
//! Upstream spawns `node --expose-gc retention.worker.ts <scenario>` per case so each scenario gets a fresh heap and
//! forced collections. Rust has no collector to force: each case runs its scenario from `retention_worker.rs` in its
//! own test (see that file for how a `WeakRef` check becomes a `Weak` count).

mod delta_tracker_retention_across_gc_jobs {
    use super::super::retention_worker::run;

    // `it.each([...])("validates %s retention semantics")`: one test per scenario.

    #[tokio::test]
    async fn validates_aborted_payload_retention_semantics() {
        run("aborted-payload").await;
    }

    #[tokio::test]
    async fn validates_unadopted_prepared_retention_semantics() {
        run("unadopted-prepared").await;
    }

    #[tokio::test]
    async fn validates_draft_proxies_retention_semantics() {
        run("draft-proxies").await;
    }

    #[tokio::test]
    async fn validates_settled_lifecycle_retention_semantics() {
        run("settled-lifecycle").await;
    }

    #[tokio::test]
    async fn validates_obsolete_revisions_retention_semantics() {
        run("obsolete-revisions").await;
    }

    #[tokio::test]
    async fn validates_retained_settled_prepared_retention_semantics() {
        run("retained-settled-prepared").await;
    }

    #[tokio::test]
    async fn validates_retained_settled_change_retention_semantics() {
        run("retained-settled-change").await;
    }

    #[tokio::test]
    async fn validates_retained_settled_proxy_retention_semantics() {
        run("retained-settled-proxy").await;
    }

    #[tokio::test]
    async fn validates_retained_large_settled_proxy_retention_semantics() {
        run("retained-large-settled-proxy").await;
    }

    #[tokio::test]
    async fn validates_retained_large_placement_proxies_retention_semantics() {
        run("retained-large-placement-proxies").await;
    }

    #[tokio::test]
    async fn validates_stale_unprepared_change_retention_semantics() {
        run("stale-unprepared-change").await;
    }

    #[tokio::test]
    async fn validates_same_job_fast_cleanup_retention_semantics() {
        run("same-job-fast-cleanup").await;
    }

    #[tokio::test]
    async fn validates_same_job_folded_ops_cleanup_retention_semantics() {
        run("same-job-folded-ops-cleanup").await;
    }

    #[tokio::test]
    async fn validates_lifecycle_churn_retention_semantics() {
        run("lifecycle-churn").await;
    }

    #[tokio::test]
    async fn validates_adopted_changes_flat_retention_semantics() {
        run("adopted-changes-flat").await;
    }

    #[tokio::test]
    async fn validates_abandoned_draft_released_retention_semantics() {
        run("abandoned-draft-released").await;
    }

    #[tokio::test]
    async fn validates_tracker_with_open_draft_retention_semantics() {
        run("tracker-with-open-draft").await;
    }
}
