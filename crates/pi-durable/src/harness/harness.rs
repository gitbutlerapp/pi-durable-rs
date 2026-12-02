//! Port of packages/durable/src/harness/harness.ts at upstream 0b251093e. Task durable-harness-scheduler-2: replace this stub.

// skeleton: filled by durable-harness-scheduler-2
#![allow(unused_variables)]

use std::sync::{Arc, LazyLock};

use chord::context::Context;
use pi_ai::utils::identity::{ClientIdentity, PI_ATTRIBUTION};
use pi_js::AbortReason;

use crate::harness::types::{AsToolRegistration, Harness, HarnessOptions};
use crate::types::{ReportInfo, Storage};

/// Key of the Harness's internal index-size getter, for tests (upstream `Symbol.for` of this name).
pub const SCHEDULER_INDEX_SIZES: &str = "pi-durable.schedulerIndexSizes";

/// Key of the Harness's internal idle-state getter (kept contexts against a full recompute), for tests (upstream
/// `Symbol.for` of this name).
pub const SCHEDULER_IDLE_STATE: &str = "pi-durable.schedulerIdleState";

/// Request identity of a Harness's model requests: pi-ai's defaults with provider attribution to pi.
pub static DEFAULT_HARNESS_IDENTITY: LazyLock<ClientIdentity> = LazyLock::new(|| ClientIdentity {
    user_agent: None,
    attribution: Some(Some(PI_ATTRIBUTION.clone())),
    version: None,
});

/// The host clock, falling back to `Date.now` when it throws: a broken clock must not stop commits. The first throw
/// is reported; the clock is read in every task change, so later ones are not.
pub fn safe_now(
    now: Option<Arc<dyn Fn() -> Result<f64, AbortReason> + Send + Sync>>,
    report: Arc<dyn Fn(AbortReason, ReportInfo) + Send + Sync>,
) -> Arc<dyn Fn() -> f64 + Send + Sync> {
    todo!()
}

impl dyn Harness {
    /// Open a Harness over storage. The registry may keep changing while the Harness runs.
    pub async fn open<T: AsToolRegistration>(
        storage: Arc<dyn Storage>,
        options: HarnessOptions<T>,
        context: &Context,
    ) -> Result<Arc<dyn Harness>, AbortReason> {
        todo!()
    }
}
