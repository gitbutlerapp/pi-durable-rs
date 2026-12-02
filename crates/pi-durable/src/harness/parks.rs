//! Port of packages/durable/src/harness/parks.ts at upstream 0b251093e. Task durable-harness-context: replace this stub.

// skeleton: filled by durable-harness-tool
//
// Tool parks: what `execute()` returns instead of a result to sleep or wait, its shape check, and how the Harness
// tells a base tool's parks from a wrapper's. Upstream carries a run's base parks on its api under the `BASE_PARKS`
// symbol; Rust declares the carrier as a trait an api implements.
#![allow(unused_variables)]

use std::sync::Arc;

use crate::harness::types::{AsToolRegistration, ToolPark, ToolReturn};

/// Whether `execute()` returned a park rather than a result.
pub fn is_park(returned: &ToolReturn) -> bool {
    todo!()
}

/// The name upstream gives the symbol a run's api carries its base's parks under.
pub const BASE_PARKS: &str = "pi.tool.baseParks";

/// A run's api with the parks its wrapped base returned.
pub trait ParkCarrier: Send + Sync {
    /// The parks the wrapped base returned in this run; `None` when the api carries none.
    fn base_parks(&self) -> Option<Arc<parking_lot::Mutex<Vec<ToolPark>>>>;
}

/// Why a park breaks its shape (spec suspendable §4.1), or `None`: kind `sleep` or `wait`, no result field, and, when
/// `tool` is a wrapper's composite (§9), one its base returned in this run, whose api is `api`. Rules on what it waits
/// for are the commit's.
pub fn park_error<T: AsToolRegistration>(
    tool: &T,
    park: &ToolPark,
    api: &dyn ParkCarrier,
) -> Option<String> {
    todo!()
}

/// Apply `wrap` to `tool` as tool wrappers apply (spec suspendable §9): the first wrapper of a base gets a copy whose
/// `execute()` records every park it returns in its run's api, so the composite's own parks are told apart.
pub fn wrap_composite<T: AsToolRegistration>(tool: T, wrap: &dyn Fn(T) -> T) -> T {
    todo!()
}
