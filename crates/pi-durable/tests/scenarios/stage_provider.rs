//! The provider check: for each request in `requests.jsonl`, the Rust faux provider, given the scenario's responses
//! and the recorded request, streams the recorded events.

use crate::{Outcome, Scenario};

pub fn check(_scenario: &Scenario) -> Outcome {
    Outcome::NotYet("task scenarios-provider".into())
}
