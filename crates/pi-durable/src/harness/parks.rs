//! Port of packages/durable/src/harness/parks.ts at upstream 0b251093e.
//!
//! Tool parks: what `execute()` returns instead of a result to sleep or wait, its shape check, and how the Harness
//! tells a base tool's parks from a wrapper's.
//!
//! Deviations from upstream:
//! - Upstream carries a run's base parks on its api under the `BASE_PARKS` symbol, which a wrapper that spreads the
//!   api passes on. Rust declares the carrier as a trait every `ToolExecutionApi` implements; a wrapper that wraps the
//!   api forwards `base_parks()`.
//! - The kind and result field checks of `parkError()` are types: a `ToolPark` is `sleep` or `wait` and has no result
//!   field. Only the composite check remains.
//! - The set of composites holds a tool's `execute` (weakly), not the tool object: a clone of a composite is one too.
//! - A base park is found by value, not identity.

use std::sync::{Arc, LazyLock, Weak};

use futures::FutureExt;
use parking_lot::Mutex;
use pi_js::AbortReason;

use crate::harness::types::{AsToolRegistration, ToolExecute, ToolPark, ToolReturn};

/// Whether `execute()` returned a park rather than a result.
pub fn is_park(returned: &ToolReturn) -> bool {
    matches!(returned, ToolReturn::Park(_))
}

/// The name upstream gives the symbol a run's api carries its base's parks under.
pub const BASE_PARKS: &str = "pi.tool.baseParks";

/// A run's api with the parks its wrapped base returned.
pub trait ParkCarrier: Send + Sync {
    /// The parks the wrapped base returned in this run; `None` when the api carries none.
    fn base_parks(&self) -> Option<Arc<Mutex<Vec<ToolPark>>>> {
        None
    }
}

/// Why a park breaks its shape (spec suspendable §4.1), or `None`: kind `sleep` or `wait`, no result field, and, when
/// `tool` is a wrapper's composite (§9), one its base returned in this run, whose api is `api`. Rules on what it waits
/// for are the commit's.
pub fn park_error<T: AsToolRegistration>(
    tool: &T,
    park: &ToolPark,
    api: &dyn ParkCarrier,
) -> Option<String> {
    let returned_by_base = || {
        api.base_parks()
            .is_some_and(|parks| parks.lock().contains(park))
    };
    if is_composite(&tool.registration().execute) && !returned_by_base() {
        return Some("a wrapper returned a park its base did not return".to_owned());
    }
    None
}

type WeakExecute = Weak<<ToolExecute as std::ops::Deref>::Target>;

/// Composite tools a wrapper built, by their `execute`; their parks must come from their base.
static COMPOSITES: LazyLock<Mutex<Vec<WeakExecute>>> = LazyLock::new(|| Mutex::new(Vec::new()));

fn is_composite(execute: &ToolExecute) -> bool {
    COMPOSITES
        .lock()
        .iter()
        .any(|each| std::ptr::addr_eq(each.as_ptr(), Arc::as_ptr(execute)))
}

fn add_composite(execute: &ToolExecute) {
    let mut composites = COMPOSITES.lock();
    composites.retain(|each| each.strong_count() > 0);
    if !composites
        .iter()
        .any(|each| std::ptr::addr_eq(each.as_ptr(), Arc::as_ptr(execute)))
    {
        composites.push(Arc::downgrade(execute));
    }
}

/// Apply `wrap` to `tool` as tool wrappers apply (spec suspendable §9): the first wrapper of a base gets a copy whose
/// `execute()` records every park it returns in its run's api, so the composite's own parks are told apart.
pub fn wrap_composite<T: AsToolRegistration>(
    tool: T,
    wrap: &dyn Fn(T) -> Result<T, AbortReason>,
) -> Result<T, AbortReason> {
    let base = if is_composite(&tool.registration().execute) {
        tool
    } else {
        let mut base = tool.clone();
        let execute = tool.registration().execute.clone();
        base.registration_mut().execute = Arc::new(move |args, api, context| {
            let execute = execute.clone();
            async move {
                let returned = execute(args, api.clone(), context).await?;
                if let ToolReturn::Park(park) = &returned
                    && let Some(parks) = api.base_parks()
                {
                    parks.lock().push(park.clone());
                }
                Ok(returned)
            }
            .boxed()
        });
        base
    };
    let composite = wrap(base)?;
    add_composite(&composite.registration().execute);
    Ok(composite)
}

#[cfg(test)]
mod tests {
    use chord::context::BACKGROUND_CONTEXT;
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::harness::types::{ToolExecutionApi, ToolExecutionResult, ToolRegistration};
    use crate::tools::env::testing::RecordingApi;

    fn sleep(until: f64) -> ToolPark {
        ToolPark::Sleep {
            checkpoint: None,
            until: Some(until),
            signals: None,
        }
    }

    /// A tool whose `execute()` parks until `args.until`, or returns a result without it.
    fn sleeper(name: &str) -> ToolRegistration {
        ToolRegistration {
            name: name.to_owned(),
            description: String::new(),
            parameters: json!({ "type": "object" }),
            constrained_sampling: None,
            replay: None,
            execution_mode: None,
            prepare_arguments: None,
            structured_output_schema: None,
            callers: None,
            deferred: false,
            output_limits: None,
            execute: Arc::new(|args, _api, _context| {
                async move {
                    Ok(match args.get("until").and_then(|until| until.as_f64()) {
                        Some(until) => ToolReturn::Park(sleep(until)),
                        None => ToolReturn::Result(ToolExecutionResult::default()),
                    })
                }
                .boxed()
            }),
            cancel: None,
        }
    }

    #[test]
    fn tells_parks_from_results() {
        assert!(is_park(&ToolReturn::Park(sleep(1.0))));
        assert!(!is_park(
            &ToolReturn::Result(ToolExecutionResult::default())
        ));
    }

    #[tokio::test]
    async fn a_composite_park_must_come_from_its_base() {
        let base = sleeper("base");
        let api = RecordingApi::new(None);
        // A plain tool's park has a valid shape without any carrier.
        assert_eq!(park_error(&base, &sleep(1.0), &*api), None);

        // The wrapper returns its base's park for `until`, and a park of its own otherwise.
        let composite = wrap_composite(base, &|base: ToolRegistration| {
            let inner = base.execute.clone();
            Ok(ToolRegistration {
                execute: Arc::new(move |args, api, context| {
                    let inner = inner.clone();
                    async move {
                        if args.get("own").is_some() {
                            return Ok(ToolReturn::Park(sleep(99.0)));
                        }
                        inner(args, api, context).await
                    }
                    .boxed()
                }),
                ..base
            })
        })
        .unwrap();
        let parks = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let api = Arc::new(RecordingApi {
            base_parks: Some(parks.clone()),
            ..RecordingApi::default()
        });
        let run = |args: serde_json::Value| {
            (composite.execute)(
                args,
                api.clone() as Arc<dyn ToolExecutionApi>,
                BACKGROUND_CONTEXT.clone(),
            )
        };
        let ToolReturn::Park(from_base) = run(json!({ "until": 5 })).await.unwrap() else {
            panic!("a park");
        };
        assert_eq!(*parks.lock(), vec![sleep(5.0)]);
        assert_eq!(park_error(&composite, &from_base, &*api), None);
        let ToolReturn::Park(own) = run(json!({ "own": true })).await.unwrap() else {
            panic!("a park");
        };
        assert_eq!(
            park_error(&composite, &own, &*api).as_deref(),
            Some("a wrapper returned a park its base did not return")
        );

        // A second wrapper wraps the composite itself, which already records its base's parks.
        let outer = wrap_composite(composite.clone(), &|tool: ToolRegistration| {
            Ok(ToolRegistration {
                description: "outer".to_owned(),
                ..tool
            })
        })
        .unwrap();
        assert!(Arc::ptr_eq(&outer.execute, &composite.execute));
    }
}
