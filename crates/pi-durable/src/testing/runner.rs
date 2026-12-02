//! Port of packages/durable/src/testing/runner.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `StorageConformanceRunner` is a trait: `describe`, `expect` and `it` are its methods, and `it` takes the timeout
//!   as an `Option`.
//! - Rust's test harness cannot register tests at run time, so this file adds [`CollectingRunner`], a runner that
//!   collects the cases under their describe names and runs them all from one Rust test. It is not in upstream.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use futures::FutureExt;
use parking_lot::Mutex;

use crate::errors::error_message;
use crate::testing::assertions::{AssertExpect, ExpectLike, create_expect_assertions};
use crate::testing::env_conformance::create_env_conformance;
use crate::testing::storage_conformance::create_storage_conformance;
use crate::testing::types::{
    ConformanceRun, EnvConformanceOptions, EnvConformanceProvider, StorageConformanceOptions,
    StorageConformanceProvider,
};

pub trait StorageConformanceRunner: Send + Sync {
    fn describe(&self, name: &str, suite: &mut dyn FnMut());
    fn expect(&self) -> Arc<dyn ExpectLike>;
    fn it(&self, name: &str, test: ConformanceRun, timeout_ms: Option<f64>);
}

/// Registers the runner-independent cases with a Vitest/Jest-compatible test runner.
pub fn register_storage_conformance(
    runner: &dyn StorageConformanceRunner,
    name: &str,
    with_storage: StorageConformanceProvider,
) {
    let cases = create_storage_conformance(StorageConformanceOptions {
        assertions: create_expect_assertions(runner.expect()),
        with_storage,
    });
    runner.describe(name, &mut || {
        for test_case in &cases {
            runner.it(&test_case.name, Arc::clone(&test_case.run), None);
        }
    });
}

/// The options of `registerEnvConformance`: `Pick<EnvConformanceOptions, "shell" | "symlinks" | "listFiles">`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EnvConformanceRunOptions {
    pub shell: Option<Vec<String>>,
    pub symlinks: Option<bool>,
    pub list_files: Option<bool>,
}

/// Registers the runner-independent `ExecutionEnv` cases with a Vitest/Jest-compatible test runner.
pub fn register_env_conformance(
    runner: &dyn StorageConformanceRunner,
    name: &str,
    with_env: EnvConformanceProvider,
    options: EnvConformanceRunOptions,
) {
    let cases = create_env_conformance(EnvConformanceOptions {
        assertions: create_expect_assertions(runner.expect()),
        with_env,
        shell: options.shell,
        symlinks: options.symlinks,
        list_files: options.list_files,
    });
    runner.describe(name, &mut || {
        for test_case in &cases {
            runner.it(
                &test_case.name,
                Arc::clone(&test_case.run),
                test_case.timeout_ms,
            );
        }
    });
}

/// One case a [`CollectingRunner`] collected.
#[derive(Clone)]
pub struct CollectedCase {
    /// The describe names and the case name, joined with ` > `.
    pub name: String,
    pub run: ConformanceRun,
    pub timeout_ms: Option<f64>,
}

/// A [`StorageConformanceRunner`] for Rust tests: it collects cases with [`AssertExpect`], and [`run_all`] runs them
/// in registration order, each to its end, then panics with every case that failed.
///
/// [`run_all`]: CollectingRunner::run_all
#[derive(Default)]
pub struct CollectingRunner {
    scope: Mutex<Vec<String>>,
    cases: Mutex<Vec<CollectedCase>>,
}

impl CollectingRunner {
    pub fn new() -> Self {
        Self::default()
    }

    /// The cases collected so far.
    pub fn cases(&self) -> Vec<CollectedCase> {
        self.cases.lock().clone()
    }

    /// Runs every collected case; a case fails when it panics, returns an error or outlasts its timeout. Panics
    /// listing the failed cases, if any.
    pub async fn run_all(&self) {
        let mut failures = Vec::new();
        for case in self.cases() {
            if let Err(failure) = run_case(&case).await {
                failures.push(format!("{}: {failure}", case.name));
            }
        }
        assert!(
            failures.is_empty(),
            "{} conformance case(s) failed:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }
}

async fn run_case(case: &CollectedCase) -> Result<(), String> {
    // A failed assertion in a case panics. The runner catches it so that one failing case is reported and the run
    // goes on to the next, as a test runner does.
    let run = AssertUnwindSafe((case.run)()).catch_unwind();
    let outcome = match case.timeout_ms {
        Some(timeout_ms) => {
            match tokio::time::timeout(Duration::from_secs_f64(timeout_ms / 1000.0), run).await {
                Ok(outcome) => outcome,
                Err(_) => return Err(format!("timed out after {timeout_ms} ms")),
            }
        }
        None => run.await,
    };
    match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(error_message(&error)),
        Err(panic) => Err(panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
            .unwrap_or_else(|| "panicked".to_owned())),
    }
}

impl StorageConformanceRunner for CollectingRunner {
    fn describe(&self, name: &str, suite: &mut dyn FnMut()) {
        self.scope.lock().push(name.to_owned());
        suite();
        self.scope.lock().pop();
    }

    fn expect(&self) -> Arc<dyn ExpectLike> {
        Arc::new(AssertExpect)
    }

    fn it(&self, name: &str, test: ConformanceRun, timeout_ms: Option<f64>) {
        let mut path = self.scope.lock().clone();
        path.push(name.to_owned());
        self.cases.lock().push(CollectedCase {
            name: path.join(" > "),
            run: test,
            timeout_ms,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::StorageRequestError;
    use pi_js::AbortReason;

    fn passing() -> ConformanceRun {
        Arc::new(|| async { Ok(()) }.boxed())
    }

    #[test]
    fn collects_cases_under_their_describe_names() {
        let runner = CollectingRunner::new();
        runner.describe("MemoryStorage", &mut || {
            runner.it("stores", passing(), None);
            runner.describe("documents", &mut || {
                runner.it("retires", passing(), Some(50.0))
            });
        });
        runner.it("outside", passing(), None);
        let names: Vec<_> = runner
            .cases()
            .into_iter()
            .map(|case| (case.name, case.timeout_ms))
            .collect();
        assert_eq!(
            names,
            [
                ("MemoryStorage > stores".to_owned(), None),
                ("MemoryStorage > documents > retires".to_owned(), Some(50.0)),
                ("outside".to_owned(), None),
            ]
        );
    }

    #[tokio::test]
    async fn run_all_passes_when_every_case_passes() {
        let runner = CollectingRunner::new();
        runner.it("a", passing(), None);
        runner.it("b", passing(), Some(1000.0));
        runner.run_all().await;
    }

    #[tokio::test]
    async fn run_all_reports_errors_panics_and_timeouts() {
        let runner = CollectingRunner::new();
        runner.it("passes", passing(), None);
        runner.it(
            "errs",
            Arc::new(|| {
                async { Err(AbortReason::error(StorageRequestError::new("bad cursor"))) }.boxed()
            }),
            None,
        );
        runner.it(
            "panics",
            Arc::new(|| async { panic!("assertion failed") }.boxed()),
            None,
        );
        runner.it(
            "hangs",
            Arc::new(|| futures::future::pending().boxed()),
            Some(10.0),
        );
        let failure = AssertUnwindSafe(runner.run_all())
            .catch_unwind()
            .await
            .unwrap_err();
        let message = failure
            .downcast_ref::<String>()
            .cloned()
            .unwrap_or_default();
        assert_eq!(
            message,
            "3 conformance case(s) failed:\nerrs: bad cursor\npanics: assertion failed\nhangs: timed out after 10 ms"
        );
    }
}
