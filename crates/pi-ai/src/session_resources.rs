//! Port of packages/ai/src/session-resources.ts at upstream 0b251093e.
//!
//! Deviations: a cleanup is an `Arc`ed closure that returns an error instead of throwing; the set of cleanups
//! compares them by pointer, as a JavaScript `Set` compares functions by identity. `AggregateError` is
//! `SessionResourcesCleanupError`.

use std::error::Error;
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;

pub type SessionResourceCleanupError = Box<dyn Error + Send + Sync>;
pub type SessionResourceCleanup =
    Arc<dyn Fn(Option<&str>) -> Result<(), SessionResourceCleanupError> + Send + Sync>;

static SESSION_RESOURCE_CLEANUPS: LazyLock<Mutex<Vec<SessionResourceCleanup>>> =
    LazyLock::new(|| Mutex::new(Vec::new()));

/// Registers `cleanup`; the returned function unregisters it.
pub fn register_session_resource_cleanup(
    cleanup: SessionResourceCleanup,
) -> impl FnOnce() + Send + Sync + 'static {
    {
        let mut cleanups = SESSION_RESOURCE_CLEANUPS.lock();
        if !cleanups
            .iter()
            .any(|existing| Arc::ptr_eq(existing, &cleanup))
        {
            cleanups.push(cleanup.clone());
        }
    }
    move || {
        SESSION_RESOURCE_CLEANUPS
            .lock()
            .retain(|existing| !Arc::ptr_eq(existing, &cleanup));
    }
}

/// `AggregateError(errors, "Failed to cleanup session resources")`.
#[derive(Debug, thiserror::Error)]
#[error("Failed to cleanup session resources")]
pub struct SessionResourcesCleanupError {
    pub errors: Vec<SessionResourceCleanupError>,
}

/// Runs every registered cleanup, then fails with all their errors if any failed.
pub fn cleanup_session_resources(
    session_id: Option<&str>,
) -> Result<(), SessionResourcesCleanupError> {
    let cleanups = SESSION_RESOURCE_CLEANUPS.lock().clone();
    let mut errors = Vec::new();
    for cleanup in cleanups {
        if let Err(error) = cleanup(session_id) {
            errors.push(error);
        }
    }
    if !errors.is_empty() {
        return Err(SessionResourcesCleanupError { errors });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn runs_registered_cleanups_and_collects_errors() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_by_cleanup = seen.clone();
        let ok: SessionResourceCleanup = Arc::new(move |session_id: Option<&str>| {
            seen_by_cleanup.lock().push(session_id.map(str::to_owned));
            Ok(())
        });
        let failing: SessionResourceCleanup =
            Arc::new(|_: Option<&str>| Err("session-resources-test failure".into()));
        let unregister_ok = register_session_resource_cleanup(ok.clone());
        let unregister_again = register_session_resource_cleanup(ok);
        let unregister_failing = register_session_resource_cleanup(failing);

        let error = cleanup_session_resources(Some("s1")).unwrap_err();
        assert_eq!(error.to_string(), "Failed to cleanup session resources");
        assert!(
            error
                .errors
                .iter()
                .any(|error| error.to_string() == "session-resources-test failure")
        );
        assert_eq!(*seen.lock(), [Some("s1".to_owned())]);

        unregister_failing();
        unregister_ok();
        unregister_again();
        // A session id no other test uses: `None` would also run the cleanups other modules registered, such as
        // the Anthropic provider's thread state, which tests running in parallel in this binary rely on.
        let _ = cleanup_session_resources(Some("session-resources-test-after-unregister"));
        assert_eq!(seen.lock().len(), 1);
    }
}
