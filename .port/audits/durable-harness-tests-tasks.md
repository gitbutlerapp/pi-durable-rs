# Audit of durable-harness-tests-tasks at a58f0ba4d

I found one real difference, in session.rs. All 37 upstream cases in the two test files have a Rust test except the one skip, and their inputs, error texts and assertion strength match upstream.

- The new touch hook is not behind the test-hooks feature. crates/pi-durable/Cargo.toml already has a test-hooks feature for test-only hooks like spy_adopt, but touch_hook, TouchHook and set_touch_hook are compiled into every build. That means each touch() call takes a mutex lock and clones an Option<Arc> even in builds without the feature.
- The one skip holds up. "observes a failed agent resolution whose only caller stopped waiting" is skipped as js-only. Rust's settings source really can't fail (HarnessSettingsSource::Current returns Option<HarnessSettings>). The other ways a resolution could fail, such as a failed storage read, fail the whole Session through the storage guard, so they can't stand in for upstream's failing getter. Neither file has any #[ignore].
- Graph build counting is a fair stand-in for toBe. Rust can't compare graph revisions by identity, so the tests count builds through scans of completing tasks instead. The graph build does one such scan with no cursor each time. The scheduler's own scan runs once when it starts, before any baseline is taken. The shared-mount check would fail rather than pass if anything else scanned.

As asked, I didn't cover the relaxed "waiter published while a reservation pass plans" case.

AUDIT: findings
FINDINGS:
- [bug] crates/pi-durable/src/session/session.rs:816: upstream tests replace `touch` on the instance in the test only, and earlier port decisions put test-only hooks behind the `test-hooks` cargo feature (as `spy_adopt`, `spy_adopt_held` and `spy_published` are); Rust adds `touch_hook: Mutex<Option<TouchHook>>` (line 556), the `pub type TouchHook` (559) and `#[doc(hidden)] pub fn set_touch_hook` (844) with no `#[cfg(feature = "test-hooks")]`, so every release build's `touch()` locks a mutex and clones an `Option<Arc>` on each call (lines 816-819); gate the field, type, setter and the call in `touch()` behind `test-hooks` so builds without the feature pay nothing.
