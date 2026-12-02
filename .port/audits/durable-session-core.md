# Audit of durable-session-core at d9ace963c

AUDIT: findings
FINDINGS:
- [bug] crates/pi-durable/src/session/session.rs:4670: upstream's toError turns a non-Error throw into new Error(String(error)), so the observer's listener_error end carries an Error with message "not an error". The Rust test a_guarded_observer_detaches_once_and_wraps_a_thrown_value only checks that the end's Debug text starts with "end ListenerError". It never checks the wrapped error's message or that it is an error, and it does not check the reported message either, so it would pass even if to_error did not wrap the value. It should assert that error_message of the end's error is "not an error", that is_error() holds, and that the one report is "not an error".
