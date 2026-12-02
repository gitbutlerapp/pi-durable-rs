# Audit of durable-harness-tests-nested at 25be26903

I found no differences in either file. All 35 upstream cases in harness-nested-tools.test.ts (32 nested-call cases and 3 version 1 and 2 record cases) and all 11 in harness-nested-tools-restart.test.ts have a Rust test with the same inputs, and every assertion is at least as strong as upstream's.

- Exact values: where upstream uses toEqual with expect.any(Number), Rust checks that the member is a number, copies it, and compares the whole JSON. Where upstream uses not.toHaveProperty or toBeUndefined, Rust checks that the member is absent.
- toMatchObject: assert_match_object matches objects as a recursive subset and requires arrays to have the same length.
- Error texts match upstream byte for byte: the nested call key rule, "Nested call c1/k was already made with another tool or other arguments", "Tool batch was interrupted", "Tool echo was interrupted", "Tool echo failed", "Tool missing is not available", and the error codes.
- RecordingStorage passes every Storage method through to MemoryStorage.
- wait_for panics after its 5 second timeout, as eventually throws.
- Two documented deviations replace values Rust can't have, and both are sound. Upstream's bigint details become details nested past the depth limit, and the test still requires the faulted outcome. Upstream's { text: undefined } becomes {}.
- Neither file has a // skip: or #[ignore].
- The commit changed only these two test files, so no source code was in scope.

AUDIT: clean
FINDINGS:
- none
