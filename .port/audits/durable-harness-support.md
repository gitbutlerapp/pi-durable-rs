# Audit of durable-harness-support at 811bd0396

I found no real differences in the four helper files. None of them has its own test cases, so the assertion check had nothing to compare. They also have no `// skip:` or `#[ignore]`.

- chat_support.rs: `waitFor` keeps the 5000 ms default and the 5 ms poll. Its panic text starts with upstream's "Condition was not reached" plus a location suffix, and no upstream test asserts on that text. The `unanswered()` rejection becomes the faux provider's `errorMessage` through `AbortReason`'s Display. That Display gives `error.message` or `String(value)`, as upstream's `createErrorMessage` does.
- task_support.rs: `abortedWith` builds `{status: "terminal", outcome: {status: "aborted", reason}}`, and `result: None` is left out of the JSON. `completed`, `eventually` (200 flushes), `settled`, `countingReader` and `openTasks` behave as upstream does. `openTasks` installs the "tasks" extension only when tasks are given.
- harness_support.rs: the `user`, `assistant`, `toolResult` and `system` messages have the same fields and values as upstream, including the timestamps 1 to 4, the zero usage, and the stop reason defaulting to "toolUse" or "stop". The workspace's `serde_json` keeps key order (`preserve_order`), and `SystemMessage.sections` is an `IndexMap`. `describeMessage` renders the same strings, including `[object Object]` joined with "," for user content that is a list of blocks. The default extension names are the same, and the `hooks:N` counter goes up only when no name is given.
- live_support.rs: the filters in `nestedResults` are equal (documents of the `NestedCallDoc` kind, retirements skipped, copies excluded). So are the index logic of `endedAt` (returns -1), `startOrder` and `nestedResultOf`. `generations` filters "pi.generation" and sorts by ID. `Slot` carries every field of `ToolSlot` and `NestedToolSlot`.

AUDIT: clean
FINDINGS:
- none
