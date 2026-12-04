# Audit of d1-patch-3 at ba52a84f6

I audited d1-patch-3 (`ba52a84f69e4`) and found no differences from the patched TypeScript.

1. **`plan_system_entries`.** `crates/pi-durable/src/harness/prompt.rs` matches `patches/ts/03-tool-state-changes.patch` and the app's patched `dist/harness/prompt.js` line for line. Only tools that were added, removed or changed are declared again. Added tools come in the desired order and removed tools in the replayed order. A change of order alone plans nothing. `system_entry` writes the keys `role, content, sections, toolsRemoved, toolsAdded, timestamp` in upstream's order, and the unit test at lines 382–389 checks the exact bytes.
2. **`get_tool_state_changes`.** It equals upstream pi-ai's `getToolStateChanges` at the pin (`transcript.rs` lines 236–267 against `transcript.ts` lines 150–167). A tool is added when it is new or changed, in current order. A tool is removed when it is gone or changed, in previous order. "Changed" means the JSON of the two `to_tool_declaration` results differs, which compares `name`, `description`, `parameters` and `constrainedSampling`. With duplicate names, the last one wins, as in a JavaScript `Map`.
3. **Removing `plan_tools`.** It was private to `prompt.rs`, and nothing else at the commit refers to it. `patches/README.md` and `patches/cases.toml` name one affected upstream case, and it has a patched row in `sync/case-map.toml` with a matching `// patched:` line. The other tool-loadout case gives the same results under the patch.
4. **`apply_tools_offering`.** The replayed order `[c2, a2]` is what the patched TypeScript gives: replay of `[a, c2]` after removing `a` and adding `a2`. `apply_tools` passes `tools` as the expected order, so the other cases still check the exact replayed order.

The new unit test is ported from the app's `server/test/toolDeclarations.ts` (commit `feb1b2604`). The app's test runs whole requests through the harness, and the port tests the planner directly. The port drops the app's check that each request only appends to the one before, which always holds in a planner-level test. It adds two checks of its own: that replay offers the desired tools, and what the first offer declares.

AUDIT: clean
FINDINGS:
- none
