# Audit of d1-patch-1 at d27c71f3a

I found no real differences in d1-patch-1 (d27c71f). The supervisor's five checks came out as follows. I changed nothing and ran no builds or tests.

1. Text and tool order: the intro, the tool description, the dropped "Some tools are not listed" line and the namespace order in describe.rs match patches/ts/01-codemode-section.patch byte for byte. They also match the app's dist patch (server/patches/pi-durable.patch lines 1 to 50). The patch's filter, which skips tools in `offered`, is the same in describe.rs. The "no tools and no namespaces" check still runs on the unfiltered tool list, as in TypeScript.
2. Where `offered` comes from: codemode.rs builds it from input.agent.tools, as the patched TypeScript does. harness/agent.rs ports agent.ts here: tools are enabled, callable by the model and selected by modelTools. Both languages render the section once per request preparation (prompt.ts:36 and prompt.rs:59), so a change in the offered set takes effect at the same request in both.
3. The 5 patched cases: each keeps upstream's inputs and has a `// patched:` line with the exact upstream title. patches/cases.toml lists the same five cases. Every upstream assertion is kept, except the "Some tools are not listed" line, which the patch removes; in its place the test checks the intro and that the line is absent. I confirmed the new assertions by reading the patched TypeScript, not by running the patched oracle. Case 80 now compares the whole section exactly. Case 109 leaves out `read` because the model is offered `read` directly, which is also why cases.toml lists it.
4. The app's test: app_codemode_section keeps the app test's tools and extensions and all six of its assertions, with the same strength. The only differences are in the helpers: Rust's tool helper has a {path} parameter and no replay, and it uses a real sandbox where the app passes {}. No assertion depends on either.
5. Re-recorded scenarios: I compared the 16 files as parsed JSON against the parent commit. In every file the only changes are the section text, the tool description, `read` (and `slow` in the two scenarios that have it) leaving the section because the model is offered them directly, and the token counts that follow from the text lengths. No keys, key order or lines changed, and no old intro text is left in fixtures or crates. mcp-codemode holds the patched intro and description, so it was recorded from the patched build.

scripts/golden-read.sh needs a run, which this audit didn't allow, so I couldn't check it.

AUDIT: clean
FINDINGS:
- none
