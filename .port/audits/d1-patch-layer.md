# Audit of d1-patch-layer at 4c3153785

I found no real differences in d1-patch-layer (4c3153785211). I changed nothing in the repository. I ran `scripts/patches.sh compare-app` and two `scripts/patches.sh vitest` runs, which wrote only to a temp directory under /tmp, and I deleted that afterwards.

Answers to the supervisor's five items:

1. **The patches reproduce the app's patch.** `compare-app` ran against the existing series-all build (`<pin>-patched-28aa4d4ea652`, the key of the current patch contents). The only differences are the ones `patches/README.md` lists:
   - Line breaks from tsc.
   - The `generationHooks(runtime)` wrapper, which compiles to returning `runtime.hooks`, so it behaves the same.
   - The early `return ""` in `noteAfterSummary`, which does the same as the app's ternary.

   The patched and unpatched dists differ in the same seven `.js` files the app's patch touches. The six patches apply in sequence with `patch -F0 --forward`, which would fail on a hunk applied twice.
2. **`cases.toml` misses no case.** I ran upstream's durable vitest suite with every patch applied and again at the pin, then mapped the new failures to cases with `patch-cases.py`'s own `failures` and `case_of`. That gives exactly the 71 cases in `cases.toml` (5, 63, 1 and 2 per patch), none missing and none extra. The only other new failure was the known `env-node-conformance` watch flake. Two tests are skipped in both runs (PowerShell and a detached shell child), and neither touches a patched file.
3. **The cache key behaves as required.** It is the pin for an empty series, so main's build is unchanged. Otherwise it is `<pin>-patched-<sha256 of each name, a newline and its bytes>`, so any change to the series order or to a patch's content gives a new key. `oracle-cache.sh` and `pi-oracle`'s `build_key_of` compute the same thing, and a test compares the two for both the empty series and series-all.
4. **port-check fails on every case it claims to.** Its unit tests cover a missing reason, a patch not in the series, a case `cases.toml` doesn't list, a row with no `// patched:` line, a line with no row, and a passing row for a changed case. A row with a class or a patch unknown to `patches/ts/` goes through the same checks, though no test covers those two. A changed reason fails because the row and line no longer pair.
5. **The patch 05 defaults match the app's patch.** The app sets `contextRetentionBytes: settings?.contextRetentionBytes ?? Number.POSITIVE_INFINITY`. Its `#sleepsOnSignals` drops the context when foreground live work sleeps with no deadline, or on signals with a deadline past the retention, as README says.

I did not run cargo, so I could not confirm README's lists of differential tests and scenarios each patch changes. The oracle adapters don't use `beforeRequest`, context retention or `idleState`. The golden-write `copyAgent` copies named fields that exclude `cacheRetention`, so patches 04, 05 and 06 plausibly change none of them.

AUDIT: clean
FINDINGS:
- none
