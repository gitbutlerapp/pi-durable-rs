# Audit of verify-skips-settings-manager at ca6364c53

I audited ca6364c53059. The 38 skip verdicts hold, and the commit changes no test or assertion. One gap needs a decision from David: the app's read path takes a file lock upstream, and the Rust port drops it.

**Item 1: app call path.** I grepped ~/code/agent outside node_modules (including vendor/ and server/patches/pi-durable.patch). Only two source files import pi-coding-agent:
- server/src/agent.ts:26,240: the only SettingsManager use, `SettingsManager.create(cwd, agentDir).getSkillPaths()`, with loadSkills, formatSkillsForPrompt and loadProjectContextFiles.
- server/src/catalog.ts:3: `ModelRuntime.create`.

model-runtime.ts, skills.ts and upstream loadProjectContextFiles don't touch settings. The pi-durable patch never mentions SettingsManager or settings.json. Nothing in packages/durable or the Rust crates calls SettingsManager. getOrCreateDeviceId is called only from main.ts and interactive-mode.ts, never from create.

**Item 2: upstream path at the pin.** create, fromStorageWithPaths, tryLoadFromStorage/loadFromStorage, migrateSettings, deepMergeSettings/deepMergeObjects/mergeDefaultTools and getSkillPaths are all ported. The one step that isn't is the lock withLock takes in FileSettingsStorage (the finding below).

The 17 passing cases match upstream with the same inputs and equally strong assertions. They cover these reads:
- Missing file: the project file is absent and no .pi folder is created.
- Malformed file: load errors are collected via drainErrors, and reload keeps the previous settings and reports the path.
- Global and project merging: theme and defaultTools layering, defaultProjectTrust read from global only, and untrusted projects.

No case covers a locked file, and upstream has none either. No case asserts getSkillPaths directly.

**Item 3: skip lines.** There are 38 skip lines and 17 tests, and they agree with the 38 skipped and 17 passing rows in sync/case-map.toml. Each line says in one line why the app never reaches the case:
- 24 cases read through a getter that isn't ported and the app never calls.
- 14 cases write settings, which the app's call never does: the load callback returns undefined.

The class out-of-scope is allowed because tasks.toml marks this test file as partial.

AUDIT: findings
FINDINGS:
- [other] crates/pi-coding-agent/src/core/settings_manager.rs:330: on the app's own call (create, then loadFromStorage, then withLock), upstream calls lockfile.lockSync(path, { realpath: false }) before reading any settings file that exists. It retries 10 times, 20 ms apart, on ELOCKED, and fails on other errors such as EACCES when the folder can't hold the settings.json.lock directory. Either failure makes tryLoadFromStorage return {} for that scope and record an error, so getSkillPaths leaves out that file's skill paths. Rust FileSettingsStorage::with_lock reads the file with no lock, so it returns the paths where upstream returns none. Whether to port locking needs David: the partial note in tasks.toml ("no writing, locking or other getters") excludes it, but the verify task says to port what the app relies on, and the app's read path reaches the lock.
