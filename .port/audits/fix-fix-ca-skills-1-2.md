# Audit of fix-fix-ca-skills-1-2 at 1e792cad3

I found no differences in commit 1e792cad3c12. Following the audit rules, I only read the code and did not run anything, so none of this was checked by running cargo or the oracle.

The commit changes only pi-yaml, against yaml 2.9.0 at the pin. None of the six listed skills and frontmatter files were touched, and their tests have no `// skip:` or `#[ignore]` lines.

- compose_collection.rs:173-217 matches upstream `resolvePairs` in pairs.js. An empty map becomes `new Pair(new Scalar(null))`, and Rust gives that key no source (`source: None`). The map's `commentBefore` moves onto the key, joined with `\n` in front of any existing one. Its line comment moves to `pair.value ?? pair.key`. Extra pairs still raise "Each pair must have its own sequence indicator".
- node.rs:38-40 and compose_scalar.rs:48 turn `source` into `Option<String>`. That matches `typeof source === 'string'`: a parsed scalar always has a source, and only the null key above lacks one.
- stringify.rs:90-106 matches `YAMLSet.toString`. It checks `hasAllNullValues(true)` and otherwise throws `Error: Set items must all have null values` with the same text. It then writes with `allNullValues: true`, after which the `YAMLMap.toString` check applies. The `allowScalar` checks for null value, no comments and no tag already matched upstream.
- stringify.rs:571-590 matches `nullTag.stringify` and `boolTag.stringify`. With no source, null writes `null`. Bool returns its source only if the source is non-empty, passes `test` and its first letter agrees with the value.
- tests/diff/parse.rs adds 66 fixed cases. They are compared byte for byte with the oracle through `check`, with no tolerances. No existing assertion got weaker: the three proptests only switched from `check` to `check_generated`, which adds the seed to the failure message. The generator now draws tagged collections as block map keys and as `? key` documents.
- Seed policy: the seed is random per run unless `PROPTEST_RNG_SEED` is set. It is passed as `RngSeed::Fixed`, and a failure prints the seed so the run can be replayed.

AUDIT: clean
FINDINGS:
- none
