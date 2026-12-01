# Audit of setup-js-compat at a4b35302e

AUDIT: findings
FINDINGS:
- [format-differs] crates/pi-js/src/utf16.rs:76 (with the doc claim at utf16.rs:3-6 and json.rs:12-13): upstream's `JSON.stringify("a😀".slice(0, 2))` writes `"a\ud83d"`, a lone surrogate escaped as 6 ASCII bytes (`22 61 5c 75 64 38 33 64 22`, checked with Node 24), and joining the two slices again gets the emoji back; Rust's `utf16_slice` and `utf16_substring` replace each kept half of a split pair with U+FFFD, so `pi_js::stringify` writes `"a\u{FFFD}"` (bytes `ef bf bd`), stored JSON differs from TypeScript's wherever a cut splits a pair, and the docs say both store the same.
