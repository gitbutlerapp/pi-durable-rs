# Audit of fix-fix-setup-js-compat-5-1 at 9985dfe7c

AUDIT: findings
FINDINGS:
- [error-text] crates/pi-ai/src/auth/oauth/meta.rs:126: upstream's errorDetail uses JavaScript's `value.trim()`, which strips U+FEFF and keeps U+0085, so a detail of "\u0085" gives ": \u0085" and " \uFEFF " is skipped as blank; Rust uses `str::trim` (lines 126 and 128), which keeps U+FEFF and strips U+0085, so it writes ": \u{feff}" for " \u{feff} " and skips "\u{85}". It should use `pi_js::trim`, as openai_codex.rs does.
