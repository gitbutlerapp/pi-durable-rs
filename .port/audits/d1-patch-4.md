# Audit of d1-patch-4 at b1fcf4373

AUDIT: findings
FINDINGS:
- [format-differs] crates/pi-durable/src/harness/generation.rs:1751: the patched TypeScript builds `{ ...settings.stream, cacheRetention: agent.cacheRetention }`, so when the harness's stream options have no `cacheRetention`, the key goes after every other key, such as `{"deferred":true,"cacheRetention":"long"}` in the generation and compaction checkpoints' `streamOptions`; Rust builds a `ConversationStreamOptions` struct, which always serializes `cacheRetention` before `deferred` (types.rs:1428-1430) and stores `{"cacheRetention":"long","deferred":true}`.
