# Audit of ai-models-src at 02131faf8

AUDIT: findings
FINDINGS:
- [bug] crates/pi-ai/src/models.rs:212: upstream `hasKnownModelType`/`withKnownModelTypes` drop stored or fetched models whose `type` this version does not know, and keep the rest of the entry; Rust's `has_known_model_type` always returns true because `AnyModel`'s `Deserialize` (crates/pi-ai/src/types.rs:1641) errors on an unknown `type`, so one future-type model fails the whole store entry or fetched list instead of being skipped (the deviation note at models.rs:13 says such models "cannot exist", but they make the read fail).
- [bug] crates/pi-ai/src/models.rs:1383: upstream `applyAuth` replaces the model's base URL only when `auth.baseUrl` is truthy (`auth.baseUrl ? { ...model, baseUrl } : model`); Rust sets it for any `Some`, so an auth result with `baseUrl: ""` sends the request to an empty base URL instead of the model's own.
- [other] crates/pi-ai/src/utils/identity.rs:125: upstream's detailed `User-Agent` is `pi/<version> (<platform>; node/<version>; <arch>)` (or `bun/<version>`); Rust sends `pi/<version> (<platform>; rust; <arch>)`. The file documents this as a deviation, and Rust has no Node or Bun version to report. Whether this header value is acceptable is for David to decide.
