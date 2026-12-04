# Audit of fix-verify-golden-write-1 at 8413efe57

AUDIT: clean
FINDINGS:
- none

I checked all five supervisor items against upstream at the pin and found no difference.

1. Every way pi.agent reaches a host or storage gives TypeScript's order.
   - agent_state (harness.rs:628), the site the original finding cited, is private. Only Harness::resolve_agent and build_env call it.
   - Hosts receive Agent.model and Agent.compaction. Upstream's resolveAgent passes on the stored objects. Rust now clones ModelRef and CompactionSettings with their json record, so both keep the stored key order, and so do the PartialCompactionPolicy values inside modelOverrides.
   - snapshot, snapshot_as_of, watch_doc, tx.doc and ConversationView.docs return the stored JsonObject, as before.
   - Generation and compaction checkpoints store the agent's model (model: ref_ / model_ref), as upstream's model: ref does, so the stored order carries over.
   - configure() writes the given ModelRef with its record, as upstream's { ...change.model } does.

2. Unmodeled keys are kept and dropped where upstream keeps and drops them.
   - The model's extra keys, such as label, survive configure().
   - compaction_settings() and compaction_fields() rebuild with an empty record. They drop extra keys like note and write enabled, then the token fields, then modelOverrides, as upstream's compactionSettings() and compactionFields() do.
   - create_agent copies the raw members, as Object.assign(agent, copyJson(owner)) does.

3. The agent copy compat test compares real bytes with the oracle: check() asserts actual == expected on the stored row text and on the serialized stored and agent lines. It would fail if the json field were ignored, for three reasons:
   - The stored state starts with cwd, while struct order starts with model.
   - The model is written as {modelId, provider, label}.
   - The model and state carry extra keys (label, cacheRetention).

4. No path writes the { add, remove } edit objects from a typed value, so this is not a bug.
   - add_tools builds ToolSelection::Remove and ModelToolSelection::Edit { remove, add } itself, in the order upstream builds them.
   - configure builds the edit objects from AgentChange: ExtensionSelection::Edit writes add then remove, and ModelToolSelection::Edit writes remove then add, both as upstream does.
   - images/fit.rs reads only .model from a typed AgentState.

5. The commit made MessageJson::take, is_empty and serialize public and exported keeps_message_json!. Those three methods are exactly what the macro needs when it expands in pi-durable.

The upstream test changes only replace ModelRef literals with ModelRef::new and add ..Default::default() for the new json field. Every assertion keeps its exact value, and the commit adds no skip or ignore.

No Rust code compares ModelRef with ==, so its new equality, which also compares unmodeled keys, changes no runtime behaviour.

I could not run scripts/golden-read.sh because the audit is read-only. The builder reported it passed, with 14543 rows written identically.
