# Audit of scenarios-provider at f7f4a31be

AUDIT: findings
FINDINGS:
- [bug] crates/pi-durable/tests/scenarios/stage_provider.rs:189-205 (used at :100): oracle/run-scenario.mjs adds a `respond` step's responses with `core.appendResponses` when the step runs. A request made before that step, with the queue empty, records the "No more faux responses queued" error and takes no response. The Rust check puts every `respond` response in the queue before the first request is replayed. Such a request would then get a response, and the check would report a difference for a correct pi-ai. No scenario has a `respond` step today, so nothing hits it yet. Possible fix: keep a `respond` step's responses out of the queue until the requests before that step are replayed, using recorded requests that ended in that error to place it.
