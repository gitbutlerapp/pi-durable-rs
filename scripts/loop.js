// The supervisor loop (RUNBOOK.md, "The loop"). The supervisor chat runs it with codemode as the body of an async
// function with the arguments tools and MODE ("go", "loop" or "stop"):
//
//   // @options: {"timeout_ms": 3600000, "max_output_tokens": 4000}
//   const r = await tools.bash({ command: "cat /Users/davidpdrsn/code/pi-durable-rust/scripts/loop.js" });
//   const src = typeof r === "string" ? r : r.output;
//   return await new (async () => {}).constructor("tools", "MODE", src)(tools, "loop");
//
// Each round hands the previous round's tool results to `scripts/tasks.py step`, which decides, and makes the tool
// calls it names. It returns the step's final message.
const ROOT = "/Users/davidpdrsn/code/pi-durable-rust";
const text = (r) => (typeof r === "string" ? r : r && typeof r.output === "string" ? r.output : JSON.stringify(r));
const sh = async (command) => text(await tools.bash({ command: `cd ${ROOT} && ${command}`, timeout: 1800 }));
// The results go through bash as UTF-8 base64, in chunks far below the argument limit.
const save = async (value) => {
  const b64 = btoa(unescape(encodeURIComponent(JSON.stringify(value))));
  await sh(": > .port/step-results.b64");
  for (let i = 0; i < b64.length; i += 60000) await sh(`printf %s ${b64.slice(i, i + 60000)} >> .port/step-results.b64`);
  await sh("base64 -d < .port/step-results.b64 > .port/step-results.json");
};
let results = {};
for (let round = 1; round <= 12; round++) {
  await save(results);
  const out = await sh(`. scripts/dev-env.sh && python3 scripts/tasks.py step --mode ${MODE} --round ${round}`);
  let plan;
  try {
    // Lines before the JSON are progress notes, such as tasks.py's wait for the land lock.
    const start = out.search(/^\{/m);
    plan = JSON.parse(start >= 0 ? out.slice(start) : out);
  } catch {
    return `STEP OUTPUT NOT JSON:\n${out.slice(0, 2000)}`;
  }
  if (plan.done) return plan.message;
  results = {};
  for (const c of plan.calls) {
    try {
      results[c.key] = { ok: true, text: text(await tools[c.tool](c.args)) };
    } catch (error) {
      results[c.key] = { ok: false, text: String(error && error.message ? error.message : error) };
    }
  }
}
return "STEP ERROR: the step did not finish in 12 rounds.";
