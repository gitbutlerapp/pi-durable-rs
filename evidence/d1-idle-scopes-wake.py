# d1-final-check: turns a copy of upstream's packages/durable/test/harness-idle-scopes.test.ts into one with the
# steps of the Rust test app_context_retention::drops_the_context_of_a_conversation_sleeping_on_signals_past_the_retention_and_keeps_others
# (d1148f55), to run on the all-patches oracle build. Usage, in a clone of that build (cp -cR):
#   python3 evidence/d1-idle-scopes-wake.py packages/durable/test/harness-idle-scopes.test.ts
#   (cd packages/durable && npx vitest --run test/harness-idle-scopes.test.ts -t d1-final-check)
import sys
path = sys.argv[1]
src = open(path).read()
# A deadline parker, as the Rust test's deadline_parker_task.
parker = '''
/** Reads the context of conversation `read`, then sleeps until `until`, on `Wake` too when `signal`, reads again once woken. */
const DeadlineParker = defineTask<{ read: number; until: number; signal: boolean }, { phase: "run" } | { phase: "woke" }, null>({
	name: "test.idle.deadline-parker",
	version: 1,
	initial: () => ({ phase: "run" }),
	phases: {
		run: async (task, runtime, ctx) => {
			await runtime.context(task.input.read as ConversationId, ctx);
			await runtime.commit(
				() => ({
					status: "sleeping",
					checkpoint: { phase: "woke" },
					until: task.input.until,
					...(task.input.signal ? { signals: [Wake.key("go")] } : {}),
				}),
				ctx,
			);
		},
		woke: async (task, runtime, ctx) => {
			await runtime.context(task.input.read as ConversationId, ctx);
			await runtime.commit(() => ({ status: "terminal", outcome: { status: "completed", result: null } }), ctx);
		},
	},
	abort: async (_task, runtime, ctx) =>
		runtime.commit(() => ({ status: "terminal", outcome: { status: "aborted" } }), ctx),
});

type IdleState ='''
def sub(old, new):
    global src
    assert src.count(old) == 1, old
    src = src.replace(old, new)
sub("\ntype IdleState =", parker)
sub('type IdleState = Record<"contexts" | "idleContexts"', 'type IdleState = Record<"contexts" | "contextBytes" | "idleContexts"')
sub("tasks: [Work, Parker]", "tasks: [Work, Parker, DeadlineParker]")
sub("async function open(options: { clock?: () => number; retention?: () => number; timers?: boolean } = {})",
    "async function open(options: { clock?: () => number; retention?: () => number; timers?: boolean; bytes?: number } = {})")
sub("settings: () => ({ contextRetentionMs: retention() }),",
    "settings: () => ({ contextRetentionMs: retention(), ...(options.bytes === undefined ? {} : { contextRetentionBytes: options.bytes }) }),")
src += '''
describe("d1-final-check", () => {
	it("drops the context of a conversation sleeping on signals past the retention and keeps others", async () => {
		const { harness, conversation } = await open({ clock: () => 1_000, retention: () => 60_000 });
		const park = async (until: number, signal: boolean): Promise<TaskId> => {
			const x = await conversation(2);
			const id = await x.commit(
				(tx) =>
					tx.createTask(DeadlineParker, { read: x.id as number, until, signal }, {
						ownership: { kind: "conversation" },
						conversationId: x.id,
					}),
				context,
			);
			await eventually(async () => (await harness.getTask(id, context))?.state.status === "sleeping");
			await quiet();
			return id;
		};
		const waiting = await park(1_000 + 120_000, true);
		console.log("D1FC after park past", JSON.stringify(idleState(harness)));
		expect(idleState(harness)).toMatchObject({ contexts: 0, contextBytes: 0, idleContexts: 0, idleMismatches: 0 });
		await harness.signal(waiting, Wake, "go", {}, context);
		await harness.waitForTask(waiting, context);
		await quiet();
		console.log("D1FC after wake", JSON.stringify(idleState(harness)));
		expect(idleState(harness)).toMatchObject({ contexts: 1, contextBytes: 166, idleContexts: 1, idleMismatches: 0 });
		await park(1_000 + 30_000, true);
		console.log("D1FC after park within", JSON.stringify(idleState(harness)));
		expect(idleState(harness)).toMatchObject({ contexts: 2, contextBytes: 332, idleContexts: 2, idleMismatches: 0 });
		await park(1_000 + 120_000, false);
		console.log("D1FC after plain sleep", JSON.stringify(idleState(harness)));
		expect(idleState(harness)).toMatchObject({ contexts: 3, contextBytes: 498, idleContexts: 3, idleMismatches: 0 });
		await harness.close(context);
	});
});
'''
open(path, "w").write(src)
