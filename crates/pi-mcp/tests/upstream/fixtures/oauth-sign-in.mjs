// Signs in with upstream's pi-mcp OAuth code against an authorization server a Rust test started, through the
// oracle (crates/pi-oracle), and returns the JSON text of every state the store saved, in order. The differential
// test in tests/upstream/sign_in.rs runs the same steps in Rust and compares the texts.
//
// Steps: a sign-in with the configured scope, a refresh, and a step-up sign-in for another scope.
import { completeMcpSignIn, startMcpSignIn } from "@earendil-works/pi-mcp/oauth";

const ROUTE = "https://app.example/mcp/callback";

export async function signIn(serverUrl) {
	let value;
	const saves = [];
	const store = {
		load: () => (value === undefined ? undefined : structuredClone(value)),
		save: (state) => {
			value = structuredClone(state);
			saves.push(JSON.stringify(state));
		},
		withRefreshLock: (fn) => fn(),
	};
	const options = { serverUrl, store, settings: { scope: "issues:read" }, redirectUrl: ROUTE, clientName: "app" };
	const browse = async (options) => {
		const authorization = await startMcpSignIn(options);
		if (authorization.kind !== "redirect") throw new Error("Expected the browser step");
		const location = (await fetch(authorization.authorizationUrl, { redirect: "manual" })).headers.get("location");
		const query = new URL(location).searchParams;
		const response = { code: query.get("code") ?? "", state: query.get("state") ?? "" };
		await completeMcpSignIn({ ...options, authorization, response });
	};
	await browse(options);
	const refreshed = await startMcpSignIn(options);
	if (refreshed.kind !== "authorized") throw new Error("Expected a refresh");
	await browse({ ...options, challenge: { error: "insufficient_scope", scope: "issues:write" } });
	return saves;
}
