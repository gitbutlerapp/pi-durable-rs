// Oracle adapter for crates/pi-durable/tests/diff/pi_images.rs: images prepared by pi-durable's
// `createNodePiImages()` at the pin, with its default options (a worker thread), through the calls the agent app and
// `images/fit` make on it. The app's read tool calls `prepare(bytes, detectedMimeType, imageLimits(model))` and writes
// `JSON.stringify(prepared ?? null)` (server/src/imageShrinkingChild.ts); `fitImages` is the fit path.
//
// Each export returns JSON text made with JSON.stringify, so the test compares key order and number formatting too.

import { readFileSync } from "node:fs";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { fitImages } from "@earendil-works/pi-durable/images/fit";
import { createNodePiImages } from "@earendil-works/pi-durable/images/pi-images/node";

const cache = process.argv[2];
const internal = (path) => import(pathToFileURL(join(cache, "packages/durable/dist", path)).href);
const { preparedNotes, toBase64 } = await internal("tools/image-processor.js");
const { detectSupportedImageMimeType } = await internal("tools/image.js");

/** One processor for the process, as the app keeps one: images share its worker while it lives. */
let images;
const processor = () => (images ??= createNodePiImages());

/**
 * The file at `path` prepared to fit `limits`, declared as `mimeType`, or when `mimeType` is null as the type its bytes
 * are (the read tool's call) or else `application/octet-stream`: the type used, the prepared image or null, its notes,
 * or the error it threw.
 */
export async function prepare(path, mimeType, limits) {
	const bytes = new Uint8Array(readFileSync(path));
	const declared = mimeType ?? detectSupportedImageMimeType(bytes) ?? "application/octet-stream";
	try {
		const prepared = await (await processor()).prepare(bytes, declared, limits);
		return JSON.stringify({
			mimeType: declared,
			prepared: prepared ?? null,
			notes: prepared === undefined ? [] : preparedNotes(prepared),
		});
	} catch (error) {
		return JSON.stringify({ mimeType: declared, error: error instanceof Error ? error.message : String(error) });
	}
}

/**
 * `fitImages` of a text block followed by one image block per item, `{ path, mimeType }` (the file's base64) or
 * `{ data, mimeType }` (base64 as it is, which may be malformed).
 */
export async function fit(items, limits) {
	const content = [{ type: "text", text: "before" }];
	for (const item of items) {
		const data = item.path === undefined ? item.data : toBase64(new Uint8Array(readFileSync(item.path)));
		content.push({ type: "image", data, mimeType: item.mimeType });
	}
	return JSON.stringify(await fitImages(content, limits, await processor()));
}
