// Oracle adapter for crates/pi-durable/tests/diff/pi_images.rs: images prepared by pi-durable's
// `createNodePiImages(options)` at the pin, through the calls the agent app and `images/fit` make on it. `options` is
// `{}` for the defaults (a worker thread) or `{ worker: false }`, the app's own call (on the calling thread). The app's
// read tool calls `prepare(bytes, detectedMimeType, imageLimits(model))` and writes `JSON.stringify(prepared ?? null)`
// (server/src/imageShrinkingChild.ts); `fitImages` is the fit path.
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

/**
 * One processor per set of options for the process, as the app keeps one: images share its worker or its instance
 * while it lives, and an image after a trap gets the new instance the processor opens.
 */
const processors = new Map();
const processor = (options) => {
	const key = JSON.stringify(options);
	if (!processors.has(key)) processors.set(key, createNodePiImages(options));
	return processors.get(key);
};

/**
 * The file at `path` prepared to fit `limits`, declared as `mimeType`, or when `mimeType` is null as the type its bytes
 * are (the read tool's call) or else `application/octet-stream`: the type used, the prepared image or null, its notes,
 * or the error it threw.
 */
export async function prepare(path, mimeType, limits, options) {
	const bytes = new Uint8Array(readFileSync(path));
	const declared = mimeType ?? detectSupportedImageMimeType(bytes) ?? "application/octet-stream";
	try {
		const prepared = await (await processor(options)).prepare(bytes, declared, limits);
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
export async function fit(items, limits, options) {
	const content = [{ type: "text", text: "before" }];
	for (const item of items) {
		const data = item.path === undefined ? item.data : toBase64(new Uint8Array(readFileSync(item.path)));
		content.push({ type: "image", data, mimeType: item.mimeType });
	}
	return JSON.stringify(await fitImages(content, limits, await processor(options)));
}
