// Oracle adapter for crates/pi-schema/tests/diff/main.rs: pi-schema at the pin compiles a schema and reports, for each
// value, what check(), errors(), coerce() and parse() give.
//
// Input and output cross as JSON text, so numbers and key order are what JSON.parse and JSON.stringify give in
// JavaScript, not what the runner's codec builds. A coerced value that is undefined is left out of its result, as
// JSON.stringify leaves out an undefined property. Errors and parse results are rebuilt with their keys in the order of
// their types (path, keyword, message; ok, value or errors), so the test compares their content, not how the code
// that made them ordered their keys.

import { compile } from "@earendil-works/pi-schema";
import { formats } from "@earendil-works/pi-schema/formats";
import { Compile } from "typebox/compile";

/** Schema documents by URI that requests with `schemas: true` compile with, set once by setSchemas. */
let documents = undefined;

/** Sets the schema documents (JSON text of an object by URI) for requests with `schemas: true`. */
export function setSchemas(text) {
	documents = JSON.parse(text);
	return Object.keys(documents).length;
}

/**
 * Runs JSON.parse(request): {schema, values, draft?, formats?, schemas?, coerce?, unresolvedRefs?}. `draft` is "7" or
 * "2020-12", `formats` and `schemas` are booleans that pass pi-schema's standard formats and the documents of
 * setSchemas. Returns JSON text of {compiled: true, results} or {compiled: false, error: {name, message}}, where each
 * result is {check, errors} and, with `coerce`, also {coerced, parse}; an operation that throws gives
 * {threw: {name, message}} in its place.
 */
export function run(text) {
	const request = JSON.parse(text);
	const options = {};
	if (request.draft !== undefined) options.draft = request.draft;
	if (request.formats) options.formats = formats;
	if (request.schemas) options.schemas = documents;
	if (request.coerce) options.coerce = true;
	if (request.unresolvedRefs !== undefined) options.unresolvedRefs = request.unresolvedRefs;
	let validator;
	try {
		validator = compile(request.schema, options);
	} catch (error) {
		return JSON.stringify({ compiled: false, error: { name: error?.name, message: error?.message } });
	}
	const results = request.values.map((value) => {
		const result = {
			check: attempt(() => validator.check(value)),
			errors: attempt(() => errorList(validator.errors(value))),
		};
		if (request.coerce) {
			result.coerced = attempt(() => validator.coerce(value));
			result.parse = attempt(() => {
				const parsed = validator.parse(value);
				return parsed.ok ? { ok: true, value: parsed.value } : { ok: false, errors: errorList(parsed.errors) };
			});
		}
		return result;
	});
	return JSON.stringify({ compiled: true, results });
}

/**
 * TypeBox 1.3.27, as upstream installs it: `Compile(schema)` of JSON.parse(request).schema, then `Check` and
 * `Errors` of each of its values, as upstream's model-config.ts validates models.json. Returns JSON text of
 * {compiled: true, results: [{check, errors}]} or {compiled: false, error}; errors keep TypeBox's keys
 * (keyword, schemaPath, instancePath, params, message).
 */
export function typebox(text) {
	const request = JSON.parse(text);
	let validator;
	try {
		validator = Compile(request.schema);
	} catch (error) {
		return JSON.stringify({ compiled: false, error: { name: error?.name, message: error?.message } });
	}
	const results = request.values.map((value) => ({
		check: attempt(() => validator.Check(value)),
		errors: attempt(() =>
			validator.Errors(value).map(({ keyword, schemaPath, instancePath, params, message }) => ({
				keyword,
				schemaPath,
				instancePath,
				params,
				message,
			})),
		),
	}));
	return JSON.stringify({ compiled: true, results });
}

/** Each error with exactly the keys of ValidationError, in its order. */
function errorList(errors) {
	return errors.map(({ path, keyword, message }) => ({ path, keyword, message }));
}

/** What `run` returns, or {threw: {name, message}} for what it throws. */
function attempt(run) {
	try {
		return run();
	} catch (error) {
		return { threw: { name: error?.name, message: error?.message } };
	}
}
