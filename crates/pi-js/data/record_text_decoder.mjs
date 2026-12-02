// Records Node's streaming UTF-8 TextDecoder for crates/pi-js/src/text_decoder.rs's test. Every input is decoded
// split into two chunks at each byte position, and one byte per chunk, with and without ignoreBOM. Inputs with a
// byte-order mark after bytes that a streaming call holds back are also split into three chunks at every pair of
// positions: there Node drops a U+FEFF that the WHATWG standard keeps (src/text_decoder.rs says when).
// Run from the repository root: node crates/pi-js/data/record_text_decoder.mjs > crates/pi-js/data/text_decoder.json

const sequences = [
	// Valid characters of each length, at the edges of each range.
	[0x00],
	[0x7f],
	[0xc2, 0x80],
	[0xc3, 0xa9],
	[0xdf, 0xbf],
	[0xe0, 0xa0, 0x80],
	[0xe0, 0xa4, 0x85],
	[0xe0, 0xbf, 0xbf],
	[0xe2, 0x82, 0xac],
	[0xed, 0x9f, 0xbf],
	[0xee, 0x80, 0x80],
	[0xef, 0xbb, 0xbf],
	[0xef, 0xbf, 0xbf],
	[0xf0, 0x90, 0x80, 0x80],
	[0xf0, 0x9f, 0x98, 0x80],
	[0xf3, 0xbf, 0xbf, 0xbf],
	[0xf4, 0x80, 0x80, 0x80],
	[0xf4, 0x8f, 0xbf, 0xbf],
	// Invalid: lone continuations, overlong forms, surrogates, past U+10FFFF, bytes that never start a character.
	[0x80],
	[0xbf],
	[0xc0, 0x80],
	[0xc1, 0xbf],
	[0xe0, 0x80, 0x80],
	[0xe0, 0x9f, 0xbf],
	[0xed, 0xa0, 0x80],
	[0xed, 0xbf, 0xbf],
	[0xf0, 0x80, 0x80, 0x80],
	[0xf0, 0x8f, 0xbf, 0xbf],
	[0xf4, 0x90, 0x80, 0x80],
	[0xf5, 0x80, 0x80, 0x80],
	[0xf8, 0x88, 0x80, 0x80, 0x80],
	[0xfe],
	[0xff],
	// Truncated and interrupted sequences.
	[0xc2],
	[0xe2, 0x82],
	[0xf0, 0x9f, 0x98],
	[0xc2, 0x41],
	[0xe2, 0x28, 0xa1],
	[0xe2, 0x82, 0x41],
	[0xf0, 0x28, 0x8c, 0xbc],
	[0xf0, 0x9f, 0x28, 0x80],
	[0xf0, 0x9f, 0x98, 0x41],
];

const inputs = [];
for (const sequence of sequences) {
	inputs.push(sequence, [0x61, ...sequence, 0x62], [...sequence, ...sequence]);
}
inputs.push(sequences.flat());

// A byte-order mark after a character or an invalid sequence that a streaming call can hold back, and after a mark.
const bom = [0xef, 0xbb, 0xbf];
const bomInputs = [];
for (const before of [
	[0xc3, 0xa9],
	[0xe2, 0x82, 0xac],
	[0xf0, 0x9f, 0x98, 0x80],
	[0xc2],
	[0xe2, 0x82],
	[0xf0, 0x9f, 0x98],
	[0xe2, 0x41],
	[0xef, 0xbb, 0xbf],
	[0x61, 0xe2, 0x82, 0xac],
]) {
	bomInputs.push([...before, ...bom], [...before, ...bom, 0x62], [...before, ...bom, ...bom], [...before, 0x61, ...bom]);
}
inputs.push(...bomInputs);

const hex = (bytes) => Buffer.from(bytes).toString("hex");

function record(ignoreBOM, chunks) {
	const decoder = new TextDecoder("utf-8", { ignoreBOM });
	const outputs = chunks.map((chunk) => decoder.decode(Uint8Array.from(chunk), { stream: true }));
	outputs.push(decoder.decode());
	return { ignoreBOM, chunks: chunks.map(hex), outputs };
}

const runs = [];
for (const ignoreBOM of [true, false]) {
	for (const input of inputs) {
		for (let split = 0; split <= input.length; split++) {
			runs.push(record(ignoreBOM, [input.slice(0, split), input.slice(split)]));
		}
		runs.push(record(ignoreBOM, input.map((byte) => [byte])));
	}
	for (const input of bomInputs) {
		for (let first = 0; first <= input.length; first++) {
			for (let second = first; second <= input.length; second++) {
				runs.push(record(ignoreBOM, [input.slice(0, first), input.slice(first, second), input.slice(second)]));
			}
		}
	}
}
process.stdout.write(`[\n${runs.map((run) => JSON.stringify(run)).join(",\n")}\n]\n`);
