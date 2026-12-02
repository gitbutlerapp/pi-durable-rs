// Records Node's streaming UTF-8 TextDecoder for crates/pi-js/src/text_decoder.rs's test. Every input is decoded
// split into two chunks at each byte position, and one byte per chunk, with and without ignoreBOM.
// Run from the repository root: node crates/pi-js/data/record_text_decoder.mjs > crates/pi-js/data/text_decoder.json
//
// Runs without ignoreBOM leave out inputs with a byte-order mark after their first byte: there Node's decoder drops a
// U+FEFF the standard keeps (src/text_decoder.rs says when), and the Rust decoder follows the standard.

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

const hex = (bytes) => Buffer.from(bytes).toString("hex");
const hasLaterBom = (bytes) => {
	for (let at = 1; at + 2 < bytes.length; at++) {
		if (bytes[at] === 0xef && bytes[at + 1] === 0xbb && bytes[at + 2] === 0xbf) return true;
	}
	return false;
};

function record(ignoreBOM, chunks) {
	const decoder = new TextDecoder("utf-8", { ignoreBOM });
	const outputs = chunks.map((chunk) => decoder.decode(Uint8Array.from(chunk), { stream: true }));
	outputs.push(decoder.decode());
	return { ignoreBOM, chunks: chunks.map(hex), outputs };
}

const runs = [];
for (const ignoreBOM of [true, false]) {
	for (const input of inputs) {
		if (!ignoreBOM && hasLaterBom(input)) continue;
		for (let split = 0; split <= input.length; split++) {
			runs.push(record(ignoreBOM, [input.slice(0, split), input.slice(split)]));
		}
		runs.push(record(ignoreBOM, input.map((byte) => [byte])));
	}
}
process.stdout.write(`[\n${runs.map((run) => JSON.stringify(run)).join(",\n")}\n]\n`);
