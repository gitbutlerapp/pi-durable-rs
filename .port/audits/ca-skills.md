# Audit of ca-skills at e1c34a951

I couldn't run the Rust side: the audit rules forbid cargo. I ran upstream's `yaml` 2.9.0 at the pin on about 200 frontmatter inputs, read `crates/pi-coding-agent/src/utils/frontmatter.rs` and granit-parser 1.3.0's source, and worked out what Rust returns for each input. Each finding below shows the input and upstream's result.

These match upstream and are not findings:
- **Plain scalars:** decimal, `0x`/`0o`, `+1`, `007`, `08`, `.5`, `5.`, `1e3`, `1e400`, `.inf`/`.nan` as values, the `True`/`TRUE`/`Null`/`~` spellings, `yes`/`on`/dates/`1_000`/`0X1F`/`.Nan` as strings.
- **Keys:** `<<` stays a literal key, duplicate scalar keys error, and number and boolean keys become strings.
- **Parsing edges:** empty and comment-only frontmatter, top-level scalars, BOM and CRLF handling.
- **Tests and source:** the test ports, the fixtures (byte-identical to upstream), the source-info and diagnostics JSON, the skill error texts, and the XML prompt format.
- **Skips:** there are no `// skip:` or `#[ignore]` markers.

AUDIT: findings
FINDINGS:
- [format-differs] crates/pi-coding-agent/src/utils/frontmatter.rs:259: upstream resolves a scalar by its explicit tag. `a: !!int "3"` gives 3, `a: !!bool "true"` gives true, `a: !!null ""` gives null. `a: !!float 3`, `a: !!int 1.5`, `a: !custom 3`, `a: ! 3` and `a: !<tag:yaml.org,2002:str> 3` all stay the strings "3" or "1.5". `!!timestamp`, `!!binary`, `!!set` and `!!omap` become a Date, Buffer, Set and Map. Rust ignores every tag except the `!!str` shorthand: quoted scalars are always strings and plain ones go through core resolution. So Rust gives "3", "true" and "" for the first three, and 3 and 1.5 for the second group, and treats the verbatim str tag as a plain scalar.
- [format-differs] crates/pi-coding-agent/src/utils/frontmatter.rs:285: upstream turns `.inf` and `.nan` keys into "Infinity" and "NaN" (`.inf: a` gives `{"Infinity":"a"}`), and `.nan: a\n.nan: b` gives `{"NaN":"b"}` because NaN !== NaN. `null: a\n.inf: b` gives `{"":"a","Infinity":"b"}`. Rust makes both values JSON null, so `.inf: a` gives `{"":"a"}`. The other two inputs fail with "Map keys must be unique" at line 203.
- [bug] crates/pi-coding-agent/src/utils/frontmatter.rs:203: upstream only finds a repeated key when both keys are the same node or scalars with equal values, so `? [1,2]\n: a\n? [1,2]\n: b` parses to `{"[ 1, 2 ]":"b"}`. Rust compares collection keys by value and throws "Map keys must be unique", at the position of the collection's end event.
- [format-differs] crates/pi-coding-agent/src/utils/frontmatter.rs:344: upstream writes collection keys in flow style with quoting, so `? - x\n  - "a b"\n: v` and `? {a: "x:y"}\n: v` give the keys `[ x, "a b" ]` and `{ a: "x:y" }`. Rust never quotes and gives `[ x, a b ]` and `{ a: x:y }`.
- [format-differs] crates/pi-coding-agent/src/utils/frontmatter.rs:295: upstream reads `0x` and `0o` integers with `parseInt`, which rounds once. `a: 0x2308e724df1c616` gives 157782608543073820 and `a: 0o05012305540705412117352` gives 46303959740796410000. Rust's f64 multiply-and-add rounds at every digit and gives 157782608543073800 and 46303959740796400000. About 9% of random 14 to 23 digit hex values differ.
- [missing-check] crates/pi-coding-agent/src/utils/frontmatter.rs:173: upstream throws "Excessive alias count indicates a resource exhaustion attack" once aliases expand past `maxAliasCount` 100. This already happens for `a: &a 1` followed by 150 lines `kN: *a`, and for a ten-level billion-laughs document. Rust has no limit and clones every alias, so a crafted SKILL.md exhausts memory instead of producing a diagnostic.
- [error-text] crates/pi-coding-agent/src/utils/frontmatter.rs:176: upstream reports `a: *nope` as "Unresolved alias (the anchor must be set before the alias): nope", with no position. granit raises UnknownAnchor before this branch runs, so Rust gives "While parsing node, found unknown anchor at line 1, column 4:" plus an excerpt. The Rust "Unresolved alias at line…" text at this line does not match upstream's either.
- [error-text] crates/pi-coding-agent/src/utils/frontmatter.rs:222: upstream reports an unclosed flow collection followed by a line at column 0 at the start of that line. `a: [x\nb: 1` gives "Flow sequence in block collection must be sufficiently indented and end with a ] at line 2, column 1:\n\na: [x\nb: 1\n^\n", and `a: {x: 1\nb: 2` gives the "Flow map…" message at the same spot. Rust always uses the end of the input and gives "line 2, column 5" with the excerpt "b: 1\n    ^".
- [format-differs] crates/pi-coding-agent/src/utils/frontmatter.rs:429: upstream's pointer has one `^` per column of the error range. `a: 1\n...\nb: 2` gives "Source contains multiple documents; please use YAML.parseAllDocuments() at line 3, column 1:\n\n...\nb: 2\n^^^^\n". Rust always writes a single `^`.
- [error-text] crates/pi-coding-agent/src/utils/frontmatter.rs:240: every other syntax error keeps granit-parser's message and position. Skill diagnostics show these texts. Upstream's message for each kind:
  - "Nested mappings are not allowed in compact mappings" for `description: Use this: when X` (line 1, column 14), `a: b: c`, `a: 1\n b: 2`.
  - "Unexpected scalar at node end" for `description: "foo" bar` (line 1, column 20, `^^^`), `description: 'foo' bar`, `- a\nb: c`, `- x\n-y`.
  - "Implicit keys need to be on a single line" for `a\nb: c`, `a: b\n- c`.
  - "Implicit map keys need to be followed by map values" for `a: |\nx`.
  - "All mapping items must start at the same column" for `a:\n  b: 1\n c: 2`, `a: x\n# c\n  y`, `a: x #c\n  y`.
  - "Tabs are not allowed as indentation" for `\ta: b`, `a:\n\t- b`.
  - "Plain value cannot start with reserved character @" (and the backtick variant) for `a: @x`, `@x`, ``a: `x``.
  - "Invalid escape sequence \q" for `a: "\q"`, and "Invalid escape sequence \x4"" for `a: "\x4"`.
  - "Unexpected block-seq-ind on same line with key" for `a: - x`, `a: -`.
  - "Unexpected flow-seq-end token in YAML stream: "]"" for `a: [1, 2]]` and `a: ]`, and the matching flow-map-end message for `a: {b: 1}}` and `a: }`.
  - "Block scalar header includes extra characters: |0" for `a: |0\n  x`, `a: |x\n  y`.
  - "Anchor cannot be an empty string" for `a: &`, and "Alias cannot be an empty string" for `a: *`.
  - "Could not resolve tag: !e!foo" for `a: !e!foo 3`.
  - "Verbatim tags aren't resolved, so !<!> is invalid." for `a: !<!> x`.
