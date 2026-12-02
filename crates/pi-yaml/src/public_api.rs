//! Port of yaml 2.9.0 dist/public-api.js: `parse` and `parseDocument` with the default options.

use crate::compose::composer::Composer;
use crate::doc::document::Document;
use crate::errors::{ErrorEnd, YamlError, prettify_error};
use crate::nodes::to_js::document_to_js;
use crate::parse::line_counter::LineCounter;
use crate::parse::parser::Parser;
use crate::value::Parsed;

/// `parseDocument(source)`: the first document, with its errors made pretty.
pub fn parse_document(source: &str) -> Document {
    let mut parser = Parser::new();
    let tokens = parser.parse(source);
    let mut line_counter = LineCounter::default();
    for &start in &parser.line_starts {
        line_counter.add_new_line(start);
    }
    let mut composer = Composer::new();
    let source_len = source.chars().count();
    let mut docs = composer.compose(&tokens, true, source_len).into_iter();
    let mut doc = docs.next().expect("compose(forceDoc) yields a document");
    if let Some(next) = docs.next() {
        doc.errors.push(YamlError::parse_error(
            (next.range[0], ErrorEnd::At(next.range[1])),
            "MULTIPLE_DOCS",
            "Source contains multiple documents; please use YAML.parseAllDocuments()",
        ));
    }
    for error in &mut doc.errors {
        prettify_error(source, &line_counter, error);
    }
    doc
}

/// `YAML.parse(src)`: the document's value, or its first error.
pub fn parse(src: &str) -> Result<Parsed, YamlError> {
    let mut doc = parse_document(src);
    if !doc.errors.is_empty() {
        return Err(doc.errors.swap_remove(0));
    }
    document_to_js(&doc)
}

#[cfg(test)]
mod tests {
    use super::parse;

    /// Parses on a thread with a 2 MiB stack, the default of spawned threads: `Ok(())` or the error message.
    fn parse_on_small_stack(src: String) -> Result<(), String> {
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || parse(&src).map(drop).map_err(|error| error.message))
            .expect("spawn")
            .join()
            .expect("no stack overflow")
    }

    fn flow_seq(depth: usize) -> String {
        format!("{}{}", "[".repeat(depth), "]".repeat(depth))
    }

    fn flow_map(depth: usize) -> String {
        format!("{}x{}", "{a: ".repeat(depth), "}".repeat(depth))
    }

    fn block_seq(depth: usize) -> String {
        format!("{}x", "- ".repeat(depth))
    }

    fn block_map(depth: usize) -> String {
        (0..depth)
            .map(|i| format!("{}a:", " ".repeat(i)))
            .collect::<Vec<_>>()
            .join("\n")
            + " x"
    }

    /// The deepest document of each kind that Node 24 parsed, and where it reported the overflow one level deeper
    /// and far deeper (lib.rs, `STACK_SIZE`).
    #[test]
    fn nesting_follows_the_depths_node_reached() {
        type Kind = (fn(usize) -> String, usize, &'static str);
        let kinds: [Kind; 4] = [
            (flow_seq, 727, "line 1, column 727"),
            (flow_map, 744, "line 1, column 2977"),
            (block_seq, 855, "line 1, column 1711"),
            (block_map, 836, "line 836, column 836"),
        ];
        for (make, deepest, position) in kinds {
            assert_eq!(parse_on_small_stack(make(deepest)), Ok(()), "{deepest}");
            for depth in [deepest + 1, deepest + 50, deepest + 1000] {
                let error = parse_on_small_stack(make(depth)).expect_err("too deep");
                assert!(
                    error.starts_with(&format!("Maximum call stack size exceeded at {position}:")),
                    "{depth}: {error}"
                );
            }
        }
        // Far deeper documents also end in the error rather than a stack overflow, dropping included.
        assert!(parse_on_small_stack(flow_seq(100_000)).is_err());
    }

    /// Kinds add up: a block map holding flow sequences holds one sequence less.
    #[test]
    fn mixed_nesting_adds_up() {
        assert_eq!(
            parse_on_small_stack(format!("k: {}", flow_seq(726))),
            Ok(())
        );
        assert!(parse_on_small_stack(format!("k: {}", flow_seq(727))).is_err());
    }

    /// The audit's maps that merge themselves: upstream recurses until the stack runs out.
    #[test]
    fn a_map_that_merges_itself_runs_out_of_stack() {
        for src in [
            "&a {!!merge <<: *a}",
            "&a {x: 1, !!merge <<: *a}",
            "a: &a {b: 1, !!merge <<: [*a]}",
            "&a [ {!!merge <<: *a} ]",
        ] {
            let error = std::thread::Builder::new()
                .stack_size(2 << 20)
                .spawn(move || parse(src).map(drop))
                .expect("spawn")
                .join()
                .expect("no stack overflow")
                .expect_err(src);
            assert_eq!(
                (error.name, error.message.as_str()),
                ("RangeError", "Maximum call stack size exceeded"),
                "{src}"
            );
        }
    }

    /// Every alias of an anchor is the same object, so aliases of a large anchor cost nothing. The audit's
    /// documents: an anchor of 1,000 empty arrays with 5,000 aliases, and one of 30,000 with 10,000.
    #[test]
    fn aliases_share_their_anchor() {
        use crate::nodes::to_js::ALIAS_COUNT_VISITS;
        for (items, aliases) in [(1_000, 5_000), (30_000, 10_000)] {
            let mut src = format!("x0: &x0 [{}]\n", vec!["[]"; items].join(","));
            for i in 0..aliases {
                src += &format!("k{i}: *x0\n");
            }
            ALIAS_COUNT_VISITS.with(|visits| visits.set(0));
            let parsed = parse(&src).expect("parses");
            // The anchor's array, its items and the top-level object.
            assert_eq!(parsed.heap.len(), items + 2);
            // The alias count limit walks the anchor once, not once per alias: about 30,000 visits for the second
            // document instead of 300 million. Counted, not timed, so a loaded machine can't fail it.
            let visits = ALIAS_COUNT_VISITS.with(std::cell::Cell::get);
            assert!(visits <= items + 1, "{visits} visits");
        }
    }

    /// An alias inside its own anchor refers to the anchor's object: a cycle, as in JavaScript.
    #[test]
    fn an_alias_inside_its_anchor_makes_a_cycle() {
        use crate::value::{Object, Value};
        let parsed = parse("&a [*a]").unwrap();
        let Value::Object(id) = parsed.value else {
            panic!("an array")
        };
        assert_eq!(parsed.heap.get(id), &Object::Array(vec![Value::Object(id)]));
        assert_eq!(
            parsed.to_json(),
            Err("Converting circular structure to JSON".to_owned())
        );
    }
}
