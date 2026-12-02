//! Port of yaml 2.9.0 dist/public-api.js: `parse` and `parseDocument` with the default options.

use crate::compose::composer::Composer;
use crate::doc::document::Document;
use crate::errors::{ErrorEnd, YamlError, prettify_error};
use crate::nodes::to_js::document_to_js;
use crate::parse::line_counter::LineCounter;
use crate::parse::parser::Parser;
use crate::value::Value;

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
pub fn parse(src: &str) -> Result<Value, YamlError> {
    let mut doc = parse_document(src);
    if !doc.errors.is_empty() {
        return Err(doc.errors.swap_remove(0));
    }
    document_to_js(&doc)
}

#[cfg(test)]
mod tests {
    use super::parse;

    /// Parses on a thread with a 2 MiB stack, the default of spawned threads.
    fn parse_on_small_stack(src: String) -> Result<bool, String> {
        std::thread::Builder::new()
            .stack_size(2 << 20)
            .spawn(move || {
                parse(&src)
                    .map(|value| value.to_json().is_some())
                    .map_err(|error| error.message)
            })
            .expect("spawn")
            .join()
            .expect("no stack overflow")
    }

    /// Documents with `depth` nested collections.
    fn nested(depth: usize) -> [String; 3] {
        let flow_of = |depth: usize| format!("{}{}", "[".repeat(depth), "]".repeat(depth));
        let flow = flow_of(depth);
        let block = (0..depth)
            .map(|i| format!("{}a:", " ".repeat(i)))
            .collect::<Vec<_>>()
            .join("\n")
            + " x";
        // The block map around the key is one of the collections.
        let key = format!("? {}\n: v", flow_of(depth - 1));
        [flow, block, key]
    }

    #[test]
    fn nesting_up_to_the_limit_parses() {
        for src in nested(crate::MAX_DEPTH) {
            assert_eq!(parse_on_small_stack(src), Ok(true));
        }
    }

    #[test]
    fn nesting_past_the_limit_is_a_resource_exhaustion_error() {
        for src in nested(crate::MAX_DEPTH + 1) {
            let error = parse_on_small_stack(src).expect_err("too deep");
            assert!(
                error.starts_with("Maximum call stack size exceeded at line "),
                "{error}"
            );
        }
        // Far deeper documents also end in the error rather than a stack overflow, dropping included.
        let deep = 100_000;
        let src = format!("{}{}", "[".repeat(deep), "]".repeat(deep));
        assert!(parse_on_small_stack(src).is_err());
    }
}
