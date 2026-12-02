//! Port of yaml 2.9.0 dist/compose/composer.js.
//!
//! The composer turns the parser's CST tokens into documents. Here it also holds what upstream passes around as
//! `ctx` and `onError`: [`ComposeContext`] and [`OnError`].
//!
//! Not ported: document comments (`parsePrelude`, `decorate`'s comment handling) and warnings, which `YAML.parse` does not
//! return. Upstream's warnings only reach `console.warn`.

use super::compose_doc::compose_doc;
use super::resolve_end::resolve_end;
use crate::doc::directives::Directives;
use crate::doc::document::Document;
use crate::errors::{ErrorEnd, YamlError};
use crate::nodes::node::Nodes;
use crate::parse::cst::{Token, TokenType};

/// `source.length` of a token's source, in chars.
pub fn len(s: &str) -> usize {
    s.chars().count()
}

/// What upstream passes as the first argument of `onError`, turned into a range by `getErrorPos`.
pub enum ErrorSource<'a> {
    Offset(usize),
    Range(usize, usize),
    Token(&'a Token),
}

impl ErrorSource<'_> {
    fn pos(&self) -> (usize, ErrorEnd) {
        match self {
            ErrorSource::Offset(offset) => (*offset, ErrorEnd::NextUnit),
            ErrorSource::Range(start, end) => (*start, ErrorEnd::At(*end)),
            ErrorSource::Token(token) => (
                token.offset,
                ErrorEnd::At(token.offset + len(&token.source)),
            ),
        }
    }
}

/// `onError`: collects errors in order. Warnings are dropped.
#[derive(Debug, Default)]
pub struct OnError {
    pub errors: Vec<YamlError>,
    /// Set while the composer unwinds from a stack overflow (see [`crate::STACK_SIZE`]): upstream's thrown `RangeError`
    /// skips the rest of the collections it passes, so they report nothing.
    pub unwinding: bool,
}

impl OnError {
    pub fn error(
        &mut self,
        source: ErrorSource<'_>,
        code: &'static str,
        message: impl Into<String>,
    ) {
        if self.unwinding {
            return;
        }
        self.errors
            .push(YamlError::parse_error(source.pos(), code, message));
    }

    /// A call of `onError(..., warning = true)`: `YAML.parse` only logs it.
    pub fn warning(&mut self) {}

    /// `onError(source, code, message, warning)` where `warning` is computed.
    pub fn report(
        &mut self,
        source: ErrorSource<'_>,
        code: &'static str,
        message: impl Into<String>,
        warning: bool,
    ) {
        if !warning {
            self.error(source, code, message);
        }
    }
}

/// `ComposeContext` with the document's node arena.
pub struct ComposeContext {
    pub at_key: bool,
    pub at_root: bool,
    pub directives: Directives,
    pub nodes: Nodes,
    /// `options.strict`, true by default.
    pub strict: bool,
    /// The known collection tags pushed onto `schema.tags`.
    pub pushed_tags: Vec<&'static str>,
    /// How many collections enclose the node being composed.
    pub depth: usize,
    /// The call stack upstream's composer would use for the collections that enclose the node; see
    /// [`crate::STACK_SIZE`].
    pub stack_used: u64,
    /// While unwinding from a stack overflow: the depth of the collection whose `composeNode` catches it.
    pub unwind_to: Option<usize>,
}

/// `Composer`.
pub struct Composer {
    doc: Option<Document>,
    at_directives: bool,
    on_error: OnError,
    directives: Directives,
}

impl Default for Composer {
    fn default() -> Self {
        Composer::new()
    }
}

impl Composer {
    pub fn new() -> Self {
        Composer {
            doc: None,
            at_directives: false,
            on_error: OnError::default(),
            directives: Directives::with_version("1.2"),
        }
    }

    /// `decorate(doc, afterDoc)` without the comments.
    fn decorate(&mut self, doc: &mut Document, after_doc: bool) {
        let errors = std::mem::take(&mut self.on_error.errors);
        if after_doc {
            doc.errors.extend(errors);
        } else {
            doc.errors = errors;
        }
    }

    /// Compose tokens into documents. `force_doc` and `end_offset` as upstream's.
    pub fn compose(
        &mut self,
        tokens: &[Token],
        force_doc: bool,
        end_offset: usize,
    ) -> Vec<Document> {
        let mut docs = Vec::new();
        for token in tokens {
            self.next(token, &mut docs);
        }
        self.end(force_doc, end_offset, &mut docs);
        docs
    }

    /// Advance the composer by one CST token.
    fn next(&mut self, token: &Token, docs: &mut Vec<Document>) {
        match token.ty {
            TokenType::Directive => {
                let on_error = &mut self.on_error;
                self.directives
                    .add(&token.source, |offset, message, warning| {
                        let start = token.offset + offset;
                        let end = token.offset + len(&token.source);
                        on_error.report(
                            ErrorSource::Range(start, end),
                            "BAD_DIRECTIVE",
                            message,
                            warning,
                        );
                    });
                self.at_directives = true;
            }
            TokenType::Document => {
                let mut doc = compose_doc(&mut self.directives, token, &mut self.on_error);
                if self.at_directives && !doc.directives.doc_start {
                    self.on_error.error(
                        ErrorSource::Token(token),
                        "MISSING_CHAR",
                        "Missing directives-end/doc-start indicator line",
                    );
                }
                self.decorate(&mut doc, false);
                if let Some(prev) = self.doc.take() {
                    docs.push(prev);
                }
                self.doc = Some(doc);
                self.at_directives = false;
            }
            TokenType::ByteOrderMark | TokenType::Space => {}
            TokenType::Comment | TokenType::Newline => {}
            TokenType::Error => {
                let msg = if token.source.is_empty() {
                    token.message.clone()
                } else {
                    format!(
                        "{}: {}",
                        token.message,
                        serde_json::Value::String(token.source.clone())
                    )
                };
                let error = YamlError::parse_error(
                    ErrorSource::Token(token).pos(),
                    "UNEXPECTED_TOKEN",
                    msg,
                );
                match &mut self.doc {
                    Some(doc) if !self.at_directives => doc.errors.push(error),
                    _ => self.on_error.errors.push(error),
                }
            }
            TokenType::DocEnd => {
                let Some(mut doc) = self.doc.take() else {
                    self.on_error.error(
                        ErrorSource::Token(token),
                        "UNEXPECTED_TOKEN",
                        "Unexpected doc-end without preceding document",
                    );
                    return;
                };
                doc.directives.doc_end = true;
                let end = resolve_end(
                    token.end.as_deref(),
                    token.offset + len(&token.source),
                    true,
                    &mut self.on_error,
                );
                self.decorate(&mut doc, true);
                doc.range[2] = end.offset;
                self.doc = Some(doc);
            }
            _ => self.on_error.error(
                ErrorSource::Token(token),
                "UNEXPECTED_TOKEN",
                format!("Unsupported token {}", token.ty.as_str()),
            ),
        }
    }

    /// Call at end of input to yield any remaining document.
    fn end(&mut self, force_doc: bool, end_offset: usize, docs: &mut Vec<Document>) {
        if let Some(mut doc) = self.doc.take() {
            self.decorate(&mut doc, true);
            docs.push(doc);
        } else if force_doc {
            let mut doc = Document::new(self.directives.at_document());
            if self.at_directives {
                self.on_error.error(
                    ErrorSource::Offset(end_offset),
                    "MISSING_CHAR",
                    "Missing directives-end indicator line",
                );
            }
            doc.range = [0, end_offset, end_offset];
            self.decorate(&mut doc, false);
            docs.push(doc);
        }
    }
}
