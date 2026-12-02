//! Port of yaml 2.9.0 dist/compose/compose-doc.js.

use super::compose_node::{compose_empty_node, compose_node};
use super::composer::{ComposeContext, ErrorSource, OnError};
use super::resolve_end::resolve_end;
use super::resolve_props::{ResolvePropsOptions, resolve_props};
use crate::doc::directives::Directives;
use crate::doc::document::Document;
use crate::nodes::node::Nodes;
use crate::parse::cst::{Token, TokenType};

pub fn compose_doc(directives: &mut Directives, token: &Token, on_error: &mut OnError) -> Document {
    let offset = token.offset;
    let start = &token.start;
    let value = token.value.as_deref();
    let end = token.end.as_deref();
    let doc_directives = directives.at_document();
    let mut ctx = ComposeContext {
        at_key: false,
        at_root: true,
        directives: doc_directives,
        nodes: Nodes::default(),
        strict: true,
        pushed_tags: Vec::new(),
        depth: 0,
        stack_used: 0,
        unwind_to: None,
    };
    let props = resolve_props(
        start,
        ResolvePropsOptions {
            flow: None,
            indicator: TokenType::DocStart,
            next: value.or_else(|| end.and_then(|end| end.first())),
            offset,
            parent_indent: 0,
            start_on_newline: true,
        },
        on_error,
    );
    if props.found.is_some() {
        ctx.directives.doc_start = true;
        if let Some(value) = value
            && (value.ty == TokenType::BlockMap || value.ty == TokenType::BlockSeq)
            && !props.has_newline
        {
            on_error.error(
                ErrorSource::Offset(props.end),
                "MISSING_CHAR",
                "Block collection cannot start on same line with directives-end marker",
            );
        }
    }
    let contents = match value {
        Some(value) => compose_node(&mut ctx, value, &props, on_error),
        None => compose_empty_node(&mut ctx, props.end, Some(start), None, &props, on_error),
    };
    let content_end = ctx.nodes.get(contents).range[2];
    let re = resolve_end(end, content_end, false, on_error);
    let mut doc = Document::new(ctx.directives);
    doc.nodes = ctx.nodes;
    doc.pushed_tags = ctx.pushed_tags;
    doc.contents = Some(contents);
    doc.range = [offset, content_end, re.offset];
    doc
}
