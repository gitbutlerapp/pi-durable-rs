//! Port of yaml 2.9.0 dist/compose/resolve-block-seq.js.

use super::compose_node::{compose_empty_node, compose_node};
use super::composer::{ComposeContext, ErrorSource, OnError};
use super::resolve_props::{ResolvePropsOptions, resolve_props};
use crate::nodes::node::{NodeId, NodeKind, SeqClass, SeqItem};
use crate::parse::cst::{Token, TokenType};
use crate::schema::tags::OMAP_TAG;

pub fn resolve_block_seq(
    ctx: &mut ComposeContext,
    bs: &Token,
    on_error: &mut OnError,
    tag: Option<&'static str>,
) -> NodeId {
    let class = if tag == Some(OMAP_TAG) {
        SeqClass::YamlOMap
    } else {
        SeqClass::YamlSeq
    };
    let seq = ctx.nodes.add(NodeKind::Seq {
        class,
        flow: false,
        items: Vec::new(),
    });
    if ctx.at_root {
        ctx.at_root = false;
    }
    if ctx.at_key {
        ctx.at_key = false;
    }
    let mut offset = bs.offset;
    let mut comment_end: Option<usize> = None;
    for item in &bs.items {
        let start = &item.start;
        let value = item.value.as_deref();
        let props = resolve_props(
            start,
            ResolvePropsOptions {
                flow: None,
                indicator: TokenType::SeqItemInd,
                next: value,
                offset,
                parent_indent: bs.indent,
                start_on_newline: true,
            },
            on_error,
        );
        if props.found.is_none() {
            if props.anchor.is_some() || props.tag.is_some() || value.is_some() {
                if value.is_some_and(|value| value.ty == TokenType::BlockSeq) {
                    on_error.error(
                        ErrorSource::Offset(props.end),
                        "BAD_INDENT",
                        "All sequence items must start at the same column",
                    );
                } else {
                    on_error.error(
                        ErrorSource::Offset(offset),
                        "MISSING_CHAR",
                        "Sequence item without - indicator",
                    );
                }
            } else {
                comment_end = Some(props.end);
                if !props.comment.is_empty() {
                    ctx.nodes.get_mut(seq).comment = props.comment.clone();
                }
                continue;
            }
        }
        let node = match value {
            Some(value) => compose_node(ctx, value, &props, on_error),
            None => compose_empty_node(ctx, props.end, Some(start), None, &props, on_error),
        };
        offset = ctx.nodes.get(node).range[2];
        if let NodeKind::Seq { items, .. } = &mut ctx.nodes.get_mut(seq).kind {
            items.push(SeqItem::Node(node));
        }
    }
    ctx.nodes.get_mut(seq).range = [bs.offset, offset, comment_end.unwrap_or(offset)];
    seq
}
