//! Port of yaml 2.9.0 dist/compose/resolve-flow-collection.js.

use super::compose_node::{compose_empty_node, compose_node};
use super::composer::{ComposeContext, ErrorSource, OnError, len};
use super::resolve_end::resolve_end;
use super::resolve_props::{ResolvePropsOptions, resolve_props};
use super::util_contains_newline::contains_newline;
use super::util_map_includes::map_includes;
use crate::nodes::node::{MapClass, NodeId, NodeKind, Pair, SeqClass, SeqItem, append_comment};
use crate::parse::cst::{Token, TokenType};
use crate::schema::tags::{OMAP_TAG, SET_TAG};

const BLOCK_MSG: &str = "Block collections are not allowed within flow collections";

fn is_block(token: Option<&Token>) -> bool {
    token.is_some_and(|token| token.ty == TokenType::BlockMap || token.ty == TokenType::BlockSeq)
}

pub fn resolve_flow_collection(
    ctx: &mut ComposeContext,
    fc: &Token,
    on_error: &mut OnError,
    tag: Option<&'static str>,
) -> NodeId {
    let fc_start = fc.flow_start.as_deref().expect("flow collection start");
    let is_map = fc_start.source == "{";
    let fc_name = if is_map { "flow map" } else { "flow sequence" };
    let coll = if is_map {
        ctx.nodes.add(NodeKind::Map {
            class: if tag == Some(SET_TAG) {
                MapClass::YamlSet
            } else {
                MapClass::YamlMap
            },
            flow: true,
            items: Vec::new(),
        })
    } else {
        ctx.nodes.add(NodeKind::Seq {
            class: if tag == Some(OMAP_TAG) {
                SeqClass::YamlOMap
            } else {
                SeqClass::YamlSeq
            },
            flow: true,
            items: Vec::new(),
        })
    };
    let at_root = ctx.at_root;
    if at_root {
        ctx.at_root = false;
    }
    if ctx.at_key {
        ctx.at_key = false;
    }
    let mut offset = fc.offset + len(&fc_start.source);
    for (i, coll_item) in fc.items.iter().enumerate() {
        let start = &coll_item.start;
        let key = coll_item.key.as_deref();
        let sep = coll_item.sep.as_deref();
        let value = coll_item.value.as_deref();
        let mut props = resolve_props(
            start,
            ResolvePropsOptions {
                flow: Some(fc_name),
                indicator: TokenType::ExplicitKeyInd,
                next: key.or_else(|| sep.and_then(|sep| sep.first())),
                offset,
                parent_indent: fc.indent,
                start_on_newline: false,
            },
            on_error,
        );
        if props.found.is_none() {
            if props.anchor.is_none() && props.tag.is_none() && sep.is_none() && value.is_none() {
                if i == 0
                    && let Some(comma) = props.comma
                {
                    on_error.error(
                        ErrorSource::Token(comma),
                        "UNEXPECTED_TOKEN",
                        format!("Unexpected , in {fc_name}"),
                    );
                } else if i + 1 < fc.items.len() {
                    on_error.error(
                        ErrorSource::Offset(props.start),
                        "UNEXPECTED_TOKEN",
                        format!("Unexpected empty item in {fc_name}"),
                    );
                }
                append_comment(&mut ctx.nodes.get_mut(coll).comment, &props.comment);
                offset = props.end;
                continue;
            }
            if !is_map && ctx.strict && contains_newline(key) == Some(true) {
                on_error.error(
                    ErrorSource::Token(key.expect("checked by contains_newline")),
                    "MULTILINE_IMPLICIT_KEY",
                    "Implicit keys of flow sequence pairs need to be on a single line",
                );
            }
        }
        if i == 0 {
            if let Some(comma) = props.comma {
                on_error.error(
                    ErrorSource::Token(comma),
                    "UNEXPECTED_TOKEN",
                    format!("Unexpected , in {fc_name}"),
                );
            }
        } else {
            if props.comma.is_none() {
                on_error.error(
                    ErrorSource::Offset(props.start),
                    "MISSING_CHAR",
                    format!("Missing , between {fc_name} items"),
                );
            }
            if !props.comment.is_empty() {
                let mut prev_item_comment = String::new();
                for st in start {
                    match st.ty {
                        TokenType::Comma | TokenType::Space => {}
                        TokenType::Comment => {
                            prev_item_comment = st.source.chars().skip(1).collect();
                            break;
                        }
                        _ => break,
                    }
                }
                // Upstream throws a TypeError where no item comes before; the port drops the comment there.
                if !prev_item_comment.is_empty()
                    && let Some(prev) = last_item_node(ctx, coll)
                {
                    append_comment(&mut ctx.nodes.get_mut(prev).comment, &prev_item_comment);
                    // props.comment.substring(prevItemComment.length + 1), in UTF-16 units
                    let skip = prev_item_comment.encode_utf16().count() + 1;
                    props.comment = pi_js::utf16_substring(&props.comment, skip, None);
                }
            }
        }
        if !is_map && sep.is_none() && props.found.is_none() {
            let value_node = match value {
                Some(value) => compose_node(ctx, value, &props, on_error),
                None => compose_empty_node(ctx, props.end, sep, None, &props, on_error),
            };
            if let NodeKind::Seq { items, .. } = &mut ctx.nodes.get_mut(coll).kind {
                items.push(SeqItem::Node(value_node));
            }
            let range = ctx.nodes.get(value_node).range;
            offset = range[2];
            if is_block(value) {
                on_error.error(
                    ErrorSource::Range(range[0], range[1]),
                    "BLOCK_IN_FLOW",
                    BLOCK_MSG,
                );
            }
        } else {
            ctx.at_key = true;
            let key_start = props.end;
            let key_node = match key {
                Some(key) => compose_node(ctx, key, &props, on_error),
                None => compose_empty_node(ctx, key_start, Some(start), None, &props, on_error),
            };
            let key_range = ctx.nodes.get(key_node).range;
            if is_block(key) {
                on_error.error(
                    ErrorSource::Range(key_range[0], key_range[1]),
                    "BLOCK_IN_FLOW",
                    BLOCK_MSG,
                );
            }
            ctx.at_key = false;
            let value_props = resolve_props(
                sep.unwrap_or(&[]),
                ResolvePropsOptions {
                    flow: Some(fc_name),
                    indicator: TokenType::MapValueInd,
                    next: value,
                    offset: key_range[2],
                    parent_indent: fc.indent,
                    start_on_newline: false,
                },
                on_error,
            );
            if let Some(found) = value_props.found {
                if !is_map && props.found.is_none() && ctx.strict {
                    if let Some(sep) = sep {
                        for st in sep {
                            if std::ptr::eq(st, found) {
                                break;
                            }
                            if st.ty == TokenType::Newline {
                                on_error.error(
                                    ErrorSource::Token(st),
                                    "MULTILINE_IMPLICIT_KEY",
                                    "Implicit keys of flow sequence pairs need to be on a single line",
                                );
                                break;
                            }
                        }
                    }
                    if props.start + 1024 < found.offset {
                        on_error.error(
                            ErrorSource::Token(found),
                            "KEY_OVER_1024_CHARS",
                            "The : indicator must be at most 1024 chars after the start of an implicit flow sequence key",
                        );
                    }
                }
            } else if let Some(value) = value {
                // 'source' in value && value.source?.[0] === ':'
                let has_source = !matches!(
                    value.ty,
                    TokenType::Document
                        | TokenType::BlockMap
                        | TokenType::BlockSeq
                        | TokenType::FlowCollection
                );
                if has_source && value.source.starts_with(':') {
                    on_error.error(
                        ErrorSource::Token(value),
                        "MISSING_CHAR",
                        format!("Missing space after : in {fc_name}"),
                    );
                } else {
                    on_error.error(
                        ErrorSource::Offset(value_props.start),
                        "MISSING_CHAR",
                        format!("Missing , or : between {fc_name} items"),
                    );
                }
            }
            let value_node = match value {
                Some(value) => Some(compose_node(ctx, value, &value_props, on_error)),
                None if value_props.found.is_some() => Some(compose_empty_node(
                    ctx,
                    value_props.end,
                    sep,
                    None,
                    &value_props,
                    on_error,
                )),
                None => None,
            };
            if let Some(value_node) = value_node {
                if is_block(value) {
                    let range = ctx.nodes.get(value_node).range;
                    on_error.error(
                        ErrorSource::Range(range[0], range[1]),
                        "BLOCK_IN_FLOW",
                        BLOCK_MSG,
                    );
                }
            } else {
                append_comment(
                    &mut ctx.nodes.get_mut(key_node).comment,
                    &value_props.comment,
                );
            }
            let pair = Pair {
                key: Some(key_node),
                value: value_node,
            };
            if is_map {
                if map_includes(&ctx.nodes, ctx.nodes.map_items(coll), key_node) {
                    on_error.error(
                        ErrorSource::Offset(key_start),
                        "DUPLICATE_KEY",
                        "Map keys must be unique",
                    );
                }
                if let NodeKind::Map { items, .. } = &mut ctx.nodes.get_mut(coll).kind {
                    items.push(pair);
                }
            } else {
                let map = ctx.nodes.add(NodeKind::Map {
                    class: MapClass::YamlMap,
                    flow: true,
                    items: vec![pair],
                });
                let end_range = ctx.nodes.get(value_node.unwrap_or(key_node)).range;
                ctx.nodes.get_mut(map).range = [key_range[0], end_range[1], end_range[2]];
                if let NodeKind::Seq { items, .. } = &mut ctx.nodes.get_mut(coll).kind {
                    items.push(SeqItem::Node(map));
                }
            }
            offset = match value_node {
                Some(value_node) => ctx.nodes.get(value_node).range[2],
                None => value_props.end,
            };
        }
    }
    let expected_end = if is_map { "}" } else { "]" };
    let mut ee: Vec<&Token> = fc.end.iter().flatten().collect();
    let ce = if ee.is_empty() {
        None
    } else {
        Some(ee.remove(0))
    };
    let mut ce_pos = offset;
    if let Some(ce) = ce
        && ce.source == expected_end
    {
        ce_pos = ce.offset + len(&ce.source);
    } else {
        let name = if is_map { "Flow map" } else { "Flow sequence" };
        let msg = if at_root {
            format!("{name} must end with a {expected_end}")
        } else {
            format!(
                "{name} in block collection must be sufficiently indented and end with a {expected_end}"
            )
        };
        on_error.error(
            ErrorSource::Offset(offset),
            if at_root {
                "MISSING_CHAR"
            } else {
                "BAD_INDENT"
            },
            msg,
        );
        if let Some(ce) = ce
            && len(&ce.source) != 1
        {
            ee.insert(0, ce);
        }
    }
    let range = if !ee.is_empty() {
        let ee: Vec<Token> = ee.into_iter().cloned().collect();
        let end = resolve_end(Some(&ee), ce_pos, ctx.strict, on_error);
        append_comment(&mut ctx.nodes.get_mut(coll).comment, &end.comment);
        [fc.offset, ce_pos, end.offset]
    } else {
        [fc.offset, ce_pos, ce_pos]
    };
    ctx.nodes.get_mut(coll).range = range;
    coll
}

/// `coll.items[coll.items.length - 1]`, and for a pair its value or else its key.
fn last_item_node(ctx: &ComposeContext, coll: NodeId) -> Option<NodeId> {
    let pair = match &ctx.nodes.get(coll).kind {
        NodeKind::Map { items, .. } => *items.last()?,
        NodeKind::Seq { items, .. } => match items.last()? {
            SeqItem::Node(node) => return Some(*node),
            SeqItem::Pair(pair) => *pair,
        },
        _ => return None,
    };
    pair.value.or(pair.key)
}
