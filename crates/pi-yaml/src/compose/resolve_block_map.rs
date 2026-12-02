//! Port of yaml 2.9.0 dist/compose/resolve-block-map.js.

use super::compose_node::{compose_empty_node, compose_node};
use super::composer::{ComposeContext, ErrorSource, OnError};
use super::resolve_props::{ResolvePropsOptions, resolve_props};
use super::util_contains_newline::contains_newline;
use super::util_map_includes::map_includes;
use crate::nodes::node::{MapClass, NodeId, NodeKind, Pair, append_comment};
use crate::parse::cst::{Token, TokenType};
use crate::schema::tags::SET_TAG;

const START_COL_MSG: &str = "All mapping items must start at the same column";

pub fn resolve_block_map(
    ctx: &mut ComposeContext,
    bm: &Token,
    on_error: &mut OnError,
    tag: Option<&'static str>,
) -> NodeId {
    let class = if tag == Some(SET_TAG) {
        MapClass::YamlSet
    } else {
        MapClass::YamlMap
    };
    let map = ctx.nodes.add(NodeKind::Map {
        class,
        flow: false,
        items: Vec::new(),
    });
    if ctx.at_root {
        ctx.at_root = false;
    }
    let mut offset = bm.offset;
    let mut comment_end: Option<usize> = None;
    for coll_item in &bm.items {
        let start = &coll_item.start;
        let key = coll_item.key.as_deref();
        let sep = coll_item.sep.as_deref();
        let value = coll_item.value.as_deref();
        let key_props = resolve_props(
            start,
            ResolvePropsOptions {
                flow: None,
                indicator: TokenType::ExplicitKeyInd,
                next: key.or_else(|| sep.and_then(|sep| sep.first())),
                offset,
                parent_indent: bm.indent,
                start_on_newline: true,
            },
            on_error,
        );
        let implicit_key = key_props.found.is_none();
        if implicit_key {
            if let Some(key) = key {
                if key.ty == TokenType::BlockSeq {
                    on_error.error(
                        ErrorSource::Offset(offset),
                        "BLOCK_AS_IMPLICIT_KEY",
                        "A block sequence may not be used as an implicit map key",
                    );
                } else if key.has_indent() && key.indent != bm.indent {
                    on_error.error(ErrorSource::Offset(offset), "BAD_INDENT", START_COL_MSG);
                }
            }
            if key_props.anchor.is_none() && key_props.tag.is_none() && sep.is_none() {
                comment_end = Some(key_props.end);
                append_comment(&mut ctx.nodes.get_mut(map).comment, &key_props.comment);
                continue;
            }
            if key_props.newline_after_prop.is_some() || contains_newline(key) == Some(true) {
                let source = match key {
                    Some(key) => ErrorSource::Token(key),
                    None => ErrorSource::Token(start.last().expect("props before an empty key")),
                };
                on_error.error(
                    source,
                    "MULTILINE_IMPLICIT_KEY",
                    "Implicit keys need to be on a single line",
                );
            }
        } else if key_props.found.map(|found| found.indent) != Some(bm.indent) {
            on_error.error(ErrorSource::Offset(offset), "BAD_INDENT", START_COL_MSG);
        }
        ctx.at_key = true;
        let key_start = key_props.end;
        let key_node = match key {
            Some(key) => compose_node(ctx, key, &key_props, on_error),
            None => compose_empty_node(ctx, key_start, Some(start), None, &key_props, on_error),
        };
        ctx.at_key = false;
        if map_includes(&ctx.nodes, ctx.nodes.map_items(map), key_node) {
            on_error.error(
                ErrorSource::Offset(key_start),
                "DUPLICATE_KEY",
                "Map keys must be unique",
            );
        }
        let key_range = ctx.nodes.get(key_node).range;
        let value_props = resolve_props(
            sep.unwrap_or(&[]),
            ResolvePropsOptions {
                flow: None,
                indicator: TokenType::MapValueInd,
                next: value,
                offset: key_range[2],
                parent_indent: bm.indent,
                start_on_newline: key.is_none_or(|key| key.ty == TokenType::BlockScalar),
            },
            on_error,
        );
        offset = value_props.end;
        let pair = if let Some(found) = value_props.found {
            if implicit_key {
                if value.is_some_and(|value| value.ty == TokenType::BlockMap)
                    && !value_props.has_newline
                {
                    on_error.error(
                        ErrorSource::Offset(offset),
                        "BLOCK_AS_IMPLICIT_KEY",
                        "Nested mappings are not allowed in compact mappings",
                    );
                }
                if ctx.strict && key_props.start + 1024 < found.offset {
                    on_error.error(
                        ErrorSource::Range(key_range[0], key_range[1]),
                        "KEY_OVER_1024_CHARS",
                        "The : indicator must be at most 1024 chars after the start of an implicit block mapping key",
                    );
                }
            }
            let value_node = match value {
                Some(value) => compose_node(ctx, value, &value_props, on_error),
                None => compose_empty_node(ctx, offset, sep, None, &value_props, on_error),
            };
            offset = ctx.nodes.get(value_node).range[2];
            Pair {
                key: Some(key_node),
                value: Some(value_node),
            }
        } else {
            if implicit_key {
                on_error.error(
                    ErrorSource::Range(key_range[0], key_range[1]),
                    "MISSING_CHAR",
                    "Implicit map keys need to be followed by map values",
                );
            }
            append_comment(
                &mut ctx.nodes.get_mut(key_node).comment,
                &value_props.comment,
            );
            Pair {
                key: Some(key_node),
                value: None,
            }
        };
        if let NodeKind::Map { items, .. } = &mut ctx.nodes.get_mut(map).kind {
            items.push(pair);
        }
    }
    if let Some(comment_end) = comment_end
        && comment_end != 0
        && comment_end < offset
    {
        on_error.error(
            ErrorSource::Offset(comment_end),
            "IMPOSSIBLE",
            "Map comment with trailing content",
        );
    }
    ctx.nodes.get_mut(map).range = [bm.offset, offset, comment_end.unwrap_or(offset)];
    map
}
