//! Port of yaml 2.9.0 dist/compose/compose-node.js.
//!
//! Not ported: the `stringKeys` and `keepSourceTokens` options, off by default. Nodes keep comments only for the
//! stringify of collection keys.

use super::compose_collection::compose_collection;
use super::compose_scalar::compose_scalar;
use super::composer::{ComposeContext, ErrorSource, OnError, len};
use super::resolve_end::resolve_end;
use super::resolve_props::Props;
use super::util_empty_scalar_position::empty_scalar_position;
use crate::nodes::node::{NodeId, NodeKind};
use crate::parse::cst::{Token, TokenType};

pub fn compose_node(
    ctx: &mut ComposeContext,
    token: &Token,
    props: &Props<'_>,
    on_error: &mut OnError,
) -> NodeId {
    let anchor = props.anchor;
    let tag = props.tag;
    let mut node: Option<NodeId> = None;
    match token.ty {
        TokenType::Alias => {
            node = Some(compose_alias(ctx, token, on_error));
            if anchor.is_some() || tag.is_some() {
                on_error.error(
                    ErrorSource::Token(token),
                    "ALIAS_PROPS",
                    "An alias node must not specify any properties",
                );
            }
        }
        TokenType::Scalar
        | TokenType::SingleQuotedScalar
        | TokenType::DoubleQuotedScalar
        | TokenType::BlockScalar => {
            let id = compose_scalar(ctx, token, tag, on_error);
            if let Some(anchor) = anchor {
                ctx.nodes.get_mut(id).anchor = Some(substring1(&anchor.source));
            }
            node = Some(id);
        }
        TokenType::BlockMap | TokenType::BlockSeq | TokenType::FlowCollection => {
            // Upstream catches the stack overflow of a deep document here (see `crate::STACK_SIZE`).
            if !on_error.unwinding {
                let frame = crate::stack_frame(token);
                if ctx.stack_used + frame.cost > crate::STACK_SIZE {
                    // The stack runs out composing this collection. The `composeNode` of the collection
                    // `frame.catch_back` levels up catches it.
                    let failing = ctx.depth + 1;
                    let catching = failing.saturating_sub(frame.catch_back).max(1);
                    if catching == failing {
                        stack_overflow(token, on_error);
                    } else {
                        ctx.unwind_to = Some(catching);
                        on_error.unwinding = true;
                    }
                } else {
                    ctx.depth += 1;
                    ctx.stack_used += frame.cost;
                    let id = crate::with_stack(|| compose_collection(ctx, token, props, on_error));
                    ctx.stack_used -= frame.cost;
                    ctx.depth -= 1;
                    if ctx.unwind_to == Some(ctx.depth + 1) {
                        ctx.unwind_to = None;
                        on_error.unwinding = false;
                        stack_overflow(token, on_error);
                    } else if !on_error.unwinding {
                        if let Some(anchor) = anchor {
                            ctx.nodes.get_mut(id).anchor = Some(substring1(&anchor.source));
                        }
                        node = Some(id);
                    }
                }
            }
        }
        _ => {
            let message = if token.ty == TokenType::Error {
                token.message.clone()
            } else {
                format!("Unsupported token (type: {})", token.ty.as_str())
            };
            on_error.error(ErrorSource::Token(token), "UNEXPECTED_TOKEN", message);
        }
    }
    let node = match node {
        Some(node) => node,
        None => compose_empty_node(ctx, token.offset, None, None, props, on_error),
    };
    let n = ctx.nodes.get_mut(node);
    if props.space_before {
        n.space_before = true;
    }
    if !props.comment.is_empty() {
        if token.ty == TokenType::Scalar && token.source.is_empty() {
            n.comment = props.comment.clone();
        } else {
            n.comment_before = props.comment.clone();
        }
    }
    if let Some(anchor) = anchor
        && ctx.nodes.get(node).anchor.as_deref() == Some("")
    {
        on_error.error(
            ErrorSource::Token(anchor),
            "BAD_ALIAS",
            "Anchor cannot be an empty string",
        );
    }
    node
}

/// `onError(token, 'RESOURCE_EXHAUSTION', message)` for the `RangeError` of a stack overflow.
fn stack_overflow(token: &Token, on_error: &mut OnError) {
    on_error.error(
        ErrorSource::Token(token),
        "RESOURCE_EXHAUSTION",
        "Maximum call stack size exceeded",
    );
}

/// `source.substring(1)`.
fn substring1(source: &str) -> String {
    source.chars().skip(1).collect()
}

pub fn compose_empty_node(
    ctx: &mut ComposeContext,
    offset: usize,
    before: Option<&[Token]>,
    pos: Option<usize>,
    props: &Props<'_>,
    on_error: &mut OnError,
) -> NodeId {
    let token = Token::new(
        TokenType::Scalar,
        empty_scalar_position(offset, before, pos),
        0,
        "",
    );
    let node = compose_scalar(ctx, &token, props.tag, on_error);
    if let Some(anchor) = props.anchor {
        let name = substring1(&anchor.source);
        let empty = name.is_empty();
        ctx.nodes.get_mut(node).anchor = Some(name);
        if empty {
            on_error.error(
                ErrorSource::Token(anchor),
                "BAD_ALIAS",
                "Anchor cannot be an empty string",
            );
        }
    }
    if props.space_before {
        ctx.nodes.get_mut(node).space_before = true;
    }
    if !props.comment.is_empty() {
        let n = ctx.nodes.get_mut(node);
        n.comment = props.comment.clone();
        n.range[2] = props.end;
    }
    node
}

fn compose_alias(ctx: &mut ComposeContext, token: &Token, on_error: &mut OnError) -> NodeId {
    let source = substring1(&token.source);
    if source.is_empty() {
        on_error.error(
            ErrorSource::Offset(token.offset),
            "BAD_ALIAS",
            "Alias cannot be an empty string",
        );
    }
    if source.ends_with(':') {
        on_error.warning();
    }
    let value_end = token.offset + len(&token.source);
    let re = resolve_end(token.end.as_deref(), value_end, ctx.strict, on_error);
    let id = ctx.nodes.add(NodeKind::Alias(source));
    let n = ctx.nodes.get_mut(id);
    n.range = [token.offset, value_end, re.offset];
    n.comment = re.comment;
    id
}
