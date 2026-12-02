//! Port of yaml 2.9.0 dist/compose/compose-scalar.js.
//!
//! Not ported: the `stringKeys` option and the `compat` schema check, both off by default.

use super::composer::{ComposeContext, ErrorSource, OnError};
use super::resolve_block_scalar::resolve_block_scalar;
use super::resolve_flow_scalar::resolve_flow_scalar;
use crate::nodes::node::{NodeId, NodeKind, Scalar, ScalarValue};
use crate::parse::cst::{Token, TokenType};
use crate::schema::tags::{
    CORE_SCALAR_TAGS, KnownTag, STR_TAG, STRING, ScalarTag, TagDefault, known_tag,
};

pub fn compose_scalar(
    ctx: &mut ComposeContext,
    token: &Token,
    tag_token: Option<&Token>,
    on_error: &mut OnError,
) -> NodeId {
    let resolved = if token.ty == TokenType::BlockScalar {
        resolve_block_scalar(ctx, token, on_error)
    } else {
        resolve_flow_scalar(token, ctx.strict, on_error)
    };
    let value = resolved.value;
    let tag_name = tag_token.and_then(|tag_token| {
        ctx.directives.tag_name(&tag_token.source, |msg| {
            on_error.error(ErrorSource::Token(tag_token), "TAG_RESOLVE_FAILED", msg)
        })
    });
    let tag: &'static ScalarTag = if let Some(tag_name) = &tag_name {
        find_scalar_tag_by_name(&value, tag_name, tag_token.expect("tag token"), on_error)
    } else if token.ty == TokenType::Scalar {
        find_scalar_tag_by_test(&value)
    } else {
        &STRING
    };
    let error_source = tag_token.unwrap_or(token);
    let (scalar_value, min_fraction_digits) = match (tag.resolve)(&value) {
        Ok(res) => (res.value, res.min_fraction_digits),
        Err(msg) => {
            on_error.error(ErrorSource::Token(error_source), "TAG_RESOLVE_FAILED", msg);
            (ScalarValue::String(value.clone()), 0)
        }
    };
    let id = ctx.nodes.add(NodeKind::Scalar(Scalar {
        value: scalar_value,
        source: Some(value),
        ty: resolved.ty,
        format: tag.format,
        min_fraction_digits,
    }));
    let node = ctx.nodes.get_mut(id);
    node.range = resolved.range;
    node.comment = resolved.comment;
    if let Some(tag_name) = tag_name {
        node.tag = Some(tag_name);
    }
    id
}

fn find_scalar_tag_by_name(
    value: &str,
    tag_name: &str,
    tag_token: &Token,
    on_error: &mut OnError,
) -> &'static ScalarTag {
    if tag_name == "!" {
        return &STRING; // non-specific tag
    }
    let mut match_with_test = Vec::new();
    for tag in CORE_SCALAR_TAGS {
        if tag.tag == tag_name {
            if tag.default == TagDefault::Yes && tag.test.is_some() {
                match_with_test.push(tag);
            } else {
                return tag;
            }
        }
    }
    for tag in match_with_test {
        if tag.test.is_some_and(|test| test(value)) {
            return tag;
        }
    }
    if let Some(KnownTag::Scalar(kt)) = known_tag(tag_name) {
        return kt;
    }
    on_error.report(
        ErrorSource::Token(tag_token),
        "TAG_RESOLVE_FAILED",
        format!("Unresolved tag: {tag_name}"),
        tag_name != STR_TAG,
    );
    &STRING
}

fn find_scalar_tag_by_test(value: &str) -> &'static ScalarTag {
    CORE_SCALAR_TAGS
        .iter()
        .copied()
        .find(|tag| tag.default == TagDefault::Yes && tag.test.is_some_and(|test| test(value)))
        .unwrap_or(&STRING)
}
