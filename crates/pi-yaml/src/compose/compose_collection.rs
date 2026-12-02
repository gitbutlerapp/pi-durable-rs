//! Port of yaml 2.9.0 dist/compose/compose-collection.js, with the `resolve` of the collection tags
//! (dist/schema/common/{map,seq}.js, dist/schema/yaml-1.1/{set,omap,pairs}.js).

use super::composer::{ComposeContext, ErrorSource, OnError};
use super::resolve_block_map::resolve_block_map;
use super::resolve_block_seq::resolve_block_seq;
use super::resolve_flow_collection::resolve_flow_collection;
use super::resolve_props::Props;
use crate::nodes::node::{MapClass, NodeId, NodeKind, Pair, ScalarValue, SeqClass, SeqItem};
use crate::parse::cst::{Token, TokenType};
use crate::schema::tags::{
    CollectionType, KnownTag, MAP_TAG, OMAP_TAG, PAIRS_TAG, SEQ_TAG, SET_TAG, known_tag,
};

fn resolve_collection(
    ctx: &mut ComposeContext,
    token: &Token,
    on_error: &mut OnError,
    tag_name: Option<&str>,
    tag: Option<&'static str>,
) -> NodeId {
    let coll = match token.ty {
        TokenType::BlockMap => resolve_block_map(ctx, token, on_error, tag),
        TokenType::BlockSeq => resolve_block_seq(ctx, token, on_error, tag),
        _ => resolve_flow_collection(ctx, token, on_error, tag),
    };
    // `Coll.tagName`: YAMLSet and YAMLOMap inherit YAMLMap's and YAMLSeq's.
    let coll_tag_name = if ctx.nodes.get(coll).is_map() {
        MAP_TAG
    } else {
        SEQ_TAG
    };
    if tag_name == Some("!") || tag_name == Some(coll_tag_name) {
        ctx.nodes.get_mut(coll).tag = Some(coll_tag_name.to_owned());
        return coll;
    }
    if let Some(tag_name) = tag_name {
        ctx.nodes.get_mut(coll).tag = Some(tag_name.to_owned());
    }
    coll
}

pub fn compose_collection(
    ctx: &mut ComposeContext,
    token: &Token,
    props: &Props<'_>,
    on_error: &mut OnError,
) -> NodeId {
    let tag_token = props.tag;
    let tag_name = tag_token.and_then(|tag_token| {
        ctx.directives.tag_name(&tag_token.source, |msg| {
            on_error.error(ErrorSource::Token(tag_token), "TAG_RESOLVE_FAILED", msg)
        })
    });
    if token.ty == TokenType::BlockSeq {
        let anchor = props.anchor;
        let nl = props.newline_after_prop;
        let last_prop = match (anchor, tag_token) {
            (Some(anchor), Some(tag_token)) => Some(if anchor.offset > tag_token.offset {
                anchor
            } else {
                tag_token
            }),
            (anchor, tag_token) => anchor.or(tag_token),
        };
        if let Some(last_prop) = last_prop
            && nl.is_none_or(|nl| nl.offset < last_prop.offset)
        {
            on_error.error(
                ErrorSource::Token(last_prop),
                "MISSING_CHAR",
                "Missing newline after block sequence props",
            );
        }
    }
    let exp_type = match token.ty {
        TokenType::BlockMap => CollectionType::Map,
        TokenType::BlockSeq => CollectionType::Seq,
        _ if token
            .flow_start
            .as_ref()
            .is_some_and(|start| start.source == "{") =>
        {
            CollectionType::Map
        }
        _ => CollectionType::Seq,
    };
    let Some(tag_token) = tag_token else {
        return resolve_collection(ctx, token, on_error, tag_name.as_deref(), None);
    };
    let name = match tag_name.as_deref() {
        None | Some("!") => {
            return resolve_collection(ctx, token, on_error, tag_name.as_deref(), None);
        }
        Some(name)
            if (name == MAP_TAG && exp_type == CollectionType::Map)
                || (name == SEQ_TAG && exp_type == CollectionType::Seq) =>
        {
            return resolve_collection(ctx, token, on_error, tag_name.as_deref(), None);
        }
        Some(name) => name.to_owned(),
    };
    // `ctx.schema.tags.find(...)`: the core map and seq tags were handled above, so only known tags pushed by an
    // earlier node can match here.
    let mut tag: Option<&'static str> = ctx
        .pushed_tags
        .iter()
        .copied()
        .find(|t| *t == name && collection_of(t) == Some(exp_type));
    if tag.is_none() {
        match known_tag(&name) {
            Some(KnownTag::Collection(kt)) if kt.collection == exp_type => {
                ctx.pushed_tags.push(kt.tag);
                tag = Some(kt.tag);
            }
            _ => {
                // BAD_COLLECTION_TYPE or "Unresolved tag": both are warnings.
                on_error.warning();
                return resolve_collection(ctx, token, on_error, Some(&name), None);
            }
        }
    }
    let tag = tag.expect("tag found");
    let coll = resolve_collection(ctx, token, on_error, Some(&name), Some(tag));
    let mut tag_error = |msg: String| {
        on_error.error(ErrorSource::Token(tag_token), "TAG_RESOLVE_FAILED", msg);
    };
    match tag {
        SET_TAG => resolve_set(ctx, coll, &mut tag_error),
        OMAP_TAG => resolve_omap(ctx, coll, &mut tag_error),
        PAIRS_TAG => resolve_pairs(ctx, coll, &mut tag_error),
        _ => {}
    }
    ctx.nodes.get_mut(coll).tag = Some(name);
    coll
}

fn collection_of(tag: &str) -> Option<CollectionType> {
    match known_tag(tag)? {
        KnownTag::Collection(kt) => Some(kt.collection),
        KnownTag::Scalar(_) => None,
    }
}

/// `set.resolve` of yaml-1.1/set.js.
fn resolve_set(ctx: &mut ComposeContext, map: NodeId, on_error: &mut dyn FnMut(String)) {
    if ctx.nodes.get(map).is_map() {
        if ctx.nodes.has_all_null_values(map, true) {
            if let NodeKind::Map { class, .. } = &mut ctx.nodes.get_mut(map).kind {
                *class = MapClass::YamlSet;
            }
        } else {
            on_error("Set items must all have null values".to_owned());
        }
    } else {
        on_error("Expected a mapping for this tag".to_owned());
    }
}

/// `resolvePairs` of yaml-1.1/pairs.js.
fn resolve_pairs(ctx: &mut ComposeContext, seq: NodeId, on_error: &mut dyn FnMut(String)) {
    let NodeKind::Seq { items, .. } = &ctx.nodes.get(seq).kind else {
        on_error("Expected a sequence for this tag".to_owned());
        return;
    };
    let mut new_items = Vec::with_capacity(items.len());
    for item in items.clone() {
        let pair = match item {
            SeqItem::Pair(pair) => pair,
            SeqItem::Node(node) => {
                if ctx.nodes.get(node).is_map() {
                    let map_items = ctx.nodes.map_items(node);
                    if map_items.len() > 1 {
                        on_error("Each pair must have its own sequence indicator".to_owned());
                    }
                    let pair = match map_items.first() {
                        Some(pair) => *pair,
                        None => {
                            let key = ctx.nodes.add(NodeKind::Scalar(crate::nodes::node::Scalar {
                                value: ScalarValue::Null,
                                source: None,
                                ty: None,
                                format: None,
                                min_fraction_digits: 0,
                            }));
                            Pair {
                                key: Some(key),
                                value: None,
                            }
                        }
                    };
                    // The map's comments move to its pair: the one before it to the key, its line comment to the
                    // value, or to the key when the value is null.
                    let item = ctx.nodes.get(node);
                    let (comment_before, comment) =
                        (item.comment_before.clone(), item.comment.clone());
                    if !comment_before.is_empty()
                        && let Some(key) = pair.key
                    {
                        let key = ctx.nodes.get_mut(key);
                        key.comment_before = if key.comment_before.is_empty() {
                            comment_before
                        } else {
                            format!("{comment_before}\n{}", key.comment_before)
                        };
                    }
                    if !comment.is_empty()
                        && let Some(cn) = pair.value.or(pair.key)
                    {
                        let cn = ctx.nodes.get_mut(cn);
                        cn.comment = if cn.comment.is_empty() {
                            comment
                        } else {
                            format!("{comment}\n{}", cn.comment)
                        };
                    }
                    pair
                } else {
                    Pair {
                        key: Some(node),
                        value: None,
                    }
                }
            }
        };
        new_items.push(SeqItem::Pair(pair));
    }
    if let NodeKind::Seq { items, .. } = &mut ctx.nodes.get_mut(seq).kind {
        *items = new_items;
    }
}

/// `omap.resolve` of yaml-1.1/omap.js.
fn resolve_omap(ctx: &mut ComposeContext, seq: NodeId, on_error: &mut dyn FnMut(String)) {
    resolve_pairs(ctx, seq, on_error);
    let mut seen_keys: Vec<ScalarValue> = Vec::new();
    if let NodeKind::Seq { items, .. } = &ctx.nodes.get(seq).kind {
        for item in items {
            let SeqItem::Pair(Pair { key: Some(key), .. }) = item else {
                continue;
            };
            if let Some(scalar) = ctx.nodes.get(*key).scalar() {
                // seenKeys.includes(key.value): SameValueZero, and objects by identity.
                let seen = seen_keys
                    .iter()
                    .any(|seen| same_value_zero(seen, &scalar.value));
                if seen {
                    on_error(format!(
                        "Ordered maps must not include duplicate keys: {}",
                        crate::nodes::to_js::scalar_value_to_string(&scalar.value)
                    ));
                } else {
                    seen_keys.push(scalar.value.clone());
                }
            }
        }
    }
    if let NodeKind::Seq { class, .. } = &mut ctx.nodes.get_mut(seq).kind {
        *class = SeqClass::YamlOMap;
    }
}

/// SameValueZero on scalar values; dates and buffers are objects, which never equal another node's.
fn same_value_zero(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Number(a), ScalarValue::Number(b)) => a == b || (a.is_nan() && b.is_nan()),
        (ScalarValue::Date(_), _) | (ScalarValue::Buffer(_), _) | (ScalarValue::Merge, _) => false,
        _ => a == b,
    }
}
