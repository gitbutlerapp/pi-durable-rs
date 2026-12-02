//! Port of the parts of yaml 2.9.0's stringifier that `toJS` uses to turn a collection key into an object key
//! (`stringifyKey` in dist/nodes/addPairToJSMap.js): dist/stringify/{stringify,stringifyCollection,stringifyPair,
//! stringifyString,stringifyNumber,stringifyComment,foldFlowLines}.js, `Alias.toString`, `YAMLMap.toString`,
//! `YAMLSeq.toString`, the tags' `stringify` and `Directives.tagString`. A key is always written in flow style, as
//! `stringifyKey` sets `inFlow`.
//!
//! Not ported: block style and block scalars (never used in flow style) and the options `YAML.parse` leaves at their
//! defaults.

use std::collections::HashSet;

use base64::Engine;

use crate::errors::YamlError;
use crate::nodes::node::{
    MapClass, NodeId, NodeKind, Pair, Scalar, ScalarType, ScalarValue, SeqItem,
};
use crate::nodes::to_js::{ToJsContext, scalar_value_to_string};
use crate::schema::tags::{
    CORE_SCALAR_TAGS, KNOWN_SCALAR_TAGS, MAP_TAG, SEQ_TAG, STR_TAG, ScalarTag, TagDefault,
};

const LINE_WIDTH: usize = 80;
const INDENT_STEP: &str = "  ";

struct StringifyContext<'a, 'b> {
    tctx: &'a ToJsContext<'b>,
    anchors: HashSet<String>,
}

#[derive(Clone)]
struct Ctx {
    indent: String,
    implicit_key: bool,
    all_null_values: bool,
    /// `ctx.indentAtStart`: the column a scalar starts at, which `foldFlowLines` counts from.
    indent_at_start: Option<usize>,
}

/// `key.toString(strCtx)` of `stringifyKey`, for a key whose JavaScript value is an object.
pub fn stringify_key_node(tctx: &ToJsContext<'_>, key: NodeId) -> Result<String, YamlError> {
    let mut sctx = StringifyContext {
        tctx,
        anchors: tctx.anchor_names().into_iter().collect(),
    };
    let ctx = Ctx {
        indent: String::new(),
        implicit_key: false,
        all_null_values: false,
        indent_at_start: None,
    };
    let node = tctx.doc.nodes.get(key);
    match &node.kind {
        // Scalar.toString(): String(this.value)
        NodeKind::Scalar(scalar) => Ok(scalar_value_to_string(&scalar.value)),
        _ => node_to_string(&mut sctx, key, &ctx),
    }
}

/// `node.toString(ctx)` for aliases and collections.
fn node_to_string(
    sctx: &mut StringifyContext<'_, '_>,
    id: NodeId,
    ctx: &Ctx,
) -> Result<String, YamlError> {
    crate::with_stack(|| collection_to_string(sctx, id, ctx))
}

fn collection_to_string(
    sctx: &mut StringifyContext<'_, '_>,
    id: NodeId,
    ctx: &Ctx,
) -> Result<String, YamlError> {
    let node = sctx.tctx.doc.nodes.get(id);
    match &node.kind {
        NodeKind::Alias(source) => {
            anchor_is_valid(source)?;
            if !sctx.anchors.contains(source) {
                return Err(YamlError::thrown(
                    "Error",
                    format!("Unresolved alias (the anchor must be set before the alias): {source}"),
                ));
            }
            Ok(if ctx.implicit_key {
                format!("*{source} ")
            } else {
                format!("*{source}")
            })
        }
        NodeKind::Map { class, items, .. } => {
            let mut ctx = ctx.clone();
            // YAMLSet.toString: a set's pairs hold null scalars (`!!set {a: }`), which `hasAllNullValues(false)`
            // rejects, so the set checks with `allowScalar` and writes its keys without values.
            if *class == MapClass::YamlSet {
                if !sctx.tctx.doc.nodes.has_all_null_values(id, true) {
                    return Err(YamlError::thrown(
                        "Error",
                        "Set items must all have null values".to_owned(),
                    ));
                }
                ctx.all_null_values = true;
            }
            // YAMLMap.toString
            if !ctx.all_null_values && sctx.tctx.doc.nodes.has_all_null_values(id, false) {
                ctx.all_null_values = true;
            }
            let items: Vec<Item> = items.iter().map(|pair| Item::Pair(*pair)).collect();
            stringify_flow_collection(sctx, &items, &ctx, ("{", "}"), ctx.indent.clone())
        }
        NodeKind::Seq { items, .. } => {
            let items: Vec<Item> = items
                .iter()
                .map(|item| match item {
                    SeqItem::Node(node) => Item::Node(*node),
                    SeqItem::Pair(pair) => Item::Pair(*pair),
                })
                .collect();
            let item_indent = format!("{}{INDENT_STEP}", ctx.indent);
            stringify_flow_collection(sctx, &items, ctx, ("[", "]"), item_indent)
        }
        NodeKind::Scalar(_) => unreachable!("scalars go through stringify"),
    }
}

#[derive(Clone, Copy)]
enum Item {
    Node(NodeId),
    Pair(Pair),
}

/// `anchorIsValid` of dist/doc/anchors.js.
fn anchor_is_valid(anchor: &str) -> Result<(), YamlError> {
    if anchor
        .chars()
        .any(|c| (c as u32) <= 0x19 || pi_js::is_js_whitespace(c) || ",[]{}".contains(c))
    {
        return Err(YamlError::thrown(
            "Error",
            format!(
                "Anchor must not contain whitespace or control characters: {}",
                serde_json::Value::String(anchor.to_owned())
            ),
        ));
    }
    Ok(())
}

/// `stringifyFlowCollection`; `ctx.inFlow` is always true here.
fn stringify_flow_collection(
    sctx: &mut StringifyContext<'_, '_>,
    items: &[Item],
    ctx: &Ctx,
    (start, end): (&str, &str),
    item_indent: String,
) -> Result<String, YamlError> {
    let nodes = &sctx.tctx.doc.nodes;
    let item_indent = format!("{item_indent}{INDENT_STEP}");
    let mut item_ctx = Ctx {
        indent: item_indent.clone(),
        ..ctx.clone()
    };
    let mut req_newline = false;
    let mut lines_at_value = 0;
    let mut lines: Vec<String> = Vec::new();
    for (i, item) in items.iter().enumerate() {
        let mut comment = String::new();
        match item {
            Item::Node(node) => {
                let node = nodes.get(*node);
                if node.space_before {
                    lines.push(String::new());
                }
                add_comment_before(ctx, &mut lines, &node.comment_before);
                comment = node.comment.clone();
            }
            Item::Pair(pair) => {
                let ik = pair.key.map(|key| nodes.get(key));
                if let Some(ik) = ik {
                    if ik.space_before {
                        lines.push(String::new());
                    }
                    add_comment_before(ctx, &mut lines, &ik.comment_before);
                    if !ik.comment.is_empty() {
                        req_newline = true;
                    }
                }
                match pair.value.map(|value| nodes.get(value)) {
                    Some(iv) => {
                        comment = iv.comment.clone();
                        if !iv.comment_before.is_empty() {
                            req_newline = true;
                        }
                    }
                    None => {
                        if let Some(ik) = ik {
                            comment = ik.comment.clone();
                        }
                    }
                }
            }
        }
        if !comment.is_empty() {
            req_newline = true;
        }
        let mut str = match item {
            Item::Node(node) => stringify(sctx, Some(*node), &mut item_ctx)?,
            Item::Pair(pair) => stringify_pair(sctx, pair, &item_ctx)?,
        };
        req_newline = req_newline || lines.len() > lines_at_value || str.contains('\n');
        if i + 1 < items.len() {
            str.push(',');
        }
        if !comment.is_empty() {
            let line_comment = line_comment(&str, &item_indent, &comment_string(&comment));
            str += &line_comment;
        }
        lines.push(str);
        lines_at_value = lines.len();
    }
    if lines.is_empty() {
        return Ok(format!("{start}{end}"));
    }
    if !req_newline {
        let len = lines
            .iter()
            .fold(2, |sum, line| sum + pi_js::utf16_len(line) + 2);
        req_newline = len > LINE_WIDTH;
    }
    if req_newline {
        let mut str = start.to_owned();
        for line in &lines {
            if line.is_empty() {
                str.push('\n');
            } else {
                str += &format!("\n{INDENT_STEP}{}{line}", ctx.indent);
            }
        }
        Ok(format!("{str}\n{}{end}", ctx.indent))
    } else {
        Ok(format!("{start} {} {end}", lines.join(" ")))
    }
}

/// `addCommentBefore(ctx, lines, comment, false)`.
fn add_comment_before(ctx: &Ctx, lines: &mut Vec<String>, comment: &str) {
    if !comment.is_empty() {
        let ic = indent_comment(&comment_string(comment), &ctx.indent);
        lines.push(ic.trim_start_matches(pi_js::is_js_whitespace).to_owned());
    }
}

/// `stringifyComment`: `#` before every line but empty ones, and a line of one space becomes `#`.
fn comment_string(str: &str) -> String {
    str.split('\n')
        .map(|line| match line {
            "" => String::new(),
            " " => "#".to_owned(),
            line => format!("#{line}"),
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `indentComment(comment, indent)`.
fn indent_comment(comment: &str, indent: &str) -> String {
    if !comment.is_empty() && comment.chars().all(|c| c == '\n') {
        return comment[1..].to_owned();
    }
    if indent.is_empty() {
        return comment.to_owned();
    }
    comment
        .split('\n')
        .map(|line| {
            if line.chars().all(|c| c == ' ') {
                line.to_owned()
            } else {
                format!("{indent}{line}")
            }
        })
        .collect::<Vec<_>>()
        .join("\n")
}

/// `lineComment(str, indent, comment)`.
fn line_comment(str: &str, indent: &str, comment: &str) -> String {
    if str.ends_with('\n') {
        indent_comment(comment, indent)
    } else if comment.contains('\n') {
        format!("\n{}", indent_comment(comment, indent))
    } else if str.ends_with(' ') {
        comment.to_owned()
    } else {
        format!(" {comment}")
    }
}

/// `stringifyPair` in flow style.
fn stringify_pair(
    sctx: &mut StringifyContext<'_, '_>,
    pair: &Pair,
    ctx: &Ctx,
) -> Result<String, YamlError> {
    let nodes = &sctx.tctx.doc.nodes;
    let key_comment = pair
        .key
        .map(|key| nodes.get(key).comment.clone())
        .unwrap_or_default();
    // Collections and aliases are objects that are not scalars: explicit keys.
    let explicit_key = match pair.key.map(|key| nodes.get(key)) {
        None => true,
        Some(key) => match key.scalar() {
            Some(scalar) => matches!(
                scalar.ty,
                Some(ScalarType::BlockFolded | ScalarType::BlockLiteral)
            ),
            None => true,
        },
    };
    let mut pctx = Ctx {
        indent: format!("{}{INDENT_STEP}", ctx.indent),
        implicit_key: !explicit_key && !ctx.all_null_values,
        all_null_values: false,
        indent_at_start: ctx.indent_at_start,
    };
    let str = stringify(sctx, pair.key, &mut pctx)?;
    if ctx.all_null_values || pair.value.is_none() {
        return Ok(if str.is_empty() {
            "?".to_owned()
        } else if explicit_key {
            format!("? {str}")
        } else {
            str
        });
    }
    let mut str = if explicit_key {
        let mut str = str;
        if !key_comment.is_empty() {
            let comment = line_comment(&str, &pctx.indent, &comment_string(&key_comment));
            str += &comment;
        }
        format!("? {str}\n{}:", ctx.indent)
    } else {
        let mut str = format!("{str}:");
        if !key_comment.is_empty() {
            let comment = line_comment(&str, &pctx.indent, &comment_string(&key_comment));
            str += &comment;
        }
        str
    };
    let nodes = &sctx.tctx.doc.nodes;
    let (vsb, vcb) = match pair.value.map(|value| nodes.get(value)) {
        Some(value) => (value.space_before, value.comment_before.clone()),
        None => (false, String::new()),
    };
    pctx.implicit_key = false;
    if !explicit_key
        && key_comment.is_empty()
        && pair.value.is_some_and(|value| nodes.get(value).is_scalar())
    {
        pctx.indent_at_start = Some(pi_js::utf16_len(&str) + 1);
    }
    let value_ctx = &mut pctx;
    let value_str = stringify(sctx, pair.value, value_ctx)?;
    let value_is_collection = pair
        .value
        .is_some_and(|value| sctx.tctx.doc.nodes.get(value).is_collection());
    let mut ws = " ".to_owned();
    if !key_comment.is_empty() || vsb || !vcb.is_empty() {
        ws = if vsb { "\n".to_owned() } else { String::new() };
        if !vcb.is_empty() {
            ws += &format!(
                "\n{}",
                indent_comment(&comment_string(&vcb), &value_ctx.indent)
            );
        }
        ws += &format!("\n{}", value_ctx.indent);
    } else if !explicit_key && value_is_collection {
        let value_str_chars: Vec<char> = value_str.chars().collect();
        let vs0 = value_str_chars.first().copied();
        let nl0 = value_str_chars.iter().position(|&c| c == '\n');
        if let Some(nl0) = nl0 {
            let mut has_props_line = false;
            if vs0 == Some('&') || vs0 == Some('!') {
                let find = |from: usize| {
                    value_str_chars[from..]
                        .iter()
                        .position(|&c| c == ' ')
                        .map(|p| p + from)
                };
                let mut sp0 = find(0);
                if vs0 == Some('&')
                    && let Some(sp) = sp0
                    && sp < nl0
                    && value_str_chars.get(sp + 1) == Some(&'!')
                {
                    sp0 = find(sp + 1);
                }
                if sp0.is_none_or(|sp| nl0 < sp) {
                    has_props_line = true;
                }
            }
            if !has_props_line {
                ws = format!("\n{}", value_ctx.indent);
            }
        }
    } else if value_str.is_empty() || value_str.starts_with('\n') {
        ws = String::new();
    }
    str += &ws;
    str += &value_str;
    Ok(str)
}

/// The tag object `getTagObject` finds for a scalar, or `None` for a collection tag: a scalar can carry the name of
/// one when its tag did not resolve.
fn scalar_tag_object(
    sctx: &StringifyContext<'_, '_>,
    node_tag: Option<&str>,
    scalar: &Scalar,
) -> Result<Option<&'static ScalarTag>, YamlError> {
    if let Some(tag) = node_tag
        && (tag == MAP_TAG || tag == SEQ_TAG || sctx.tctx.doc.pushed_tags.contains(&tag))
    {
        return Ok(None);
    }
    let all_tags = CORE_SCALAR_TAGS.iter().chain(KNOWN_SCALAR_TAGS.iter());
    if let Some(tag) = node_tag {
        let matches: Vec<&'static ScalarTag> =
            all_tags.clone().copied().filter(|t| t.tag == tag).collect();
        if !matches.is_empty() {
            return Ok(Some(
                matches
                    .iter()
                    .copied()
                    .find(|t| t.format == scalar.format)
                    .unwrap_or(matches[0]),
            ));
        }
    }
    let tag: Option<&'static ScalarTag> = match &scalar.value {
        ScalarValue::String(_) => Some(&crate::schema::tags::STRING),
        ScalarValue::Null => Some(&crate::schema::tags::NULL_TAG),
        ScalarValue::Bool(_) => Some(&crate::schema::tags::BOOL_TAG),
        ScalarValue::Number(n) => {
            let n = *n;
            let int = n.is_finite() && n == n.trunc();
            let mut candidates: Vec<&'static ScalarTag> = Vec::new();
            if int && n >= 0.0 {
                candidates.push(&crate::schema::tags::INT_OCT);
            }
            if int {
                candidates.push(&crate::schema::tags::INT);
            }
            if int && n >= 0.0 {
                candidates.push(&crate::schema::tags::INT_HEX);
            }
            candidates.push(&crate::schema::tags::FLOAT_NAN);
            candidates.push(&crate::schema::tags::FLOAT_EXP);
            candidates.push(&crate::schema::tags::FLOAT);
            candidates
                .iter()
                .copied()
                .find(|t| t.format == scalar.format)
                .or_else(|| candidates.iter().copied().find(|t| t.format.is_none()))
        }
        // Date, Buffer and the merge symbol only come from their explicit tags, found above.
        ScalarValue::Date(_) => Some(&crate::schema::tags::TIMESTAMP),
        ScalarValue::Buffer(_) => Some(&crate::schema::tags::BINARY),
        ScalarValue::Merge => Some(&crate::schema::tags::MERGE),
    };
    Ok(Some(tag.expect("a tag for every scalar value")))
}

/// `stringify(item, ctx)` for a node, a missing node (`null`) or an alias.
fn stringify(
    sctx: &mut StringifyContext<'_, '_>,
    id: Option<NodeId>,
    ctx: &mut Ctx,
) -> Result<String, YamlError> {
    let Some(id) = id else {
        // `doc.createNode(null)`: a null scalar, written as `null`.
        return Ok("null".to_owned());
    };
    let node = sctx.tctx.doc.nodes.get(id);
    if node.is_alias() {
        return node_to_string(sctx, id, ctx);
    }
    // stringifyProps
    let mut props: Vec<String> = Vec::new();
    if let Some(anchor) = node.anchor.as_deref().filter(|anchor| !anchor.is_empty()) {
        anchor_is_valid(anchor)?;
        sctx.anchors.insert(anchor.to_owned());
        props.push(format!("&{anchor}"));
    }
    let tag_obj = match &node.kind {
        NodeKind::Scalar(scalar) => scalar_tag_object(sctx, node.tag.as_deref(), scalar)?,
        _ => None,
    };
    let tag = node.tag.clone().or_else(|| {
        tag_obj
            .filter(|tag_obj| tag_obj.default == TagDefault::No)
            .map(|tag_obj| tag_obj.tag.to_owned())
    });
    if let Some(tag) = tag {
        props.push(tag_string(sctx, &tag));
    }
    let props = props.join(" ");
    if !props.is_empty() {
        ctx.indent_at_start = Some(ctx.indent_at_start.unwrap_or(0) + pi_js::utf16_len(&props) + 1);
    }
    let (str, is_scalar) = match (&node.kind, tag_obj) {
        (NodeKind::Scalar(scalar), Some(tag_obj)) => (
            stringify_scalar(sctx, tag_obj, node.tag.as_deref(), scalar, ctx),
            true,
        ),
        // A collection tag has no `stringify`: `stringifyString` without `actualString`.
        (NodeKind::Scalar(scalar), None) => (stringify_string(sctx, scalar, ctx, false), true),
        _ => (node_to_string(sctx, id, ctx)?, false),
    };
    if props.is_empty() {
        return Ok(str);
    }
    Ok(
        if is_scalar || str.starts_with('{') || str.starts_with('[') {
            format!("{props} {str}")
        } else {
            format!("{props}\n{}{str}", ctx.indent)
        },
    )
}

/// `Directives.tagString(tag)`.
fn tag_string(sctx: &StringifyContext<'_, '_>, tag: &str) -> String {
    for (handle, prefix) in &sctx.tctx.doc.directives.tags {
        if let Some(rest) = tag.strip_prefix(prefix.as_str()) {
            let escaped: String = rest
                .chars()
                .map(|c| match c {
                    '!' => "%21".to_owned(),
                    ',' => "%2C".to_owned(),
                    '[' => "%5B".to_owned(),
                    ']' => "%5D".to_owned(),
                    '{' => "%7B".to_owned(),
                    '}' => "%7D".to_owned(),
                    c => c.to_string(),
                })
                .collect();
            return format!("{handle}{escaped}");
        }
    }
    if tag.starts_with('!') {
        tag.to_owned()
    } else {
        format!("!<{tag}>")
    }
}

/// The `stringify` of a scalar tag.
fn stringify_scalar(
    sctx: &StringifyContext<'_, '_>,
    tag: &ScalarTag,
    node_tag: Option<&str>,
    scalar: &Scalar,
    ctx: &Ctx,
) -> String {
    use crate::schema::tags::{
        BINARY, BOOL_TAG, FLOAT_EXP, INT_HEX, INT_OCT, MERGE, NULL_TAG, TIMESTAMP,
    };
    let is = |t: &ScalarTag| std::ptr::eq(tag, t);
    if is(&NULL_TAG) {
        // typeof source === 'string' && nullTag.test.test(source) ? source : 'null'
        return match &scalar.source {
            Some(source) if (NULL_TAG.test.expect("test"))(source) => source.clone(),
            _ => "null".to_owned(),
        };
    }
    if is(&BOOL_TAG) {
        if let ScalarValue::Bool(value) = scalar.value
            && let Some(source) = scalar.source.as_deref().filter(|source| !source.is_empty())
            && (BOOL_TAG.test.expect("test"))(source)
            && value == source.starts_with(['t', 'T'])
        {
            return source.to_owned();
        }
        return match scalar.value {
            ScalarValue::Bool(true) => "true".to_owned(),
            ScalarValue::Bool(false) => "false".to_owned(),
            ref other => if js_truthy(other) { "true" } else { "false" }.to_owned(),
        };
    }
    let numeric = tag.tag == "tag:yaml.org,2002:int" || tag.tag == "tag:yaml.org,2002:float";
    if numeric {
        if is(&INT_OCT) || is(&INT_HEX) {
            if let ScalarValue::Number(n) = scalar.value
                && n.is_finite()
                && n == n.trunc()
                && n >= 0.0
            {
                let (radix, prefix) = if is(&INT_OCT) { (8, "0o") } else { (16, "0x") };
                return format!("{prefix}{}", to_radix_string(n, radix));
            }
        } else if is(&FLOAT_EXP) {
            let num = to_number(&scalar.value);
            if num.is_finite() {
                return to_exponential(num);
            }
        }
        return stringify_number(scalar, node_tag);
    }
    if is(&MERGE) {
        return "<<".to_owned();
    }
    if is(&BINARY)
        && let ScalarValue::Buffer(bytes) = &scalar.value
    {
        let mut str = base64::engine::general_purpose::STANDARD.encode(bytes);
        let ty = scalar.ty.unwrap_or(ScalarType::BlockLiteral);
        if ty != ScalarType::QuoteDouble {
            let line_width = (LINE_WIDTH.saturating_sub(ctx.indent.len())).max(20);
            let lines: Vec<&str> = str
                .as_bytes()
                .chunks(line_width)
                .map(|chunk| std::str::from_utf8(chunk).expect("base64 is ASCII"))
                .collect();
            str = lines.join(if ty == ScalarType::BlockLiteral {
                "\n"
            } else {
                " "
            });
        }
        return stringify_string_value(sctx, str, Some(ty), ctx, false);
    }
    if is(&TIMESTAMP)
        && let ScalarValue::Date(ms) = scalar.value
    {
        return match crate::value::date_to_iso_string(ms) {
            Some(iso) => iso
                .strip_suffix("T00:00:00.000Z")
                .or_else(|| iso.strip_suffix(".000Z"))
                .map(str::to_owned)
                .unwrap_or(iso),
            None => String::new(),
        };
    }
    let actual_string = tag.tag == STR_TAG;
    stringify_string(sctx, scalar, ctx, actual_string)
}

fn js_truthy(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Null => false,
        ScalarValue::Bool(b) => *b,
        ScalarValue::Number(n) => *n != 0.0 && !n.is_nan(),
        ScalarValue::String(s) => !s.is_empty(),
        _ => true,
    }
}

/// `Number.prototype.toString(radix)` for a non-negative integer.
fn to_radix_string(n: f64, radix: u32) -> String {
    if n == 0.0 {
        return "0".to_owned();
    }
    // Exact for every f64 integer: convert through its binary digits.
    let bits = n.to_bits();
    let exp = ((bits >> 52) & 0x7ff) as i32 - 1075;
    let mantissa = (bits & ((1 << 52) - 1)) | (1 << 52);
    let mut digits: Vec<u32> = vec![0];
    let mut big: Vec<u64> = vec![mantissa];
    // big = mantissa * 2^exp (exp >= 0 for integers >= 2^52; else shift right).
    if exp < 0 {
        big = vec![mantissa >> (-exp)];
    } else {
        for _ in 0..exp {
            let mut carry = 0u64;
            for limb in big.iter_mut() {
                let v = (*limb << 1) | carry;
                carry = *limb >> 63;
                *limb = v;
            }
            if carry != 0 {
                big.push(carry);
            }
        }
    }
    digits.clear();
    while big.iter().any(|&l| l != 0) {
        let mut rem: u128 = 0;
        for limb in big.iter_mut().rev() {
            let cur = (rem << 64) | *limb as u128;
            *limb = (cur / radix as u128) as u64;
            rem = cur % radix as u128;
        }
        digits.push(rem as u32);
    }
    digits
        .iter()
        .rev()
        .map(|d| char::from_digit(*d, radix).expect("digit"))
        .collect()
}

/// `Number.prototype.toExponential()` without a digit count: the shortest round-trip digits.
fn to_exponential(n: f64) -> String {
    let s = format!("{n:e}");
    // Rust writes "1.5e3" and "1e-7"; JavaScript writes "1.5e+3" and "1e-7".
    match s.split_once('e') {
        Some((mantissa, exp)) if !exp.starts_with('-') => format!("{mantissa}e+{exp}"),
        _ => s,
    }
}

/// `Number(value)`.
fn to_number(value: &ScalarValue) -> f64 {
    match value {
        ScalarValue::Null => 0.0,
        ScalarValue::Bool(b) => f64::from(u8::from(*b)),
        ScalarValue::Number(n) => *n,
        ScalarValue::String(s) => pi_js::string_to_number(s),
        ScalarValue::Date(ms) => *ms,
        ScalarValue::Buffer(_) | ScalarValue::Merge => f64::NAN,
    }
}

/// `stringifyNumber`.
fn stringify_number(scalar: &Scalar, tag: Option<&str>) -> String {
    let num = to_number(&scalar.value);
    if !num.is_finite() {
        return if num.is_nan() {
            ".nan"
        } else if num < 0.0 {
            "-.inf"
        } else {
            ".inf"
        }
        .to_owned();
    }
    // Object.is(value, -0) ? '-0' : JSON.stringify(value)
    let mut n = match &scalar.value {
        ScalarValue::Number(v) if *v == 0.0 && v.is_sign_negative() => "-0".to_owned(),
        ScalarValue::Number(v) => pi_js::number_to_string(*v),
        ScalarValue::String(s) => pi_js::stringify(&serde_json::Value::String(s.clone())),
        ScalarValue::Bool(b) => b.to_string(),
        ScalarValue::Null => "null".to_owned(),
        ScalarValue::Date(ms) => match crate::value::date_to_iso_string(*ms) {
            Some(iso) => pi_js::stringify(&serde_json::Value::String(iso)),
            None => "null".to_owned(),
        },
        ScalarValue::Buffer(_) | ScalarValue::Merge => String::new(),
    };
    if scalar.format.is_none()
        && scalar.min_fraction_digits > 0
        && tag.is_none_or(|tag| tag == "tag:yaml.org,2002:float")
        && n.trim_start_matches('-')
            .starts_with(|c: char| c.is_ascii_digit())
        && !n.contains('e')
    {
        let i = match n.find('.') {
            Some(i) => i,
            None => {
                let i = n.len();
                n.push('.');
                i
            }
        };
        let have = n.len() - i - 1;
        for _ in have..scalar.min_fraction_digits {
            n.push('0');
        }
    }
    n
}

// ------------------------------------------------------------------------------------------------------------
// stringifyString.js
// ------------------------------------------------------------------------------------------------------------

fn contains_document_marker(s: &str) -> bool {
    // /^(%|---|\.\.\.)/m
    s.split('\n')
        .any(|line| line.starts_with('%') || line.starts_with("---") || line.starts_with("..."))
}

fn stringify_string(
    sctx: &StringifyContext<'_, '_>,
    scalar: &Scalar,
    ctx: &Ctx,
    actual_string: bool,
) -> String {
    let value = match &scalar.value {
        ScalarValue::String(s) => s.clone(),
        other => scalar_value_to_string(other),
    };
    stringify_string_value(sctx, value, scalar.ty, ctx, actual_string)
}

/// `stringifyString({ type, value }, ctx)`.
fn stringify_string_value(
    sctx: &StringifyContext<'_, '_>,
    value: String,
    mut ty: Option<ScalarType>,
    ctx: &Ctx,
    actual_string: bool,
) -> String {
    if ty != Some(ScalarType::QuoteDouble)
        && value.chars().any(|c| {
            let c = c as u32;
            c <= 0x08 || (0x0b..=0x1f).contains(&c) || (0x7f..=0x9f).contains(&c)
        })
    {
        ty = Some(ScalarType::QuoteDouble);
    }
    match ty {
        Some(ScalarType::BlockFolded | ScalarType::BlockLiteral) => quoted_string(&value, ctx),
        Some(ScalarType::QuoteDouble) => double_quoted_string(&value, ctx),
        Some(ScalarType::QuoteSingle) => single_quoted_string(&value, ctx),
        Some(ScalarType::Plain) | None => plain_string(sctx, &value, ctx, actual_string),
    }
}

fn double_quoted_string(value: &str, ctx: &Ctx) -> String {
    let json: Vec<char> = pi_js::stringify(&serde_json::Value::String(value.to_owned()))
        .chars()
        .collect();
    let indent = if !ctx.indent.is_empty() {
        ctx.indent.clone()
    } else if contains_document_marker(value) {
        "  ".to_owned()
    } else {
        String::new()
    };
    let json_len16: usize = json.iter().map(|c| c.len_utf16()).sum();
    let slice = |a: usize, b: usize| -> String {
        json[a.min(json.len())..b.min(json.len())].iter().collect()
    };
    let mut str = String::new();
    let mut start = 0;
    let mut i = 0;
    while i < json.len() {
        let mut ch = json[i];
        if ch == ' ' && json.get(i + 1) == Some(&'\\') && json.get(i + 2) == Some(&'n') {
            str += &slice(start, i);
            str += "\\ ";
            i += 1;
            start = i;
            ch = '\\';
        }
        if ch == '\\' {
            match json.get(i + 1) {
                Some('u') => {
                    str += &slice(start, i);
                    let code = slice(i + 2, i + 6);
                    match code.as_str() {
                        "0000" => str += "\\0",
                        "0007" => str += "\\a",
                        "000b" => str += "\\v",
                        "001b" => str += "\\e",
                        "0085" => str += "\\N",
                        "00a0" => str += "\\_",
                        "2028" => str += "\\L",
                        "2029" => str += "\\P",
                        _ => {
                            if let Some(low) = code.strip_prefix("00") {
                                str += "\\x";
                                str += low;
                            } else {
                                str += &slice(i, i + 6);
                            }
                        }
                    }
                    i += 5;
                    start = i + 1;
                }
                Some('n') => {
                    // implicitKey, or the 40 char minimum for multi-line output
                    if ctx.implicit_key || json.get(i + 2) == Some(&'"') || json_len16 < 40 {
                        i += 1;
                    } else {
                        str += &slice(start, i);
                        str += "\n\n";
                        while json.get(i + 2) == Some(&'\\')
                            && json.get(i + 3) == Some(&'n')
                            && json.get(i + 4) != Some(&'"')
                        {
                            str.push('\n');
                            i += 2;
                        }
                        str += &indent;
                        if json.get(i + 2) == Some(&' ') {
                            str.push('\\');
                        }
                        i += 1;
                        start = i + 1;
                    }
                }
                _ => i += 1,
            }
        }
        i += 1;
    }
    let str = if start != 0 {
        str + &slice(start, json.len())
    } else {
        json.iter().collect()
    };
    if ctx.implicit_key {
        str
    } else {
        fold_flow_lines(&str, &indent, FoldMode::Quoted, ctx.indent_at_start)
    }
}

fn single_quoted_string(value: &str, ctx: &Ctx) -> String {
    let ws_around_newline = value.contains(" \n")
        || value.contains("\t\n")
        || value.contains("\n ")
        || value.contains("\n\t");
    if (ctx.implicit_key && value.contains('\n')) || ws_around_newline {
        return double_quoted_string(value, ctx);
    }
    let indent = if !ctx.indent.is_empty() {
        ctx.indent.clone()
    } else if contains_document_marker(value) {
        "  ".to_owned()
    } else {
        String::new()
    };
    let escaped = value.replace('\'', "''");
    let res = format!(
        "'{}'",
        replace_newline_runs(&escaped, &format!("\n{indent}"))
    );
    if ctx.implicit_key {
        res
    } else {
        fold_flow_lines(&res, &indent, FoldMode::Flow, ctx.indent_at_start)
    }
}

/// `.replace(/\n+/g, `$&${suffix}`)`.
fn replace_newline_runs(s: &str, suffix: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(c) = chars.next() {
        out.push(c);
        if c == '\n' && chars.peek() != Some(&'\n') {
            out += suffix;
        }
    }
    out
}

fn quoted_string(value: &str, ctx: &Ctx) -> String {
    let has_double = value.contains('"');
    let has_single = value.contains('\'');
    if has_double && !has_single {
        single_quoted_string(value, ctx)
    } else {
        double_quoted_string(value, ctx)
    }
}

fn plain_string(
    sctx: &StringifyContext<'_, '_>,
    value: &str,
    ctx: &Ctx,
    actual_string: bool,
) -> String {
    let _ = sctx;
    // inFlow is always true here.
    if (ctx.implicit_key && value.contains('\n')) || value.contains(['[', ']', '{', '}', ',']) {
        return quoted_string(value, ctx);
    }
    if needs_quotes(value) {
        return quoted_string(value, ctx);
    }
    if contains_document_marker(value) && ctx.implicit_key && ctx.indent == INDENT_STEP {
        return quoted_string(value, ctx);
    }
    let str = replace_newline_runs(value, &format!("\n{}", ctx.indent));
    if actual_string {
        let resolves_otherwise = CORE_SCALAR_TAGS.iter().any(|tag| {
            tag.default == TagDefault::Yes
                && tag.tag != STR_TAG
                && tag.test.is_some_and(|test| test(&str))
        });
        if resolves_otherwise {
            return quoted_string(value, ctx);
        }
    }
    if ctx.implicit_key {
        str
    } else {
        fold_flow_lines(&str, &ctx.indent, FoldMode::Flow, ctx.indent_at_start)
    }
}

/// `/^[\n\t ,[\]{}#&*!|>'"%@`]|^[?-]$|^[?-][ \t]|[\n:][ \t]|[ \t]\n|[\n\t ]#|[\n\t :]$/`
fn needs_quotes(value: &str) -> bool {
    let chars: Vec<char> = value.chars().collect();
    let Some(&first) = chars.first() else {
        return false;
    };
    if "\n\t ,[]{}#&*!|>'\"%@`".contains(first) {
        return true;
    }
    if (first == '?' || first == '-')
        && (chars.len() == 1 || matches!(chars.get(1), Some(' ' | '\t')))
    {
        return true;
    }
    for w in chars.windows(2) {
        match (w[0], w[1]) {
            ('\n' | ':', ' ' | '\t') => return true,
            (' ' | '\t', '\n') => return true,
            ('\n' | '\t' | ' ', '#') => return true,
            _ => {}
        }
    }
    matches!(chars.last(), Some('\n' | '\t' | ' ' | ':'))
}

// ------------------------------------------------------------------------------------------------------------
// foldFlowLines.js, without FOLD_BLOCK (block scalars are never written in flow style)
// ------------------------------------------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
enum FoldMode {
    Flow,
    Quoted,
}

/// `foldFlowLines(text, indent, mode, { indentAtStart, lineWidth: 80, minContentWidth: 20 })`, on UTF-16 units.
fn fold_flow_lines(
    text: &str,
    indent: &str,
    mode: FoldMode,
    indent_at_start: Option<usize>,
) -> String {
    const MIN_CONTENT_WIDTH: usize = 20;
    let t: Vec<u16> = text.encode_utf16().collect();
    let indent_len = pi_js::utf16_len(indent) as isize;
    let line_width = LINE_WIDTH as isize;
    let end_step = (1 + MIN_CONTENT_WIDTH as isize).max(1 + line_width - indent_len);
    if t.len() as isize <= end_step {
        return text.to_owned();
    }
    let at = |i: isize| -> Option<u16> {
        if i < 0 {
            None
        } else {
            t.get(i as usize).copied()
        }
    };
    let (space, nl, tab, backslash) = (b' ' as u16, b'\n' as u16, b'\t' as u16, b'\\' as u16);
    let mut folds: Vec<isize> = Vec::new();
    let mut escaped_folds: HashSet<isize> = HashSet::new();
    let mut end = line_width - indent_len;
    if let Some(indent_at_start) = indent_at_start {
        if indent_at_start as isize > line_width - 2.max(MIN_CONTENT_WIDTH as isize) {
            folds.push(0);
        } else {
            end = line_width - indent_at_start as isize;
        }
    }
    let mut split: Option<isize> = None;
    let mut prev: Option<u16> = None;
    let mut i: isize = -1;
    let mut esc_start: isize = -1;
    let mut esc_end: isize = -1;
    loop {
        i += 1;
        // `for (let ch; (ch = text[i]);)`: stops at the end, and at a NUL unit, as JavaScript's truthiness does.
        let Some(mut ch) = at(i).filter(|&c| c != 0) else {
            break;
        };
        if mode == FoldMode::Quoted && ch == backslash {
            esc_start = i;
            i += match at(i + 1) {
                Some(c) if c == b'x' as u16 => 3,
                Some(c) if c == b'u' as u16 => 5,
                Some(c) if c == b'U' as u16 => 9,
                _ => 1,
            };
            esc_end = i;
        }
        if ch == nl {
            end = i + indent_len + end_step;
            split = None;
        } else {
            if ch == space && prev.is_some_and(|p| p != space && p != nl && p != tab) {
                let next = at(i + 1);
                if next.is_some_and(|n| n != 0 && n != space && n != nl && n != tab) {
                    split = Some(i);
                }
            }
            if i >= end {
                // `if (split)`: a split at 0 is falsy.
                if let Some(s) = split.filter(|&s| s != 0) {
                    folds.push(s);
                    end = s + end_step;
                    split = None;
                } else if mode == FoldMode::Quoted {
                    while prev == Some(space) || prev == Some(tab) {
                        prev = Some(ch);
                        i += 1;
                        ch = at(i).unwrap_or(0);
                    }
                    let j = if i > esc_end + 1 {
                        i - 2
                    } else {
                        esc_start - 1
                    };
                    if escaped_folds.contains(&j) {
                        return text.to_owned();
                    }
                    folds.push(j);
                    escaped_folds.insert(j);
                    end = j + end_step;
                    split = None;
                }
            }
        }
        prev = Some(ch);
    }
    if folds.is_empty() {
        return text.to_owned();
    }
    let slice = |a: isize, b: isize| -> Vec<u16> {
        let len = t.len() as isize;
        let a = a.clamp(0, len) as usize;
        let b = b.clamp(0, len) as usize;
        if a < b { t[a..b].to_vec() } else { Vec::new() }
    };
    let indent16: Vec<u16> = indent.encode_utf16().collect();
    let mut res = slice(0, folds[0]);
    for (k, &fold) in folds.iter().enumerate() {
        // `folds[i + 1] || text.length`
        let end = folds
            .get(k + 1)
            .copied()
            .filter(|&f| f != 0)
            .unwrap_or(t.len() as isize);
        if fold == 0 {
            res = vec![nl];
            res.extend(&indent16);
            res.extend(slice(0, end));
        } else {
            if mode == FoldMode::Quoted && escaped_folds.contains(&fold) {
                if let Some(c) = at(fold) {
                    res.push(c);
                }
                res.push(backslash);
            }
            res.push(nl);
            res.extend(&indent16);
            res.extend(slice(fold + 1, end));
        }
    }
    String::from_utf16_lossy(&res)
}
