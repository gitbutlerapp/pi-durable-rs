//! Port of yaml 2.9.0 dist/compose/resolve-props.js.

use super::composer::{ErrorSource, OnError, len};
use crate::parse::cst::{Token, TokenType};

pub struct ResolvePropsOptions<'a> {
    /// `flow`: the collection name, such as "flow map", inside flow collections.
    pub flow: Option<&'a str>,
    pub indicator: TokenType,
    pub next: Option<&'a Token>,
    pub offset: usize,
    pub parent_indent: usize,
    pub start_on_newline: bool,
}

#[derive(Clone, Default)]
pub struct Props<'a> {
    pub comma: Option<&'a Token>,
    pub found: Option<&'a Token>,
    pub space_before: bool,
    pub comment: String,
    pub has_newline: bool,
    pub anchor: Option<&'a Token>,
    pub tag: Option<&'a Token>,
    pub newline_after_prop: Option<&'a Token>,
    pub end: usize,
    pub start: usize,
}

pub fn resolve_props<'a>(
    tokens: &'a [Token],
    opts: ResolvePropsOptions<'a>,
    on_error: &mut OnError,
) -> Props<'a> {
    let ResolvePropsOptions {
        flow,
        indicator,
        next,
        offset,
        parent_indent,
        start_on_newline,
    } = opts;
    let mut space_before = false;
    let mut at_newline = start_on_newline;
    let mut has_space = start_on_newline;
    let mut comment = String::new();
    let mut comment_sep = String::new();
    let mut has_newline = false;
    let mut req_space = false;
    let mut tab: Option<&Token> = None;
    let mut anchor: Option<&Token> = None;
    let mut tag: Option<&Token> = None;
    let mut newline_after_prop: Option<&Token> = None;
    let mut comma: Option<&Token> = None;
    let mut found: Option<&Token> = None;
    let mut start: Option<usize> = None;
    for token in tokens {
        if req_space {
            if token.ty != TokenType::Space
                && token.ty != TokenType::Newline
                && token.ty != TokenType::Comma
            {
                on_error.error(
                    ErrorSource::Offset(token.offset),
                    "MISSING_CHAR",
                    "Tags and anchors must be separated from the next token by white space",
                );
            }
            req_space = false;
        }
        if let Some(t) = tab {
            if at_newline && token.ty != TokenType::Comment && token.ty != TokenType::Newline {
                on_error.error(
                    ErrorSource::Token(t),
                    "TAB_AS_INDENT",
                    "Tabs are not allowed as indentation",
                );
            }
            tab = None;
        }
        match token.ty {
            TokenType::Space => {
                if flow.is_none()
                    && (indicator != TokenType::DocStart
                        || next.map(|n| n.ty) != Some(TokenType::FlowCollection))
                    && token.source.contains('\t')
                {
                    tab = Some(token);
                }
                has_space = true;
            }
            TokenType::Comment => {
                if !has_space {
                    on_error.error(
                        ErrorSource::Token(token),
                        "MISSING_CHAR",
                        "Comments must be separated from other tokens by white space characters",
                    );
                }
                let cb = if token.source.len() > 1 {
                    &token.source[1..]
                } else {
                    " "
                };
                if comment.is_empty() {
                    comment = cb.to_owned();
                } else {
                    comment += &comment_sep;
                    comment += cb;
                }
                comment_sep.clear();
                at_newline = false;
            }
            TokenType::Newline => {
                if at_newline {
                    if !comment.is_empty() {
                        comment += &token.source;
                    } else if found.is_none() || indicator != TokenType::SeqItemInd {
                        space_before = true;
                    }
                } else {
                    comment_sep += &token.source;
                }
                at_newline = true;
                has_newline = true;
                if anchor.is_some() || tag.is_some() {
                    newline_after_prop = Some(token);
                }
                has_space = true;
            }
            TokenType::Anchor => {
                if anchor.is_some() {
                    on_error.error(
                        ErrorSource::Token(token),
                        "MULTIPLE_ANCHORS",
                        "A node can have at most one anchor",
                    );
                }
                if token.source.ends_with(':') {
                    on_error.warning();
                }
                anchor = Some(token);
                start.get_or_insert(token.offset);
                at_newline = false;
                has_space = false;
                req_space = true;
            }
            TokenType::Tag => {
                if tag.is_some() {
                    on_error.error(
                        ErrorSource::Token(token),
                        "MULTIPLE_TAGS",
                        "A node can have at most one tag",
                    );
                }
                tag = Some(token);
                start.get_or_insert(token.offset);
                at_newline = false;
                has_space = false;
                req_space = true;
            }
            ty if ty == indicator => {
                if anchor.is_some() || tag.is_some() {
                    on_error.error(
                        ErrorSource::Token(token),
                        "BAD_PROP_ORDER",
                        format!(
                            "Anchors and tags must be after the {} indicator",
                            token.source
                        ),
                    );
                }
                if found.is_some() {
                    on_error.error(
                        ErrorSource::Token(token),
                        "UNEXPECTED_TOKEN",
                        format!(
                            "Unexpected {} in {}",
                            token.source,
                            flow.unwrap_or("collection")
                        ),
                    );
                }
                found = Some(token);
                at_newline =
                    indicator == TokenType::SeqItemInd || indicator == TokenType::ExplicitKeyInd;
                has_space = false;
            }
            TokenType::Comma if flow.is_some() => {
                let flow = flow.unwrap_or_default();
                if comma.is_some() {
                    on_error.error(
                        ErrorSource::Token(token),
                        "UNEXPECTED_TOKEN",
                        format!("Unexpected , in {flow}"),
                    );
                }
                comma = Some(token);
                at_newline = false;
                has_space = false;
            }
            _ => {
                on_error.error(
                    ErrorSource::Token(token),
                    "UNEXPECTED_TOKEN",
                    format!("Unexpected {} token", token.ty.as_str()),
                );
                at_newline = false;
                has_space = false;
            }
        }
    }
    let end = match tokens.last() {
        Some(last) => last.offset + len(&last.source),
        None => offset,
    };
    if req_space
        && let Some(next) = next
        && next.ty != TokenType::Space
        && next.ty != TokenType::Newline
        && next.ty != TokenType::Comma
        && (next.ty != TokenType::Scalar || !next.source.is_empty())
    {
        on_error.error(
            ErrorSource::Offset(next.offset),
            "MISSING_CHAR",
            "Tags and anchors must be separated from the next token by white space",
        );
    }
    if let Some(t) = tab
        && ((at_newline && t.indent <= parent_indent)
            || matches!(
                next.map(|n| n.ty),
                Some(TokenType::BlockMap | TokenType::BlockSeq)
            ))
    {
        on_error.error(
            ErrorSource::Token(t),
            "TAB_AS_INDENT",
            "Tabs are not allowed as indentation",
        );
    }
    Props {
        comma,
        found,
        space_before,
        comment,
        has_newline,
        anchor,
        tag,
        newline_after_prop,
        end,
        start: start.unwrap_or(end),
    }
}
