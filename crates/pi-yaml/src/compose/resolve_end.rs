//! Port of yaml 2.9.0 dist/compose/resolve-end.js.

use super::composer::{ErrorSource, OnError, len};
use crate::parse::cst::{Token, TokenType};

pub struct ResolvedEnd {
    pub comment: String,
    pub offset: usize,
}

pub fn resolve_end(
    end: Option<&[Token]>,
    mut offset: usize,
    req_space: bool,
    on_error: &mut OnError,
) -> ResolvedEnd {
    let mut comment = String::new();
    if let Some(end) = end {
        let mut has_space = false;
        let mut sep = String::new();
        for token in end {
            let source = &token.source;
            match token.ty {
                TokenType::Space => has_space = true,
                TokenType::Comment => {
                    if req_space && !has_space {
                        on_error.error(
                            ErrorSource::Token(token),
                            "MISSING_CHAR",
                            "Comments must be separated from other tokens by white space characters",
                        );
                    }
                    let cb = if source.len() > 1 { &source[1..] } else { " " };
                    if comment.is_empty() {
                        comment = cb.to_owned();
                    } else {
                        comment += &sep;
                        comment += cb;
                    }
                    sep.clear();
                }
                TokenType::Newline => {
                    if !comment.is_empty() {
                        sep += source;
                    }
                    has_space = true;
                }
                _ => on_error.error(
                    ErrorSource::Token(token),
                    "UNEXPECTED_TOKEN",
                    format!("Unexpected {} at node end", token.ty.as_str()),
                ),
            }
            offset += len(source);
        }
    }
    ResolvedEnd { comment, offset }
}
