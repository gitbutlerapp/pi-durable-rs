//! Port of yaml 2.9.0 dist/compose/util-contains-newline.js.

use crate::parse::cst::{Token, TokenType};

/// `containsNewline(key)`; `None` for a missing key (upstream's `null`).
pub fn contains_newline(key: Option<&Token>) -> Option<bool> {
    crate::with_stack(|| token_contains_newline(key))
}

fn token_contains_newline(key: Option<&Token>) -> Option<bool> {
    let key = key?;
    Some(match key.ty {
        TokenType::Alias
        | TokenType::Scalar
        | TokenType::DoubleQuotedScalar
        | TokenType::SingleQuotedScalar => {
            if key.source.contains('\n') {
                return Some(true);
            }
            if let Some(end) = &key.end {
                for st in end {
                    if st.ty == TokenType::Newline {
                        return Some(true);
                    }
                }
            }
            false
        }
        TokenType::FlowCollection => {
            for it in &key.items {
                for st in &it.start {
                    if st.ty == TokenType::Newline {
                        return Some(true);
                    }
                }
                if let Some(sep) = &it.sep {
                    for st in sep {
                        if st.ty == TokenType::Newline {
                            return Some(true);
                        }
                    }
                }
                if contains_newline(it.key.as_deref()) == Some(true)
                    || contains_newline(it.value.as_deref()) == Some(true)
                {
                    return Some(true);
                }
            }
            false
        }
        _ => true,
    })
}
