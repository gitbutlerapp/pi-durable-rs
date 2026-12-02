//! Port of yaml 2.9.0 dist/compose/util-empty-scalar-position.js.

use super::composer::len;
use crate::parse::cst::{Token, TokenType};

pub fn empty_scalar_position(
    mut offset: usize,
    before: Option<&[Token]>,
    pos: Option<usize>,
) -> usize {
    if let Some(before) = before {
        let pos = pos.unwrap_or(before.len());
        let mut i = pos as isize - 1;
        while i >= 0 {
            let st = &before[i as usize];
            match st.ty {
                TokenType::Space | TokenType::Comment | TokenType::Newline => {
                    offset -= len(&st.source);
                    i -= 1;
                    continue;
                }
                _ => {}
            }
            let mut j = i as usize + 1;
            while let Some(st) = before.get(j)
                && st.ty == TokenType::Space
            {
                offset += len(&st.source);
                j += 1;
            }
            break;
        }
    }
    offset
}
