//! Port of yaml 2.9.0 dist/parse/parser.js.
//!
//! Upstream's generators become methods that push the tokens they yield to `out`. Upstream holds references to the
//! stack's top token and to arrays inside its parent (`getPrevProps`); here the methods reach them through
//! `self.stack` by index, which mutates the same tokens.
//!
//! Offsets count chars of the source, not UTF-16 code units. `onNewLine` is the `line_starts` field, which collects
//! the offsets upstream passes to it. `process.env.LOG_TOKENS` is not ported.

use super::cst::{CollectionItem, Token, TokenType, token_type};
use super::lexer::Lexer;

fn includes_token(list: &[Token], ty: TokenType) -> bool {
    list.iter().any(|token| token.ty == ty)
}

/// Returns `None` where upstream returns -1.
fn find_non_empty_index(list: &[Token]) -> Option<usize> {
    list.iter().position(|token| {
        !matches!(
            token.ty,
            TokenType::Space | TokenType::Comment | TokenType::Newline
        )
    })
}

fn is_flow_token(token: Option<&Token>) -> bool {
    token.is_some_and(|token| {
        matches!(
            token.ty,
            TokenType::Alias
                | TokenType::Scalar
                | TokenType::SingleQuotedScalar
                | TokenType::DoubleQuotedScalar
                | TokenType::FlowCollection
        )
    })
}

/// Returns `None` where upstream returns a fresh empty array.
fn get_prev_props(parent: &mut Token) -> Option<&mut Vec<Token>> {
    match parent.ty {
        TokenType::Document => Some(&mut parent.start),
        TokenType::BlockMap => {
            let it = parent.items.last_mut()?;
            Some(match &mut it.sep {
                Some(sep) => sep,
                None => &mut it.start,
            })
        }
        TokenType::BlockSeq => Some(&mut parent.items.last_mut()?.start),
        // should not happen
        _ => None,
    }
}

/// Note: May modify input array
fn get_first_key_start_props(prev: Option<&mut Vec<Token>>) -> Vec<Token> {
    let Some(prev) = prev else {
        return Vec::new();
    };
    if prev.is_empty() {
        return Vec::new();
    }
    let mut i = prev.len() as isize;
    loop {
        i -= 1;
        if i < 0 {
            break;
        }
        match prev[i as usize].ty {
            TokenType::DocStart
            | TokenType::ExplicitKeyInd
            | TokenType::MapValueInd
            | TokenType::SeqItemInd
            | TokenType::Newline => break,
            _ => {}
        }
    }
    let mut i = (i + 1) as usize;
    while prev
        .get(i)
        .is_some_and(|token| token.ty == TokenType::Space)
    {
        i += 1;
    }
    prev.split_off(i.min(prev.len()))
}

fn fix_flow_seq_items(fc: &mut Token) {
    if fc
        .flow_start
        .as_ref()
        .is_some_and(|start| start.ty == TokenType::FlowSeqStart)
    {
        for it in &mut fc.items {
            let Some(sep) = &it.sep else {
                continue;
            };
            if it.value.is_none()
                && !includes_token(&it.start, TokenType::ExplicitKeyInd)
                && !includes_token(sep, TokenType::MapValueInd)
            {
                if it.key.is_some() {
                    it.value = it.key.take();
                }
                let sep = it.sep.take().unwrap_or_default();
                if is_flow_token(it.value.as_deref()) {
                    let value = it.value.as_mut().expect("is_flow_token checked the value");
                    match &mut value.end {
                        Some(end) => end.extend(sep),
                        None => value.end = Some(sep),
                    }
                } else {
                    it.start.extend(sep);
                }
            }
        }
    }
}

/// `atIndentedComment(start, indent)`, with the parser's current type and indent passed in.
fn at_indented_comment(
    ty: TokenType,
    current_indent: usize,
    start: &[Token],
    indent: usize,
) -> bool {
    if ty != TokenType::Comment {
        return false;
    }
    if current_indent <= indent {
        return false;
    }
    start
        .iter()
        .all(|st| st.ty == TokenType::Newline || st.ty == TokenType::Space)
}

/// An item with only a `start`.
fn start_item(start: Vec<Token>) -> CollectionItem {
    CollectionItem {
        start,
        ..CollectionItem::default()
    }
}

/// An item `{ start, key, sep }`, where `key: None` is upstream's `key: null`.
fn key_item(start: Vec<Token>, key: Option<Token>, sep: Vec<Token>) -> CollectionItem {
    CollectionItem {
        start,
        key: key.map(Box::new),
        sep: Some(sep),
        ..CollectionItem::default()
    }
}

/// A collection token of type `ty` with these items.
fn collection(ty: TokenType, offset: usize, indent: usize, items: Vec<CollectionItem>) -> Token {
    let mut token = Token::new(ty, offset, indent, "");
    token.items = items;
    token
}

fn error_token(offset: usize, message: String, source: &str) -> Token {
    let mut token = Token::new(TokenType::Error, offset, 0, source);
    token.message = message;
    token
}

/// A YAML concrete syntax tree (CST) parser
pub struct Parser {
    /// If true, space and sequence indicators count as indentation
    at_new_line: bool,
    /// If true, next token is a scalar value
    at_scalar: bool,
    /// Current indentation level
    indent: usize,
    /// Current offset since the start of parsing
    offset: usize,
    /// On the same line with a block map key
    on_key_line: bool,
    /// Top indicates the node that's currently being built
    stack: Vec<Token>,
    /// The source of the current token, set in parse()
    source: String,
    /// The length of `source` in chars.
    source_len: usize,
    /// The type of the current token, set in parse(). Upstream starts with `''`; it is always set before it is read.
    ty: TokenType,
    lexer: Lexer,
    /// The start position of each new line (including the start of input), upstream's `onNewLine` calls.
    pub line_starts: Vec<usize>,
    /// The tokens yielded so far.
    out: Vec<Token>,
}

impl Default for Parser {
    fn default() -> Self {
        Self::new()
    }
}

impl Parser {
    pub fn new() -> Self {
        Parser {
            at_new_line: true,
            at_scalar: false,
            indent: 0,
            offset: 0,
            on_key_line: false,
            stack: Vec::new(),
            source: String::new(),
            source_len: 0,
            ty: TokenType::DocMode,
            lexer: Lexer::new(),
            line_starts: Vec::new(),
            out: Vec::new(),
        }
    }

    /// Parse `source` as a YAML stream.
    ///
    /// Errors are not thrown, but returned as `{ type: 'error', message }` tokens.
    ///
    /// Returns the tokens representing each directive, document, and other structure.
    pub fn parse(&mut self, source: &str) -> Vec<Token> {
        if self.offset == 0 {
            self.line_starts.push(0);
        }
        for lexeme in self.lexer.lex(source) {
            self.next(lexeme);
        }
        self.end();
        std::mem::take(&mut self.out)
    }

    /// Advance the parser by the `source` of one lexical token.
    pub fn next(&mut self, source: String) {
        self.source_len = source.chars().count();
        self.source = source;
        if self.at_scalar {
            self.at_scalar = false;
            self.step();
            self.offset += self.source_len;
            return;
        }
        match token_type(&self.source) {
            None => {
                let message = format!("Not a YAML token: {}", self.source);
                let error = error_token(self.offset, message, &self.source);
                self.pop(Some(error));
                self.offset += self.source_len;
            }
            Some(TokenType::Scalar) => {
                self.at_new_line = false;
                self.at_scalar = true;
                self.ty = TokenType::Scalar;
            }
            Some(ty) => {
                self.ty = ty;
                self.step();
                match ty {
                    TokenType::Newline => {
                        self.at_new_line = true;
                        self.indent = 0;
                        self.line_starts.push(self.offset + self.source_len);
                    }
                    TokenType::Space => {
                        if self.at_new_line && self.source.starts_with(' ') {
                            self.indent += self.source_len;
                        }
                    }
                    TokenType::ExplicitKeyInd | TokenType::MapValueInd | TokenType::SeqItemInd => {
                        if self.at_new_line {
                            self.indent += self.source_len;
                        }
                    }
                    TokenType::DocMode | TokenType::FlowErrorEnd => return,
                    _ => self.at_new_line = false,
                }
                self.offset += self.source_len;
            }
        }
    }

    /// Call at end of input to push out any remaining constructions
    pub fn end(&mut self) {
        while !self.stack.is_empty() {
            self.pop(None);
        }
    }

    fn source_token(&self) -> Token {
        Token::new(self.ty, self.offset, self.indent, self.source.clone())
    }

    fn step(&mut self) {
        let top = self.stack.last().map(|top| top.ty);
        if self.ty == TokenType::DocEnd && top != Some(TokenType::DocEnd) {
            while !self.stack.is_empty() {
                self.pop(None);
            }
            self.stack.push(Token::new(
                TokenType::DocEnd,
                self.offset,
                0,
                self.source.clone(),
            ));
            return;
        }
        let Some(top) = top else {
            return self.stream();
        };
        match top {
            TokenType::Document => self.document(),
            TokenType::Alias
            | TokenType::Scalar
            | TokenType::SingleQuotedScalar
            | TokenType::DoubleQuotedScalar => self.scalar(),
            TokenType::BlockScalar => self.block_scalar(),
            TokenType::BlockMap => self.block_map(),
            TokenType::BlockSeq => self.block_sequence(),
            TokenType::FlowCollection => self.flow_collection(),
            TokenType::DocEnd => self.document_end(),
            // should not happen
            _ => self.pop(None),
        }
    }

    fn pop(&mut self, error: Option<Token>) {
        let token = match error {
            Some(error) => Some(error),
            None => self.stack.pop(),
        };
        let Some(mut token) = token else {
            // should not happen
            let message = "Tried to pop an empty stack".to_string();
            self.out.push(error_token(self.offset, message, ""));
            return;
        };
        let Some(top) = self.stack.last_mut() else {
            self.out.push(token);
            return;
        };
        if token.ty == TokenType::BlockScalar {
            // Block scalars use their parent rather than header indent
            token.indent = if top.has_indent() { top.indent } else { 0 };
        } else if token.ty == TokenType::FlowCollection && top.ty == TokenType::Document {
            // Ignore all indent for top-level flow collections
            token.indent = 0;
        }
        if token.ty == TokenType::FlowCollection {
            fix_flow_seq_items(&mut token);
        }
        match top.ty {
            TokenType::Document => top.value = Some(Box::new(token)),
            TokenType::BlockScalar => {
                top.props.push(token); // error
                return;
            }
            TokenType::BlockMap => {
                let it = top.items.last_mut().expect("a block map has an item");
                if it.value.is_some() {
                    top.items
                        .push(key_item(Vec::new(), Some(token), Vec::new()));
                    self.on_key_line = true;
                    return;
                } else if it.sep.is_some() {
                    it.value = Some(Box::new(token));
                } else {
                    it.key = Some(Box::new(token));
                    it.sep = Some(Vec::new());
                    self.on_key_line = !it.explicit_key;
                    return;
                }
            }
            TokenType::BlockSeq => {
                let it = top.items.last_mut().expect("a block sequence has an item");
                if it.value.is_some() {
                    top.items.push(CollectionItem {
                        value: Some(Box::new(token)),
                        ..CollectionItem::default()
                    });
                } else {
                    it.value = Some(Box::new(token));
                }
            }
            TokenType::FlowCollection => {
                match top.items.last_mut() {
                    Some(it) if it.value.is_none() => {
                        if it.sep.is_some() {
                            it.value = Some(Box::new(token));
                        } else {
                            it.key = Some(Box::new(token));
                            it.sep = Some(Vec::new());
                        }
                    }
                    _ => top
                        .items
                        .push(key_item(Vec::new(), Some(token), Vec::new())),
                }
                return;
            }
            // should not happen
            _ => {
                self.pop(None);
                self.pop(Some(token));
                return;
            }
        }
        // Here top is a document, block map or block sequence and the token is its value or its last item's value.
        let token = match top.ty {
            TokenType::Document => top.value.as_deref_mut(),
            _ => top.items.last_mut().and_then(|it| it.value.as_deref_mut()),
        }
        .expect("the token was just added");
        if matches!(token.ty, TokenType::BlockMap | TokenType::BlockSeq) {
            let token_indent = token.indent;
            let moves = token.items.last().is_some_and(|last| {
                last.sep.is_none()
                    && last.value.is_none()
                    && !last.start.is_empty()
                    && find_non_empty_index(&last.start).is_none()
                    && (token_indent == 0
                        || last
                            .start
                            .iter()
                            .all(|st| st.ty != TokenType::Comment || st.indent < token_indent))
            });
            if moves {
                let last = token.items.pop().expect("checked above");
                if top.ty == TokenType::Document {
                    top.end = Some(last.start);
                } else {
                    top.items.push(start_item(last.start));
                }
            }
        }
    }

    fn stream(&mut self) {
        match self.ty {
            TokenType::DirectiveLine => {
                self.out.push(Token::new(
                    TokenType::Directive,
                    self.offset,
                    0,
                    self.source.clone(),
                ));
                return;
            }
            TokenType::ByteOrderMark
            | TokenType::Space
            | TokenType::Comment
            | TokenType::Newline => {
                let token = self.source_token();
                self.out.push(token);
                return;
            }
            TokenType::DocMode | TokenType::DocStart => {
                let mut doc = Token::new(TokenType::Document, self.offset, 0, "");
                if self.ty == TokenType::DocStart {
                    doc.start.push(self.source_token());
                }
                self.stack.push(doc);
                return;
            }
            _ => {}
        }
        let message = format!("Unexpected {} token in YAML stream", self.ty.as_str());
        self.out
            .push(error_token(self.offset, message, &self.source));
    }

    fn document(&mut self) {
        let st = self.source_token();
        let doc = self.stack.last_mut().expect("document is on the stack");
        if doc.value.is_some() {
            return self.line_end();
        }
        match self.ty {
            TokenType::DocStart => {
                if find_non_empty_index(&doc.start).is_some() {
                    self.pop(None);
                    self.step();
                } else {
                    doc.start.push(st);
                }
                return;
            }
            TokenType::Anchor
            | TokenType::Tag
            | TokenType::Space
            | TokenType::Comment
            | TokenType::Newline => {
                doc.start.push(st);
                return;
            }
            _ => {}
        }
        if let Some(bv) = self.start_block_value() {
            self.stack.push(bv);
        } else {
            let message = format!("Unexpected {} token in YAML document", self.ty.as_str());
            self.out
                .push(error_token(self.offset, message, &self.source));
        }
    }

    fn scalar(&mut self) {
        if self.ty == TokenType::MapValueInd {
            let st = self.source_token();
            let n = self.stack.len();
            let start = get_first_key_start_props(
                n.checked_sub(2)
                    .and_then(|i| get_prev_props(&mut self.stack[i])),
            );
            let mut scalar = self.stack.pop().expect("scalar is on the stack");
            let sep = match scalar.end.take() {
                Some(mut sep) => {
                    sep.push(st);
                    sep
                }
                None => vec![st],
            };
            let map = collection(
                TokenType::BlockMap,
                scalar.offset,
                scalar.indent,
                vec![key_item(start, Some(scalar), sep)],
            );
            self.on_key_line = true;
            self.stack.push(map);
        } else {
            self.line_end();
        }
    }

    fn block_scalar(&mut self) {
        match self.ty {
            TokenType::Space | TokenType::Comment | TokenType::Newline => {
                let st = self.source_token();
                let scalar = self.stack.last_mut().expect("block scalar is on the stack");
                scalar.props.push(st);
            }
            TokenType::Scalar => {
                let scalar = self.stack.last_mut().expect("block scalar is on the stack");
                scalar.source = self.source.clone();
                // block-scalar source includes trailing newline
                self.at_new_line = true;
                self.indent = 0;
                self.push_new_lines_in_source();
                self.pop(None);
            }
            // should not happen
            _ => {
                self.pop(None);
                self.step();
            }
        }
    }

    /// Upstream's loop that calls `onNewLine` after each `\n` in `this.source`.
    fn push_new_lines_in_source(&mut self) {
        for (i, ch) in self.source.chars().enumerate() {
            if ch == '\n' {
                self.line_starts.push(self.offset + i + 1);
            }
        }
    }

    fn block_map(&mut self) {
        let st = self.source_token();
        let ty = self.ty;
        let n = self.stack.len();
        let map = &mut self.stack[n - 1];
        let map_indent = map.indent;
        let last = map.items.len() - 1;
        // it.sep is true-ish if pair already has key or : separator
        match ty {
            TokenType::Newline => {
                self.on_key_line = false;
                let it = &mut map.items[last];
                if let Some(value) = &mut it.value {
                    match &mut value.end {
                        Some(end) if end.last().is_some_and(|t| t.ty == TokenType::Comment) => {
                            end.push(st)
                        }
                        _ => map.items.push(start_item(vec![st])),
                    }
                } else if let Some(sep) = &mut it.sep {
                    sep.push(st);
                } else {
                    it.start.push(st);
                }
                return;
            }
            TokenType::Space | TokenType::Comment => {
                let it = &mut map.items[last];
                if it.value.is_some() {
                    map.items.push(start_item(vec![st]));
                } else if let Some(sep) = &mut it.sep {
                    sep.push(st);
                } else {
                    if at_indented_comment(ty, self.indent, &map.items[last].start, map_indent) {
                        let has_prev_end = last > 0
                            && map.items[last - 1]
                                .value
                                .as_ref()
                                .is_some_and(|value| value.end.is_some());
                        if has_prev_end {
                            let it = map.items.pop().expect("checked above");
                            let prev = map.items.last_mut().expect("checked above");
                            let end = prev
                                .value
                                .as_mut()
                                .and_then(|value| value.end.as_mut())
                                .expect("checked above");
                            end.extend(it.start);
                            end.push(st);
                            return;
                        }
                    }
                    map.items[last].start.push(st);
                }
                return;
            }
            _ => {}
        }
        if self.indent >= map_indent {
            let at_map_indent = !self.on_key_line && self.indent == map_indent;
            let it = &mut map.items[last];
            let at_next_item = at_map_indent
                && (it.sep.is_some() || it.explicit_key)
                && ty != TokenType::SeqItemInd;
            // For empty nodes, assign newline-separated not indented empty tokens to following node
            let mut start = Vec::new();
            if at_next_item
                && it.value.is_none()
                && let Some(sep) = &mut it.sep
            {
                let mut nl = Vec::new();
                for (i, st) in sep.iter().enumerate() {
                    match st.ty {
                        TokenType::Newline => nl.push(i),
                        TokenType::Space => {}
                        TokenType::Comment => {
                            if st.indent > map_indent {
                                nl.clear();
                            }
                        }
                        _ => nl.clear(),
                    }
                }
                if nl.len() >= 2 {
                    start = sep.split_off(nl[1]);
                }
            }
            match ty {
                TokenType::Anchor | TokenType::Tag => {
                    if at_next_item || it.value.is_some() {
                        start.push(st);
                        map.items.push(start_item(start));
                        self.on_key_line = true;
                    } else if let Some(sep) = &mut it.sep {
                        sep.push(st);
                    } else {
                        it.start.push(st);
                    }
                    return;
                }
                TokenType::ExplicitKeyInd => {
                    if it.sep.is_none() && !it.explicit_key {
                        it.start.push(st);
                        it.explicit_key = true;
                    } else if at_next_item || it.value.is_some() {
                        start.push(st);
                        map.items.push(CollectionItem {
                            start,
                            explicit_key: true,
                            ..CollectionItem::default()
                        });
                    } else {
                        let (offset, indent) = (self.offset, self.indent);
                        self.stack.push(collection(
                            TokenType::BlockMap,
                            offset,
                            indent,
                            vec![CollectionItem {
                                start: vec![st],
                                explicit_key: true,
                                ..CollectionItem::default()
                            }],
                        ));
                    }
                    self.on_key_line = true;
                    return;
                }
                TokenType::MapValueInd => {
                    let (offset, indent) = (self.offset, self.indent);
                    if it.explicit_key {
                        if it.sep.is_none() {
                            if includes_token(&it.start, TokenType::Newline) {
                                it.key = None;
                                it.sep = Some(vec![st]);
                            } else {
                                let start = get_first_key_start_props(Some(&mut it.start));
                                self.stack.push(collection(
                                    TokenType::BlockMap,
                                    offset,
                                    indent,
                                    vec![key_item(start, None, vec![st])],
                                ));
                            }
                        } else if it.value.is_some() {
                            map.items.push(key_item(Vec::new(), None, vec![st]));
                        } else if includes_token(
                            it.sep.as_deref().unwrap_or_default(),
                            TokenType::MapValueInd,
                        ) {
                            self.stack.push(collection(
                                TokenType::BlockMap,
                                offset,
                                indent,
                                vec![key_item(start, None, vec![st])],
                            ));
                        } else if is_flow_token(it.key.as_deref())
                            && !includes_token(
                                it.sep.as_deref().unwrap_or_default(),
                                TokenType::Newline,
                            )
                        {
                            let start = get_first_key_start_props(Some(&mut it.start));
                            let key = it.key.take().map(|key| *key);
                            let mut sep = it.sep.take().unwrap_or_default();
                            sep.push(st);
                            self.stack.push(collection(
                                TokenType::BlockMap,
                                offset,
                                indent,
                                vec![key_item(start, key, sep)],
                            ));
                        } else if let Some(sep) = &mut it.sep {
                            // When start is not empty, this is not actually at the next item
                            sep.extend(start);
                            sep.push(st);
                        }
                    } else if it.sep.is_none() {
                        it.key = None;
                        it.sep = Some(vec![st]);
                    } else if it.value.is_some() || at_next_item {
                        map.items.push(key_item(start, None, vec![st]));
                    } else if includes_token(
                        it.sep.as_deref().unwrap_or_default(),
                        TokenType::MapValueInd,
                    ) {
                        self.stack.push(collection(
                            TokenType::BlockMap,
                            offset,
                            indent,
                            vec![key_item(Vec::new(), None, vec![st])],
                        ));
                    } else if let Some(sep) = &mut it.sep {
                        sep.push(st);
                    }
                    self.on_key_line = true;
                    return;
                }
                TokenType::Alias
                | TokenType::Scalar
                | TokenType::SingleQuotedScalar
                | TokenType::DoubleQuotedScalar => {
                    let at_value = it.value.is_some();
                    let has_sep = it.sep.is_some();
                    let fs = self.flow_scalar(ty);
                    let map = &mut self.stack[n - 1];
                    if at_next_item || at_value {
                        map.items.push(key_item(start, Some(fs), Vec::new()));
                        self.on_key_line = true;
                    } else if has_sep {
                        self.stack.push(fs);
                    } else {
                        let it = &mut map.items[last];
                        it.key = Some(Box::new(fs));
                        it.sep = Some(Vec::new());
                        self.on_key_line = true;
                    }
                    return;
                }
                _ => {
                    if let Some(bv) = self.start_block_value() {
                        let it = &self.stack[n - 1].items[last];
                        if bv.ty == TokenType::BlockSeq {
                            if !it.explicit_key
                                && it
                                    .sep
                                    .as_ref()
                                    .is_some_and(|sep| !includes_token(sep, TokenType::Newline))
                            {
                                let error = error_token(
                                    self.offset,
                                    "Unexpected block-seq-ind on same line with key".to_string(),
                                    &self.source,
                                );
                                self.pop(Some(error));
                                return;
                            }
                        } else if at_map_indent {
                            self.stack[n - 1].items.push(start_item(start));
                        }
                        self.stack.push(bv);
                        return;
                    }
                }
            }
        }
        self.pop(None);
        self.step();
    }

    fn block_sequence(&mut self) {
        let st = self.source_token();
        let n = self.stack.len();
        let seq = &mut self.stack[n - 1];
        let seq_indent = seq.indent;
        let last = seq.items.len() - 1;
        match self.ty {
            TokenType::Newline => {
                let it = &mut seq.items[last];
                if let Some(value) = &mut it.value {
                    match &mut value.end {
                        Some(end) if end.last().is_some_and(|t| t.ty == TokenType::Comment) => {
                            end.push(st)
                        }
                        _ => seq.items.push(start_item(vec![st])),
                    }
                } else {
                    it.start.push(st);
                }
                return;
            }
            TokenType::Space | TokenType::Comment => {
                if seq.items[last].value.is_some() {
                    seq.items.push(start_item(vec![st]));
                } else {
                    if at_indented_comment(self.ty, self.indent, &seq.items[last].start, seq_indent)
                    {
                        let has_prev_end = last > 0
                            && seq.items[last - 1]
                                .value
                                .as_ref()
                                .is_some_and(|value| value.end.is_some());
                        if has_prev_end {
                            let it = seq.items.pop().expect("checked above");
                            let prev = seq.items.last_mut().expect("checked above");
                            let end = prev
                                .value
                                .as_mut()
                                .and_then(|value| value.end.as_mut())
                                .expect("checked above");
                            end.extend(it.start);
                            end.push(st);
                            return;
                        }
                    }
                    seq.items[last].start.push(st);
                }
                return;
            }
            // Upstream breaks out of the switch when the item has a value or the indent is not deeper.
            TokenType::Anchor | TokenType::Tag
                if !(seq.items[last].value.is_some() || self.indent <= seq_indent) =>
            {
                seq.items[last].start.push(st);
                return;
            }
            // Upstream breaks out of the switch when the indent differs.
            TokenType::SeqItemInd if self.indent == seq_indent => {
                let it = &mut seq.items[last];
                if it.value.is_some() || includes_token(&it.start, TokenType::SeqItemInd) {
                    seq.items.push(start_item(vec![st]));
                } else {
                    it.start.push(st);
                }
                return;
            }
            _ => {}
        }
        if self.indent > seq_indent
            && let Some(bv) = self.start_block_value()
        {
            self.stack.push(bv);
            return;
        }
        self.pop(None);
        self.step();
    }

    fn flow_collection(&mut self) {
        let st = self.source_token();
        let n = self.stack.len();
        if self.ty == TokenType::FlowErrorEnd {
            loop {
                self.pop(None);
                if self.stack.last().map(|top| top.ty) != Some(TokenType::FlowCollection) {
                    break;
                }
            }
            return;
        }
        let fc = &mut self.stack[n - 1];
        if fc.end.as_ref().is_none_or(|end| end.is_empty()) {
            let it = fc.items.last_mut();
            match self.ty {
                TokenType::Comma | TokenType::ExplicitKeyInd => {
                    match it {
                        Some(it) if it.sep.is_none() => it.start.push(st),
                        _ => fc.items.push(start_item(vec![st])),
                    }
                    return;
                }
                TokenType::MapValueInd => {
                    match it {
                        Some(it) if it.value.is_none() => match &mut it.sep {
                            Some(sep) => sep.push(st),
                            None => {
                                it.key = None;
                                it.sep = Some(vec![st]);
                            }
                        },
                        _ => fc.items.push(key_item(Vec::new(), None, vec![st])),
                    }
                    return;
                }
                TokenType::Space
                | TokenType::Comment
                | TokenType::Newline
                | TokenType::Anchor
                | TokenType::Tag => {
                    match it {
                        Some(it) if it.value.is_none() => match &mut it.sep {
                            Some(sep) => sep.push(st),
                            None => it.start.push(st),
                        },
                        _ => fc.items.push(start_item(vec![st])),
                    }
                    return;
                }
                TokenType::Alias
                | TokenType::Scalar
                | TokenType::SingleQuotedScalar
                | TokenType::DoubleQuotedScalar => {
                    // 0: no item or it has a value, 1: it has a sep, 2: neither
                    let state = match it {
                        Some(it) if it.value.is_none() => {
                            if it.sep.is_some() {
                                1
                            } else {
                                2
                            }
                        }
                        _ => 0,
                    };
                    let fs = self.flow_scalar(self.ty);
                    let fc = &mut self.stack[n - 1];
                    match state {
                        0 => fc.items.push(key_item(Vec::new(), Some(fs), Vec::new())),
                        1 => self.stack.push(fs),
                        _ => {
                            let it = fc.items.last_mut().expect("checked above");
                            it.key = Some(Box::new(fs));
                            it.sep = Some(Vec::new());
                        }
                    }
                    return;
                }
                TokenType::FlowMapEnd | TokenType::FlowSeqEnd => {
                    fc.end.get_or_insert_with(Vec::new).push(st);
                    return;
                }
                _ => {}
            }
            if let Some(bv) = self.start_block_value() {
                self.stack.push(bv);
            } else {
                self.pop(None);
                self.step();
            }
        } else {
            let fc_indent = fc.indent;
            let Some(parent) = n.checked_sub(2).map(|i| &mut self.stack[i]) else {
                // should not happen
                return self.line_end();
            };
            if parent.ty == TokenType::BlockMap
                && ((self.ty == TokenType::MapValueInd && parent.indent == fc_indent)
                    || (self.ty == TokenType::Newline
                        && parent.items.last().is_some_and(|it| it.sep.is_none())))
            {
                self.pop(None);
                self.step();
            } else if self.ty == TokenType::MapValueInd && parent.ty != TokenType::FlowCollection {
                let start = get_first_key_start_props(get_prev_props(parent));
                let mut fc = self.stack.pop().expect("flow collection is on the stack");
                fix_flow_seq_items(&mut fc);
                let mut sep = fc
                    .end
                    .as_mut()
                    .map(|end| end.split_off(1))
                    .unwrap_or_default();
                sep.push(st);
                let map = collection(
                    TokenType::BlockMap,
                    fc.offset,
                    fc.indent,
                    vec![key_item(start, Some(fc), sep)],
                );
                self.on_key_line = true;
                self.stack.push(map);
            } else {
                self.line_end();
            }
        }
    }

    fn flow_scalar(&mut self, ty: TokenType) -> Token {
        self.push_new_lines_in_source();
        Token::new(ty, self.offset, self.indent, self.source.clone())
    }

    /// The parent is the stack's top token.
    fn start_block_value(&mut self) -> Option<Token> {
        match self.ty {
            TokenType::Alias
            | TokenType::Scalar
            | TokenType::SingleQuotedScalar
            | TokenType::DoubleQuotedScalar => Some(self.flow_scalar(self.ty)),
            TokenType::BlockScalarHeader => {
                let mut token = Token::new(TokenType::BlockScalar, self.offset, self.indent, "");
                token.props.push(self.source_token());
                Some(token)
            }
            TokenType::FlowMapStart | TokenType::FlowSeqStart => {
                let mut token = Token::new(TokenType::FlowCollection, self.offset, self.indent, "");
                token.flow_start = Some(Box::new(self.source_token()));
                token.end = Some(Vec::new());
                Some(token)
            }
            TokenType::SeqItemInd => Some(collection(
                TokenType::BlockSeq,
                self.offset,
                self.indent,
                vec![start_item(vec![self.source_token()])],
            )),
            TokenType::ExplicitKeyInd => {
                self.on_key_line = true;
                let st = self.source_token();
                let mut start =
                    get_first_key_start_props(self.stack.last_mut().and_then(get_prev_props));
                start.push(st);
                Some(collection(
                    TokenType::BlockMap,
                    self.offset,
                    self.indent,
                    vec![CollectionItem {
                        start,
                        explicit_key: true,
                        ..CollectionItem::default()
                    }],
                ))
            }
            TokenType::MapValueInd => {
                self.on_key_line = true;
                let st = self.source_token();
                let start =
                    get_first_key_start_props(self.stack.last_mut().and_then(get_prev_props));
                Some(collection(
                    TokenType::BlockMap,
                    self.offset,
                    self.indent,
                    vec![key_item(start, None, vec![st])],
                ))
            }
            _ => None,
        }
    }

    fn document_end(&mut self) {
        if self.ty != TokenType::DocMode {
            let st = self.source_token();
            let doc_end = self.stack.last_mut().expect("doc-end is on the stack");
            doc_end.end.get_or_insert_with(Vec::new).push(st);
            if self.ty == TokenType::Newline {
                self.pop(None);
            }
        }
    }

    /// The token is the stack's top token.
    fn line_end(&mut self) {
        match self.ty {
            TokenType::Comma
            | TokenType::DocStart
            | TokenType::DocEnd
            | TokenType::FlowSeqEnd
            | TokenType::FlowMapEnd
            | TokenType::MapValueInd => {
                self.pop(None);
                self.step();
            }
            // newline, space, comment, and all other values, which are errors
            _ => {
                if self.ty == TokenType::Newline {
                    self.on_key_line = false;
                }
                let st = self.source_token();
                let token = self.stack.last_mut().expect("token is on the stack");
                token.end.get_or_insert_with(Vec::new).push(st);
                if self.ty == TokenType::Newline {
                    self.pop(None);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, Value, json};

    /// Upstream's CST for each input of a corpus, made by running yaml 2.9.0's `Parser` in Node with a
    /// `LineCounter`. The script converted every offset and line start from UTF-16 code units to chars.
    const FIXTURE: &str = include_str!("testdata/cst.json");

    fn tokens_json(tokens: &[Token]) -> Value {
        Value::Array(tokens.iter().map(token_json).collect())
    }

    /// The JSON upstream's token of the same shape gives, with only the fields that shape has.
    fn token_json(token: &Token) -> Value {
        let mut obj = Map::new();
        obj.insert("type".into(), json!(token.ty.as_str()));
        obj.insert("offset".into(), json!(token.offset));
        if token.has_indent() {
            obj.insert("indent".into(), json!(token.indent));
        }
        match token.ty {
            TokenType::Error => {
                obj.insert("message".into(), json!(token.message));
                obj.insert("source".into(), json!(token.source));
            }
            TokenType::Document => {
                obj.insert("start".into(), tokens_json(&token.start));
                if let Some(value) = &token.value {
                    obj.insert("value".into(), token_json(value));
                }
            }
            TokenType::BlockScalar => {
                obj.insert("props".into(), tokens_json(&token.props));
                obj.insert("source".into(), json!(token.source));
            }
            TokenType::BlockMap | TokenType::BlockSeq => {
                obj.insert("items".into(), items_json(&token.items));
            }
            TokenType::FlowCollection => {
                let start = token
                    .flow_start
                    .as_ref()
                    .expect("flow collection has a start");
                obj.insert("start".into(), token_json(start));
                obj.insert("items".into(), items_json(&token.items));
            }
            _ => {
                obj.insert("source".into(), json!(token.source));
            }
        }
        if let Some(end) = &token.end {
            obj.insert("end".into(), tokens_json(end));
        }
        Value::Object(obj)
    }

    fn items_json(items: &[CollectionItem]) -> Value {
        Value::Array(
            items
                .iter()
                .map(|it| {
                    let mut obj = Map::new();
                    obj.insert("start".into(), tokens_json(&it.start));
                    if it.explicit_key {
                        obj.insert("explicitKey".into(), json!(true));
                    }
                    if let Some(sep) = &it.sep {
                        let key = it.key.as_deref().map_or(Value::Null, token_json);
                        obj.insert("key".into(), key);
                        obj.insert("sep".into(), tokens_json(sep));
                    }
                    if let Some(value) = &it.value {
                        obj.insert("value".into(), token_json(value));
                    }
                    Value::Object(obj)
                })
                .collect(),
        )
    }

    #[test]
    fn cst_matches_upstream() {
        let cases: Vec<Value> = serde_json::from_str(FIXTURE).expect("fixture is JSON");
        assert!(cases.len() >= 150);
        let mut failures = Vec::new();
        for case in &cases {
            let src = case["src"].as_str().expect("src is a string");
            let mut parser = Parser::new();
            let tokens = parser.parse(src);
            let actual = json!({
                "tokens": tokens_json(&tokens),
                "lineStarts": parser.line_starts,
            });
            let expected = json!({
                "tokens": case["tokens"],
                "lineStarts": case["lineStarts"],
            });
            if actual != expected {
                failures.push(format!(
                    "input {src:?}\nexpected {expected}\nactual   {actual}"
                ));
            }
        }
        assert!(
            failures.is_empty(),
            "{} of {} cases differ:\n\n{}",
            failures.len(),
            cases.len(),
            failures.join("\n\n")
        );
    }

    #[test]
    fn lexer_emits_control_characters() {
        let lexemes = Lexer::new().lex("a: [b\nc: d");
        assert_eq!(
            lexemes,
            [
                "\x02", "\x1f", "a", ":", " ", "[", "\x1f", "b", "\n", "\x18", "\x1f", "c", ":",
                " ", "\x1f", "d"
            ]
        );
    }
}
