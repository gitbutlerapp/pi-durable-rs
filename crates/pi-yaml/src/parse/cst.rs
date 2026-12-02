//! Port of yaml 2.9.0 dist/parse/cst.js and the token types of dist/parse/cst.d.ts.
//!
//! JavaScript's CST tokens are objects of a dozen shapes with optional fields that the parser adds and deletes. Here
//! every token is one [`Token`] struct with a [`TokenType`] and the union of those fields, so the parser can move
//! fields between tokens as upstream does. Fields a shape does not have stay empty.
//!
//! Offsets and lengths count `char`s of the source, not UTF-16 code units. `errors::prettify_error` converts them to
//! UTF-16 where it builds the message, so the line and column match upstream's.
//!
//! Not ported: `createScalarToken`, `resolveAsScalar`, `setScalarValue`, `stringify`, `visit`: `YAML.parse` does
//! not use them.

/// The byte order mark.
pub const BOM: &str = "\u{FEFF}";
/// Start of doc-mode.
pub const DOCUMENT: &str = "\x02";
/// Unexpected end of flow-mode.
pub const FLOW_END: &str = "\x18";
/// Next token is a scalar value.
pub const SCALAR: &str = "\x1f";

/// The `type` of a token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenType {
    // SourceToken
    ByteOrderMark,
    DocMode,
    DocStart,
    Space,
    Comment,
    Newline,
    DirectiveLine,
    Anchor,
    Tag,
    SeqItemInd,
    ExplicitKeyInd,
    MapValueInd,
    FlowMapStart,
    FlowMapEnd,
    FlowSeqStart,
    FlowSeqEnd,
    FlowErrorEnd,
    Comma,
    BlockScalarHeader,
    // ErrorToken
    Error,
    // Directive
    Directive,
    // Document
    Document,
    // DocumentEnd
    DocEnd,
    // FlowScalar
    Alias,
    Scalar,
    SingleQuotedScalar,
    DoubleQuotedScalar,
    // BlockScalar
    BlockScalar,
    // BlockMap
    BlockMap,
    // BlockSequence
    BlockSeq,
    // FlowCollection
    FlowCollection,
}

impl TokenType {
    /// The `type` string upstream uses, for messages such as "Unexpected flow-seq-end token in YAML stream".
    pub fn as_str(self) -> &'static str {
        match self {
            TokenType::ByteOrderMark => "byte-order-mark",
            TokenType::DocMode => "doc-mode",
            TokenType::DocStart => "doc-start",
            TokenType::Space => "space",
            TokenType::Comment => "comment",
            TokenType::Newline => "newline",
            TokenType::DirectiveLine => "directive-line",
            TokenType::Anchor => "anchor",
            TokenType::Tag => "tag",
            TokenType::SeqItemInd => "seq-item-ind",
            TokenType::ExplicitKeyInd => "explicit-key-ind",
            TokenType::MapValueInd => "map-value-ind",
            TokenType::FlowMapStart => "flow-map-start",
            TokenType::FlowMapEnd => "flow-map-end",
            TokenType::FlowSeqStart => "flow-seq-start",
            TokenType::FlowSeqEnd => "flow-seq-end",
            TokenType::FlowErrorEnd => "flow-error-end",
            TokenType::Comma => "comma",
            TokenType::BlockScalarHeader => "block-scalar-header",
            TokenType::Error => "error",
            TokenType::Directive => "directive",
            TokenType::Document => "document",
            TokenType::DocEnd => "doc-end",
            TokenType::Alias => "alias",
            TokenType::Scalar => "scalar",
            TokenType::SingleQuotedScalar => "single-quoted-scalar",
            TokenType::DoubleQuotedScalar => "double-quoted-scalar",
            TokenType::BlockScalar => "block-scalar",
            TokenType::BlockMap => "block-map",
            TokenType::BlockSeq => "block-seq",
            TokenType::FlowCollection => "flow-collection",
        }
    }
}

/// An item of a block map, block sequence or flow collection (`CollectionItem`).
///
/// `key` is `None` both where upstream's `key` is missing and where it is `null`; upstream sets `key` and `sep`
/// together, so `sep.is_some()` tells the two apart.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CollectionItem {
    pub start: Vec<Token>,
    pub explicit_key: bool,
    pub key: Option<Box<Token>>,
    pub sep: Option<Vec<Token>>,
    pub value: Option<Box<Token>>,
}

/// A CST token: `SourceToken`, `ErrorToken`, `Directive`, `Document`, `DocumentEnd`, `FlowScalar`, `BlockScalar`,
/// `BlockMap`, `BlockSequence` or `FlowCollection`, told apart by `ty`.
#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    pub ty: TokenType,
    pub offset: usize,
    /// Every shape but `ErrorToken`, `Directive`, `Document` and `DocumentEnd` has an indent.
    pub indent: usize,
    pub source: String,
    /// `ErrorToken.message`.
    pub message: String,
    /// `Document.start`.
    pub start: Vec<Token>,
    /// `FlowCollection.start`.
    pub flow_start: Option<Box<Token>>,
    /// `Document.value`.
    pub value: Option<Box<Token>>,
    /// `end` of `Document`, `DocumentEnd`, `FlowScalar` and `FlowCollection`; `None` where upstream's is missing.
    pub end: Option<Vec<Token>>,
    /// `BlockScalar.props`.
    pub props: Vec<Token>,
    /// `items` of `BlockMap`, `BlockSequence` and `FlowCollection`.
    pub items: Vec<CollectionItem>,
}

/// Drops nested tokens with a loop: the compiler's recursive drop overflows the stack on deeply nested documents.
impl Drop for Token {
    fn drop(&mut self) {
        let mut stack = Vec::new();
        self.take_children(&mut stack);
        while let Some(mut token) = stack.pop() {
            token.take_children(&mut stack);
        }
    }
}

impl Token {
    fn take_children(&mut self, out: &mut Vec<Token>) {
        out.append(&mut self.start);
        out.append(&mut self.props);
        if let Some(mut end) = self.end.take() {
            out.append(&mut end);
        }
        out.extend(self.flow_start.take().map(|token| *token));
        out.extend(self.value.take().map(|token| *token));
        for mut item in std::mem::take(&mut self.items) {
            out.append(&mut item.start);
            if let Some(mut sep) = item.sep.take() {
                out.append(&mut sep);
            }
            out.extend(item.key.take().map(|token| *token));
            out.extend(item.value.take().map(|token| *token));
        }
    }

    /// A token of type `ty` with every other field empty.
    pub fn new(ty: TokenType, offset: usize, indent: usize, source: impl Into<String>) -> Self {
        Token {
            ty,
            offset,
            indent,
            source: source.into(),
            message: String::new(),
            start: Vec::new(),
            flow_start: None,
            value: None,
            end: None,
            props: Vec::new(),
            items: Vec::new(),
        }
    }

    /// `'indent' in token`.
    pub fn has_indent(&self) -> bool {
        !matches!(
            self.ty,
            TokenType::Error | TokenType::Directive | TokenType::Document | TokenType::DocEnd
        )
    }

    /// `'end' in token` for the shapes that may have an `end` array.
    pub fn has_end_field(&self) -> bool {
        matches!(
            self.ty,
            TokenType::Document
                | TokenType::DocEnd
                | TokenType::Alias
                | TokenType::Scalar
                | TokenType::SingleQuotedScalar
                | TokenType::DoubleQuotedScalar
                | TokenType::FlowCollection
        )
    }
}

/// `true` if `token` is a flow or block collection.
pub fn is_collection(token: Option<&Token>) -> bool {
    token.is_some_and(|token| {
        matches!(
            token.ty,
            TokenType::BlockMap | TokenType::BlockSeq | TokenType::FlowCollection
        )
    })
}

/// `true` if `token` is a flow or block scalar; not an alias.
pub fn is_scalar(token: Option<&Token>) -> bool {
    token.is_some_and(|token| {
        matches!(
            token.ty,
            TokenType::Scalar
                | TokenType::SingleQuotedScalar
                | TokenType::DoubleQuotedScalar
                | TokenType::BlockScalar
        )
    })
}

/// Identify the type of a lexer token. May return `None` for unknown tokens.
pub fn token_type(source: &str) -> Option<TokenType> {
    match source {
        BOM => return Some(TokenType::ByteOrderMark),
        DOCUMENT => return Some(TokenType::DocMode),
        FLOW_END => return Some(TokenType::FlowErrorEnd),
        SCALAR => return Some(TokenType::Scalar),
        "---" => return Some(TokenType::DocStart),
        "..." => return Some(TokenType::DocEnd),
        "" | "\n" | "\r\n" => return Some(TokenType::Newline),
        "-" => return Some(TokenType::SeqItemInd),
        "?" => return Some(TokenType::ExplicitKeyInd),
        ":" => return Some(TokenType::MapValueInd),
        "{" => return Some(TokenType::FlowMapStart),
        "}" => return Some(TokenType::FlowMapEnd),
        "[" => return Some(TokenType::FlowSeqStart),
        "]" => return Some(TokenType::FlowSeqEnd),
        "," => return Some(TokenType::Comma),
        _ => {}
    }
    match source.chars().next() {
        Some(' ' | '\t') => Some(TokenType::Space),
        Some('#') => Some(TokenType::Comment),
        Some('%') => Some(TokenType::DirectiveLine),
        Some('*') => Some(TokenType::Alias),
        Some('&') => Some(TokenType::Anchor),
        Some('!') => Some(TokenType::Tag),
        Some('\'') => Some(TokenType::SingleQuotedScalar),
        Some('"') => Some(TokenType::DoubleQuotedScalar),
        Some('|' | '>') => Some(TokenType::BlockScalarHeader),
        _ => None,
    }
}
