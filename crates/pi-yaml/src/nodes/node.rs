//! The document nodes of yaml 2.9.0: dist/nodes/{Node,Scalar,YAMLMap,YAMLSeq,Pair,Alias}.js and the node classes of
//! the yaml-1.1 tags (`YAMLSet`, `YAMLOMap`), as data.
//!
//! JavaScript links nodes by reference and tells them apart by identity (`node === this`, the `anchors` Map of
//! `toJS`). Here a document owns its nodes in an arena, [`Nodes`], and a [`NodeId`] is a node's identity.

/// A node's index in [`Nodes`].
pub type NodeId = usize;

/// `Scalar.type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScalarType {
    BlockFolded,
    BlockLiteral,
    Plain,
    QuoteDouble,
    QuoteSingle,
}

/// `Scalar.value`: what a scalar tag's `resolve` returned.
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
    Null,
    Bool(bool),
    Number(f64),
    String(String),
    /// `!!timestamp`: milliseconds since the epoch.
    Date(f64),
    /// `!!binary`.
    Buffer(Vec<u8>),
    /// `!!merge`: `Symbol('<<')` with `addToJSMap`.
    Merge,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Scalar {
    pub value: ScalarValue,
    /// `scalar.source`: the string value before tag resolution. `None` for the null key `resolvePairs` makes for an
    /// empty map (`new Scalar(null)`), whose source is `undefined`.
    pub source: Option<String>,
    pub ty: Option<ScalarType>,
    /// `tag.format`, such as `HEX`, `OCT` or `EXP`.
    pub format: Option<&'static str>,
    /// `minFractionDigits` that the float tag sets for values like `1.50`.
    pub min_fraction_digits: usize,
}

/// `Pair`: `key` and `value` are `None` where upstream's are `null`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pair {
    pub key: Option<NodeId>,
    pub value: Option<NodeId>,
}

/// The class of a map node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MapClass {
    YamlMap,
    /// `YAMLSet` of `!!set`.
    YamlSet,
}

/// The class of a sequence node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeqClass {
    YamlSeq,
    /// `YAMLOMap` of `!!omap`.
    YamlOMap,
}

/// An item of a sequence: a node, or a `Pair` after `!!pairs` or `!!omap` turned single-pair maps into pairs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SeqItem {
    Node(NodeId),
    Pair(Pair),
}

#[derive(Debug, Clone, PartialEq)]
pub enum NodeKind {
    Scalar(Scalar),
    Map {
        class: MapClass,
        flow: bool,
        items: Vec<Pair>,
    },
    Seq {
        class: SeqClass,
        flow: bool,
        items: Vec<SeqItem>,
    },
    /// `Alias` with its `source`, the anchor name.
    Alias(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Node {
    pub kind: NodeKind,
    pub anchor: Option<String>,
    pub tag: Option<String>,
    pub range: [usize; 3],
    /// `comment`, `commentBefore` and `spaceBefore`; an empty comment is upstream's missing one. Only the stringify
    /// of collection keys reads them.
    pub comment: String,
    pub comment_before: String,
    pub space_before: bool,
}

/// `comment += '\n' + more` where `comment` is set, else `comment = more`.
pub fn append_comment(comment: &mut String, more: &str) {
    if more.is_empty() {
        return;
    }
    if !comment.is_empty() {
        comment.push('\n');
    }
    comment.push_str(more);
}

impl Node {
    pub fn is_scalar(&self) -> bool {
        matches!(self.kind, NodeKind::Scalar(_))
    }
    pub fn is_map(&self) -> bool {
        matches!(self.kind, NodeKind::Map { .. })
    }
    pub fn is_seq(&self) -> bool {
        matches!(self.kind, NodeKind::Seq { .. })
    }
    pub fn is_alias(&self) -> bool {
        matches!(self.kind, NodeKind::Alias(_))
    }
    pub fn is_collection(&self) -> bool {
        self.is_map() || self.is_seq()
    }
    /// `hasAnchor(node)`: a non-empty anchor.
    pub fn has_anchor(&self) -> bool {
        self.anchor
            .as_deref()
            .is_some_and(|anchor| !anchor.is_empty())
    }
    pub fn scalar(&self) -> Option<&Scalar> {
        match &self.kind {
            NodeKind::Scalar(scalar) => Some(scalar),
            _ => None,
        }
    }
}

/// The arena that owns a document's nodes.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Nodes {
    pub nodes: Vec<Node>,
}

impl Nodes {
    pub fn add(&mut self, kind: NodeKind) -> NodeId {
        self.nodes.push(Node {
            kind,
            anchor: None,
            tag: None,
            range: [0, 0, 0],
            comment: String::new(),
            comment_before: String::new(),
            space_before: false,
        });
        self.nodes.len() - 1
    }

    pub fn get(&self, id: NodeId) -> &Node {
        &self.nodes[id]
    }

    pub fn get_mut(&mut self, id: NodeId) -> &mut Node {
        &mut self.nodes[id]
    }

    /// The items of a map node; empty for other nodes.
    pub fn map_items(&self, id: NodeId) -> &[Pair] {
        match &self.nodes[id].kind {
            NodeKind::Map { items, .. } => items,
            _ => &[],
        }
    }

    /// `Collection.hasAllNullValues(allowScalar)`.
    pub fn has_all_null_values(&self, id: NodeId, allow_scalar: bool) -> bool {
        self.map_items(id).iter().all(|pair| match pair.value {
            None => true,
            Some(value) => {
                allow_scalar
                    && self.nodes[value].scalar().is_some_and(|scalar| {
                        scalar.value == ScalarValue::Null
                            && self.nodes[value].comment_before.is_empty()
                            && self.nodes[value].comment.is_empty()
                            && self.nodes[value].tag.is_none()
                    })
            }
        })
    }

    /// The nodes that are aliases or have an anchor, in the order `visit` reaches them from `root`.
    pub fn alias_and_anchor_nodes(&self, root: Option<NodeId>) -> Vec<NodeId> {
        let mut out = Vec::new();
        if let Some(root) = root {
            self.visit(root, &mut out);
        }
        out
    }

    fn visit(&self, id: NodeId, out: &mut Vec<NodeId>) {
        crate::with_stack(|| self.visit_node(id, out));
    }

    fn visit_node(&self, id: NodeId, out: &mut Vec<NodeId>) {
        let node = &self.nodes[id];
        if node.is_alias() || node.has_anchor() {
            out.push(id);
        }
        match &node.kind {
            NodeKind::Map { items, .. } => {
                for pair in items {
                    self.visit_pair(pair, out);
                }
            }
            NodeKind::Seq { items, .. } => {
                for item in items {
                    match item {
                        SeqItem::Node(item) => self.visit(*item, out),
                        SeqItem::Pair(pair) => self.visit_pair(pair, out),
                    }
                }
            }
            _ => {}
        }
    }

    fn visit_pair(&self, pair: &Pair, out: &mut Vec<NodeId>) {
        if let Some(key) = pair.key {
            self.visit(key, out);
        }
        if let Some(value) = pair.value {
            self.visit(value, out);
        }
    }
}
