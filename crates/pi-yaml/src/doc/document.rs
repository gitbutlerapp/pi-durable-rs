//! Port of yaml 2.9.0 dist/doc/Document.js, the parts `YAML.parse` uses: the composed contents, the errors and
//! `toJS`.
//!
//! Not ported: the document comments, warnings (upstream only logs them), the node creation and stringify methods.

use super::directives::Directives;
use crate::errors::YamlError;
use crate::nodes::node::{NodeId, Nodes};

#[derive(Debug, Clone)]
pub struct Document {
    pub nodes: Nodes,
    pub contents: Option<NodeId>,
    pub directives: Directives,
    pub errors: Vec<YamlError>,
    pub range: [usize; 3],
    /// The known collection tags the composer pushed onto `schema.tags`, which the stringify of keys finds.
    pub pushed_tags: Vec<&'static str>,
}

impl Document {
    pub fn new(directives: Directives) -> Self {
        Document {
            nodes: Nodes::default(),
            contents: None,
            directives,
            errors: Vec::new(),
            range: [0, 0, 0],
            pushed_tags: Vec::new(),
        }
    }
}
