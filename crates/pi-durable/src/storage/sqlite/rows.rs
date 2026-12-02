//! Port of packages/durable/src/storage/sqlite/rows.ts at upstream 0b251093e.
//!
//! How Durable's records map to SQLite: JSON text, and a document's scope and address columns.
//!
//! Deviations from upstream:
//! - `Cell`'s `number` is [`Cell::Integer`]: every number Durable stores in a cell is an ID, a seq, a version, a flag
//!   or a family, all integers, and every such column is a STRICT INTEGER, which stores a bound REAL (node:sqlite's
//!   binding of a JavaScript number) as the same integer.
//! - `addressParts` takes any [`AddressFields`]: a `DocumentAddress`, `DocumentCreate` or `DocumentRecord`.
//! - `parseJson` returns the parse error instead of throwing it; `encodeJson` is `pi_js::to_string`. `parseJson`
//!   refuses a value nested more than `pi_js::depth::MAX_DEPTH` levels deep (see [`parse_json`]).

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use chord::sqlite::SqliteValue;

use crate::types::{
    DocumentAddress, DocumentCreate, DocumentHistory, DocumentRecord, DocumentScope, Id,
};

/// A value of a stored cell, as Durable's rows hold them.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(untagged)]
pub enum Cell {
    Text(String),
    Integer(i64),
    Null,
}

impl From<Cell> for SqliteValue {
    fn from(cell: Cell) -> Self {
        match cell {
            Cell::Text(text) => SqliteValue::Text(text),
            Cell::Integer(value) => SqliteValue::Integer(value),
            Cell::Null => SqliteValue::Null,
        }
    }
}

impl From<String> for Cell {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl From<&str> for Cell {
    fn from(text: &str) -> Self {
        Self::Text(text.to_owned())
    }
}

impl From<i64> for Cell {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl<T: Into<Cell>> From<Option<T>> for Cell {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Null, Into::into)
    }
}

/// An ID or seq as a cell.
pub fn id_cell(id: impl Id) -> Cell {
    Cell::Integer(id_integer(id))
}

/// An ID's number as SQLite's integer: IDs are safe integers, below `i64::MAX`.
pub fn id_integer(id: impl Id) -> i64 {
    i64::try_from(id.get()).expect("IDs are safe integers")
}

/// A seq as a cell.
pub fn seq_cell(seq: crate::types::Seq) -> Cell {
    Cell::Integer(i64::try_from(seq.0).expect("seqs are safe integers"))
}

/// A document's scope as its `scope_kind` and `owner_id` columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScopeColumns {
    pub scope_kind: &'static str,
    pub owner_id: i64,
}

/// Parses a stored JSON column.
///
/// Rust-only: serde_json refuses text nested more than 128 levels deep, where `JSON.parse` reads any depth. Such text
/// is parsed again without that limit, on a stack that grows as it nests; a value nested more than
/// `pi_js::depth::MAX_DEPTH` levels deep is then refused with `pi_js::StackOverflow` ("Maximum call stack size
/// exceeded") and dropped without recursion, as every use of it upstream (`copyJson`, `JSON.stringify`) throws.
pub fn parse_json<T: DeserializeOwned>(value: &str) -> Result<T, serde_json::Error> {
    match serde_json::from_str(value) {
        Err(error) if error.to_string().starts_with("recursion limit exceeded") => {
            parse_deep_json(value)
        }
        parsed => parsed,
    }
}

/// [`parse_json`] of text nested more than 128 levels deep.
fn parse_deep_json<T: DeserializeOwned>(value: &str) -> Result<T, serde_json::Error> {
    let mut deserializer = serde_json::Deserializer::from_str(value);
    deserializer.disable_recursion_limit();
    let parsed =
        serde_json::Value::deserialize(serde_stacker::Deserializer::new(&mut deserializer))?;
    deserializer.end()?;
    if let Err(overflow) = pi_js::depth::check_depth(&parsed) {
        pi_js::drop_deep(parsed);
        return Err(serde::de::Error::custom(overflow));
    }
    T::deserialize(serde_stacker::Deserializer::new(parsed))
}

/// Encodes a value as a stored JSON column.
pub fn encode_json<T: Serialize + ?Sized>(value: &T) -> String {
    pi_js::to_string(value).expect("records and document values serialize as JSON")
}

/// A document scope's columns.
pub fn scope_columns(scope: &DocumentScope) -> ScopeColumns {
    match scope {
        DocumentScope::Session => ScopeColumns {
            scope_kind: "session",
            owner_id: 0,
        },
        DocumentScope::Conversation { conversation_id } => ScopeColumns {
            scope_kind: "conversation",
            owner_id: id_integer(*conversation_id),
        },
        DocumentScope::Task { task_id } => ScopeColumns {
            scope_kind: "task",
            owner_id: id_integer(*task_id),
        },
    }
}

/// What a document address, creation or record has of an address: its kind, scope and key.
pub trait AddressFields {
    fn kind(&self) -> &str;
    fn scope(&self) -> &DocumentScope;
    fn key(&self) -> Option<&str>;
}

impl AddressFields for DocumentAddress {
    fn kind(&self) -> &str {
        &self.kind
    }
    fn scope(&self) -> &DocumentScope {
        &self.scope
    }
    fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

impl AddressFields for DocumentCreate {
    fn kind(&self) -> &str {
        &self.kind
    }
    fn scope(&self) -> &DocumentScope {
        &self.scope
    }
    fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

impl AddressFields for DocumentRecord {
    fn kind(&self) -> &str {
        &self.kind
    }
    fn scope(&self) -> &DocumentScope {
        &self.scope
    }
    fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }
}

/// A document address's columns, as `documents` stores and indexes them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressParts {
    pub kind: String,
    pub scope_kind: &'static str,
    pub owner_id: i64,
    pub family: i64,
    pub key_value: String,
}

/// A document address's columns, as `documents` stores and indexes them.
pub fn address_parts(address: &(impl AddressFields + ?Sized)) -> AddressParts {
    let scope = scope_columns(address.scope());
    AddressParts {
        kind: address.kind().to_owned(),
        scope_kind: scope.scope_kind,
        owner_id: scope.owner_id,
        family: if address.key().is_none() { 0 } else { 1 },
        key_value: address.key().unwrap_or("").to_owned(),
    }
}

/// One string per document address, from its stored columns.
pub fn address_columns_key(
    kind: &str,
    scope_kind: &str,
    owner_id: i64,
    family: i64,
    key_value: &str,
) -> String {
    encode_json(&(kind, scope_kind, owner_id, family, key_value))
}

/// One string per document address.
pub fn address_key(address: &(impl AddressFields + ?Sized)) -> String {
    let parts = address_parts(address);
    address_columns_key(
        &parts.kind,
        parts.scope_kind,
        parts.owner_id,
        parts.family,
        &parts.key_value,
    )
}

/// Whether a document keeps only its current state: its revisions go at each new base and at retirement.
pub fn is_current_only(record: &DocumentRecord) -> bool {
    !matches!(record.scope, DocumentScope::Conversation { .. })
        || record.history == Some(DocumentHistory::Latest)
}

/// A document record's `documents` row: id, kind, family, key, scope, owner, created and retired seqs, record.
pub fn document_row(record: &DocumentRecord) -> Vec<Cell> {
    let parts = address_parts(record);
    vec![
        id_cell(record.id),
        Cell::Text(parts.kind),
        Cell::Integer(parts.family),
        Cell::Text(parts.key_value),
        Cell::Text(parts.scope_kind.to_owned()),
        Cell::Integer(parts.owner_id),
        seq_cell(record.created_at),
        record.retired_at.map_or(Cell::Null, seq_cell),
        Cell::Text(encode_json(record)),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ConversationId, DocumentId, Seq};

    #[test]
    fn keys_addresses_by_their_columns() {
        let address = DocumentAddress {
            kind: "pi.cache".to_owned(),
            scope: DocumentScope::Conversation {
                conversation_id: ConversationId(7),
            },
            key: Some("c12".to_owned()),
        };
        assert_eq!(
            address_key(&address),
            r#"["pi.cache","conversation",7,1,"c12"]"#
        );
    }

    #[test]
    fn writes_a_document_row() {
        let record = DocumentRecord {
            id: DocumentId(5),
            kind: "pi.live".to_owned(),
            key: None,
            scope: DocumentScope::Session,
            history: None,
            fork: None,
            created_at: Seq(1),
            retired_at: None,
        };
        assert_eq!(
            document_row(&record),
            vec![
                Cell::Integer(5),
                Cell::Text("pi.live".to_owned()),
                Cell::Integer(0),
                Cell::Text(String::new()),
                Cell::Text("session".to_owned()),
                Cell::Integer(0),
                Cell::Integer(1),
                Cell::Null,
                Cell::Text(
                    r#"{"id":5,"kind":"pi.live","scope":{"kind":"session"},"createdAt":1}"#
                        .to_owned()
                ),
            ]
        );
    }
}
