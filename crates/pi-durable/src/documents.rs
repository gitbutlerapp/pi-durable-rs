//! Port of packages/durable/src/documents.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `defineDoc` and `defineDocFamily` have one form each: the overloads differ only in the TypeScript type of the
//!   token they return, and Rust's token types are aliases of one type (see `types.rs`). They return the `TypeError`
//!   instead of throwing it.
//! - `resolveAddress` takes the owner and key as [`DocArgs`] instead of the overload's positional arguments, so
//!   `nextArgument` counts the arguments the address used. A missing key of a family fails with the `TypeError` that
//!   JavaScript's `undefined.toWellFormed()` throws. Rust strings are always well formed, so `toWellFormed` keeps the
//!   key as it is.
//! - `materializeDocumentValue` does not copy what `migrate` returns: a [`Json`] value is immutable. It checks that the
//!   value is strict JSON, as `copyJson` does ([`check_strict_json`]), which a [`Json`] breaks only with a non-finite
//!   number.
//! - Errors are [`DocumentError`]: upstream's `TypeError`, its plain `Error` for versions, and what `migrate` threw.

use std::marker::PhantomData;
use std::sync::Arc;

use chord::delta::{Json, Op};
use chord::json::{JsonValue, TypeError};
use pi_js::AbortReason;

use crate::ids::{Identity, check_identity, id_from_number};
use crate::types::{
    CheckpointInfo, CheckpointWhen, DocArgs, DocDefinition, DocFamilyDefinition, DocFamilyToken,
    DocMigrate, DocToken, DocumentAddress, DocumentCreate, DocumentFork, DocumentHistory,
    DocumentId, DocumentRecord, DocumentScope, DocumentSemantics, JsonObject, StoredDocument,
};

/// What typed document access refuses.
#[derive(Debug, Clone, thiserror::Error)]
pub enum DocumentError {
    /// Upstream's `TypeError`: an invalid definition, address, or a token that disagrees with the stored record.
    #[error(transparent)]
    Type(#[from] TypeError),
    /// Upstream's plain `Error`: a stored version the definition cannot use.
    #[error("{0}")]
    Version(String),
    /// What the definition's `migrate` threw.
    #[error("{0}")]
    Migrate(AbortReason),
}

/// Define a singleton document: Session-scoped, a latest-only or rewindable conversation document, or task-scoped,
/// by `definition.semantics`.
pub fn define_doc<T>(definition: DocDefinition<T>) -> Result<DocToken<T>, TypeError> {
    let initial = definition.initial;
    let any = AnyDocDefinition {
        semantics: definition.semantics,
        kind: definition.common.kind,
        version: definition.common.version,
        family: false,
        initial: Arc::new(move |_seed| initial()),
        migrate: definition.common.migrate,
        checkpoint_when: definition.common.checkpoint_when,
    };
    validate_definition(&any)?;
    Ok(DocToken {
        definition: Arc::new(any),
        _value: PhantomData,
    })
}

/// Define a document family: Session-scoped, a latest-only or rewindable conversation family, or task-scoped, by
/// `definition.semantics`.
pub fn define_doc_family<T, I>(
    definition: DocFamilyDefinition<T, I>,
) -> Result<DocFamilyToken<T, I>, TypeError> {
    let initial = definition.initial;
    let any = AnyDocDefinition {
        semantics: definition.semantics,
        kind: definition.common.kind,
        version: definition.common.version,
        family: true,
        initial: Arc::new(move |seed| initial(seed.unwrap_or(&JsonValue::Null))),
        migrate: definition.common.migrate,
        checkpoint_when: definition.common.checkpoint_when,
    };
    validate_definition(&any)?;
    Ok(DocFamilyToken {
        definition: Arc::new(any),
        _value: PhantomData,
    })
}

/// `initial(seed?)` of an erased definition: a family's seed, nothing for a singleton.
pub type AnyDocInitial =
    Arc<dyn Fn(Option<&JsonValue>) -> Result<JsonObject, AbortReason> + Send + Sync>;

/// Erased definition shape used by the Session after overload resolution.
#[derive(Clone)]
pub struct AnyDocDefinition {
    pub semantics: DocumentSemantics,
    pub kind: String,
    pub version: u32,
    pub family: bool,
    pub initial: AnyDocInitial,
    pub migrate: Option<DocMigrate>,
    pub checkpoint_when: CheckpointWhen,
}

impl AnyDocDefinition {
    /// `definition.initial(seed)`.
    pub fn initial(&self, seed: Option<&JsonValue>) -> Result<JsonObject, AbortReason> {
        (self.initial)(seed)
    }

    /// `definition.checkpointWhen(value, ops, info)`.
    pub fn checkpoint_when(
        &self,
        value: &JsonObject,
        ops: &[Op],
        info: CheckpointInfo,
    ) -> Result<bool, AbortReason> {
        (self.checkpoint_when)(value, ops, info)
    }
}

/// Erased singleton or family token.
#[derive(Clone)]
pub struct AnyDocToken {
    pub definition: Arc<AnyDocDefinition>,
}

fn validate_definition(definition: &AnyDocDefinition) -> Result<(), TypeError> {
    check_identity(Identity::DocumentKind, &definition.kind)?;
    if definition.version < 1 {
        return Err(TypeError {
            message: format!(
                "Document {} version must be a positive integer",
                definition.kind
            ),
        });
    }
    Ok(())
}

/// Logical address plus its string identity for maps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAddress {
    pub address: DocumentAddress,
    pub id: String,
    pub next_argument: usize,
}

/// Resolve an overloaded call's owner and key; `next_argument` is the number of arguments the address used.
pub fn resolve_address(
    definition: &AnyDocDefinition,
    args: &DocArgs,
) -> Result<ResolvedAddress, TypeError> {
    let mut index = 0;
    let scope = match definition.semantics {
        DocumentSemantics::Session => DocumentScope::Session,
        DocumentSemantics::Conversation { .. } => {
            index += 1;
            DocumentScope::Conversation {
                conversation_id: owner_id(args.owner, definition)?,
            }
        }
        DocumentSemantics::Task => {
            index += 1;
            DocumentScope::Task {
                task_id: owner_id(args.owner, definition)?,
            }
        }
    };
    // A key comes from data (a name, a slice of text). JavaScript makes its lone surrogates U+FFFD as Chord's store
    // does; a Rust string has none.
    let key = if definition.family {
        index += 1;
        let key = args.key.clone().ok_or_else(|| TypeError {
            message: "Cannot read properties of undefined (reading 'toWellFormed')".to_owned(),
        })?;
        check_identity(Identity::DocumentKey, &key)?;
        Some(key)
    } else {
        None
    };
    let address = DocumentAddress {
        kind: definition.kind.clone(),
        scope,
        key,
    };
    let id = address_id(&address);
    Ok(ResolvedAddress {
        address,
        id,
        next_argument: index,
    })
}

/// Largest integer JavaScript represents exactly, `Number.MAX_SAFE_INTEGER`.
const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;

fn owner_id<I: crate::types::Id>(
    value: Option<u64>,
    definition: &AnyDocDefinition,
) -> Result<I, TypeError> {
    match value {
        Some(value) if value <= MAX_SAFE_INTEGER => Ok(id_from_number(value)),
        _ => Err(TypeError {
            message: format!(
                "Document {} requires a {} ID",
                definition.kind,
                definition.semantics.scope()
            ),
        }),
    }
}

/// Stable string identity of one logical address.
pub fn address_id(address: &DocumentAddress) -> String {
    let owner = match address.scope {
        DocumentScope::Session => JsonValue::Null,
        DocumentScope::Conversation { conversation_id } => JsonValue::from(conversation_id.0),
        DocumentScope::Task { task_id } => JsonValue::from(task_id.0),
    };
    let key = address
        .key
        .as_ref()
        .map_or(JsonValue::Null, |key| JsonValue::String(key.clone()));
    pi_js::stringify(&JsonValue::Array(vec![
        JsonValue::String(address.kind.clone()),
        JsonValue::String(address.scope.kind().to_owned()),
        owner,
        key,
    ]))
}

/// Build the storage create record for a new incarnation at an address.
pub fn document_create(
    definition: &AnyDocDefinition,
    address: &DocumentAddress,
    id: DocumentId,
) -> DocumentCreate {
    let (history, fork) = match address.scope {
        DocumentScope::Session | DocumentScope::Task { .. } => (None, None),
        DocumentScope::Conversation { .. } => {
            (definition.semantics.history(), definition.semantics.fork())
        }
    };
    DocumentCreate {
        id,
        kind: address.kind.clone(),
        key: address.key.clone(),
        scope: address.scope,
        history,
        fork,
    }
}

/// The fields typed access checks, shared by `DocumentCreate` and `DocumentRecord`.
pub trait DocumentRecordLike {
    fn id(&self) -> DocumentId;
    fn kind(&self) -> &str;
    fn scope(&self) -> &DocumentScope;
    fn history(&self) -> Option<DocumentHistory>;
    fn fork(&self) -> Option<DocumentFork>;
}

macro_rules! record_like {
    ($type:ty) => {
        impl DocumentRecordLike for $type {
            fn id(&self) -> DocumentId {
                self.id
            }

            fn kind(&self) -> &str {
                &self.kind
            }

            fn scope(&self) -> &DocumentScope {
                &self.scope
            }

            fn history(&self) -> Option<DocumentHistory> {
                self.history
            }

            fn fork(&self) -> Option<DocumentFork> {
                self.fork
            }
        }
    };
}

record_like!(DocumentCreate);
record_like!(DocumentRecord);

/// Reject typed access whose token disagrees with the persisted scope, history, or fork semantics.
pub fn check_record_scope(
    definition: &AnyDocDefinition,
    record: &impl DocumentRecordLike,
) -> Result<(), TypeError> {
    let scope = record.scope();
    if scope.kind() != definition.semantics.scope()
        || (matches!(scope, DocumentScope::Conversation { .. })
            && (record.history() != definition.semantics.history()
                || record.fork() != definition.semantics.fork()))
    {
        return Err(TypeError {
            message: format!(
                "Document {} ({}) does not match the supplied definition semantics",
                record.id(),
                record.kind()
            ),
        });
    }
    Ok(())
}

/// Reject typed access to a stored version the supplied definition cannot use.
pub fn check_record_version(
    definition: &AnyDocDefinition,
    record: &impl DocumentRecordLike,
    version: u32,
) -> Result<(), DocumentError> {
    if version > definition.version {
        return Err(DocumentError::Version(format!(
            "Document {} ({}) has newer version {version} than {}",
            record.id(),
            record.kind(),
            definition.version
        )));
    }
    if version < definition.version && definition.migrate.is_none() {
        return Err(DocumentError::Version(format!(
            "Document {} ({}) requires migration from version {version}",
            record.id(),
            record.kind()
        )));
    }
    Ok(())
}

/// Validate and materialize a detached stored value for typed access.
pub fn materialize_document(
    definition: &AnyDocDefinition,
    stored: &StoredDocument,
) -> Result<JsonObject, DocumentError> {
    materialize_document_value(
        definition,
        &stored.record,
        stored.version,
        stored.value.clone(),
    )
}

/// Validate and materialize one detached value before its first persisted incarnation.
pub fn materialize_document_value(
    definition: &AnyDocDefinition,
    record: &impl DocumentRecordLike,
    version: u32,
    value: JsonObject,
) -> Result<JsonObject, DocumentError> {
    check_record_scope(definition, record)?;
    check_record_version(definition, record, version)?;
    if version == definition.version {
        return Ok(value);
    }
    let migrate = definition
        .migrate
        .as_ref()
        .expect("check_record_version requires migrate for an older version");
    let migrated = migrate(value, version).map_err(DocumentError::Migrate)?;
    check_strict_json(&migrated)?;
    Ok(migrated)
}

/// `copyJson(value)`'s check of a [`Json`]: nothing needs copying, as it is immutable, but it must be strict JSON, which
/// a [`Json`] breaks only with a non-finite number.
pub fn check_strict_json(value: &Json) -> Result<(), TypeError> {
    match value {
        Json::Number(number) if !number.is_finite() => Err(TypeError {
            message: "Value contains a non-finite number and is not strict JSON".to_owned(),
        }),
        Json::Array(items) => items.iter().try_for_each(check_strict_json),
        Json::Object(members) => members.values().try_for_each(check_strict_json),
        _ => Ok(()),
    }
}

/// An empty document value, `{}`.
pub fn empty_object() -> JsonObject {
    Json::object(Default::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{CommonDocDefinition, ConversationId, Seq, TaskId};
    use pretty_assertions::assert_eq;

    fn common(kind: &str, version: u32, migrate: Option<DocMigrate>) -> CommonDocDefinition {
        CommonDocDefinition {
            kind: kind.to_owned(),
            version,
            migrate,
            checkpoint_when: Arc::new(|_, _, _| Ok(false)),
        }
    }

    fn singleton(kind: &str, semantics: DocumentSemantics) -> DocToken<JsonObject> {
        define_doc(DocDefinition {
            common: common(kind, 1, None),
            semantics,
            initial: Arc::new(|| Ok(empty_object())),
            _value: PhantomData,
        })
        .unwrap()
    }

    #[test]
    fn rejects_invalid_definitions() {
        let error = define_doc::<JsonObject>(DocDefinition {
            common: common("x", 0, None),
            semantics: DocumentSemantics::Session,
            initial: Arc::new(|| Ok(empty_object())),
            _value: PhantomData,
        })
        .err()
        .unwrap();
        assert_eq!(
            error.message,
            "Document x version must be a positive integer"
        );
        let error = define_doc::<JsonObject>(DocDefinition {
            common: common("a\0", 1, None),
            semantics: DocumentSemantics::Session,
            initial: Arc::new(|| Ok(empty_object())),
            _value: PhantomData,
        })
        .err()
        .unwrap();
        assert_eq!(
            error.message,
            "Document kind \"a\\u0000\" contains a lone surrogate or NUL"
        );
    }

    #[test]
    fn resolves_addresses_by_scope() {
        let session = singleton("s", DocumentSemantics::Session);
        let resolved = resolve_address(&session.definition, &DocArgs::session()).unwrap();
        assert_eq!(resolved.id, r#"["s","session",null,null]"#);
        assert_eq!(resolved.next_argument, 0);

        let conversation = singleton(
            "c",
            DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
        );
        let resolved =
            resolve_address(&conversation.definition, &DocArgs::owned(ConversationId(3))).unwrap();
        assert_eq!(resolved.id, r#"["c","conversation",3,null]"#);
        assert_eq!(
            resolve_address(&conversation.definition, &DocArgs::session())
                .unwrap_err()
                .message,
            "Document c requires a conversation ID"
        );

        let family = define_doc_family::<JsonObject, JsonValue>(DocFamilyDefinition {
            common: common("f", 1, None),
            semantics: DocumentSemantics::Task,
            initial: Arc::new(|_| Ok(empty_object())),
            _value: PhantomData,
        })
        .unwrap();
        let resolved =
            resolve_address(&family.definition, &DocArgs::owned_key(TaskId(9), "k")).unwrap();
        assert_eq!(resolved.id, r#"["f","task",9,"k"]"#);
        assert_eq!(resolved.next_argument, 2);
        assert_eq!(
            resolve_address(&family.definition, &DocArgs::owned_key(TaskId(9), ""))
                .unwrap_err()
                .message,
            "Document key must not be empty"
        );
        let create = document_create(&family.definition, &resolved.address, DocumentId(4));
        assert_eq!(
            serde_json::to_value(&create).unwrap(),
            serde_json::json!({ "id": 4, "kind": "f", "key": "k", "scope": { "kind": "task", "taskId": 9 } })
        );
    }

    #[test]
    fn checks_records_and_migrates() {
        let semantics = DocumentSemantics::Conversation {
            history: DocumentHistory::Rewindable,
            fork: DocumentFork::AsOf,
        };
        let token = define_doc::<JsonObject>(DocDefinition {
            common: common(
                "m",
                2,
                Some(Arc::new(|_value, from| {
                    let mut members = chord::delta::JsonObject::new();
                    members.insert("from".to_owned(), Json::from(f64::from(from)));
                    Ok(Json::object(members))
                })),
            ),
            semantics,
            initial: Arc::new(|| Ok(empty_object())),
            _value: PhantomData,
        })
        .unwrap();
        let address = DocumentAddress {
            kind: "m".to_owned(),
            scope: DocumentScope::Conversation {
                conversation_id: ConversationId(1),
            },
            key: None,
        };
        let record = document_create(&token.definition, &address, DocumentId(5)).stamp(Seq(1));
        let migrated =
            materialize_document_value(&token.definition, &record, 1, empty_object()).unwrap();
        assert_eq!(migrated.to_value(), serde_json::json!({ "from": 1 }));
        let error =
            materialize_document_value(&token.definition, &record, 3, empty_object()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "Document 5 (m) has newer version 3 than 2"
        );

        let latest = singleton(
            "m",
            DocumentSemantics::Conversation {
                history: DocumentHistory::Latest,
                fork: DocumentFork::Initial,
            },
        );
        assert_eq!(
            check_record_scope(&latest.definition, &record)
                .unwrap_err()
                .message,
            "Document 5 (m) does not match the supplied definition semantics"
        );
        let unmigrated = singleton("m", semantics);
        let mut newer = record.clone();
        newer.kind = "m".to_owned();
        let stored = StoredDocument {
            record: newer,
            version: 1,
            value: empty_object(),
            deltas_since_base: 0,
        };
        // Version 1 equals the definition's version, so the value passes unchanged.
        assert_eq!(
            materialize_document(&unmigrated.definition, &stored).unwrap(),
            empty_object()
        );
    }
}
