//! Port of packages/durable/src/harness/provider.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - Upstream's `providerSessionsByRuntime` (a WeakMap from a task runtime to its Harness's provider session IDs) is
//!   the scheduler's `TaskScheduler.provider_session_ids`, which `ensure_provider_session_id` gets passed.

use std::collections::HashSet;
use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

use chord::context::Context;
use chord::delta::Json;
use chord::watch::PlainError;
use futures::FutureExt;
use parking_lot::Mutex;
use pi_ai::utils::uuid::uuidv7;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::documents::define_doc;
use crate::types::{
    CommonDocDefinition, ConversationDocToken, DocArgs, DocDefinition, DocumentFork,
    DocumentHistory, DocumentSemantics, TaskRuntime,
};

/// Stable provider-facing identity of one conversation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderState {
    pub session_id: String,
}

/// Built-in provider state (`pi.provider`, v1); every fork starts with a fresh identity instead of copying its parent.
pub static PROVIDER_DOC: LazyLock<ConversationDocToken<ProviderState>> = LazyLock::new(|| {
    define_doc(DocDefinition {
        common: CommonDocDefinition {
            kind: "pi.provider".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(true)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(|| {
            let session_id = uuidv7(None).map_err(AbortReason::error)?;
            Ok(Json::from(serde_json::json!({ "sessionId": session_id })))
        }),
        _value: PhantomData,
    })
    .expect("pi.provider is a valid document definition")
});

/// Return and record the persisted provider identity without writing in the normal path. A legacy conversation
/// without `pi.provider` gets one migration commit whose `tx.doc()` runs `initial()` before the provider request
/// starts. `sessions` is the runtime's Harness's provider session IDs.
pub async fn ensure_provider_session_id<I, S, R, H>(
    runtime: &dyn TaskRuntime<I, S, R, H>,
    sessions: &Mutex<HashSet<String>>,
    context: &Context,
) -> Result<String, AbortReason>
where
    I: Send + 'static,
    S: Send + 'static,
    R: Send + 'static,
{
    let conversation_id = runtime.conversation_id();
    let existing = runtime
        .snapshot(
            &PROVIDER_DOC.erased(),
            DocArgs::owned(conversation_id),
            context,
        )
        .await?;
    let mut session_id = existing
        .as_ref()
        .and_then(|value| value.get("sessionId"))
        .and_then(|value| value.as_str())
        .map(str::to_owned);
    if session_id.is_none() {
        let found = Arc::new(Mutex::new(None::<String>));
        let write = found.clone();
        runtime
            .commit(
                Box::new(move |tx, _task| {
                    async move {
                        let doc = tx
                            .doc(
                                &PROVIDER_DOC.erased(),
                                DocArgs::owned(conversation_id),
                                None,
                            )
                            .await?;
                        *write.lock() = doc
                            .get("sessionId")
                            .map_err(AbortReason::error)?
                            .and_then(|value| value.as_str().map(str::to_owned));
                        Ok(None)
                    }
                    .boxed()
                }),
                context,
                None,
            )
            .await?;
        session_id = found.lock().take();
    }
    let Some(session_id) = session_id else {
        return Err(AbortReason::error(PlainError {
            message: format!("Conversation {conversation_id} has no provider session ID"),
        }));
    };
    sessions.lock().insert(session_id.clone());
    Ok(session_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_doc_starts_with_a_fresh_uuidv7() {
        let definition = &PROVIDER_DOC.definition;
        assert_eq!(definition.kind, "pi.provider");
        assert_eq!(definition.version, 1);
        let first = definition.initial(None).unwrap();
        let second = definition.initial(None).unwrap();
        let first = first.get("sessionId").and_then(|v| v.as_str()).unwrap();
        let second = second.get("sessionId").and_then(|v| v.as_str()).unwrap();
        assert_eq!(first.len(), 36);
        assert_eq!(&first[14..15], "7");
        assert_ne!(first, second);
    }
}
