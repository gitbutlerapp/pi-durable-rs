//! Port of packages/durable/src/harness/usage.ts at upstream 0b251093e.
//!
//! Deviations from upstream:
//! - `addUsage(total: Draft<Usage> | Usage, ...)` is two functions: [`add_usage`] on a draft and [`add_usage_value`]
//!   on a plain value.
//! - The `Object.hasOwn` and `Object.defineProperty` guards against prototype keys (`toString`, `__proto__`) have no
//!   Rust meaning: maps hold only their own keys.

use std::marker::PhantomData;
use std::sync::{Arc, LazyLock};

use chord::delta::{Draft, Json};
use indexmap::IndexMap;
use pi_ai::types::Usage;
use pi_js::AbortReason;
use serde::{Deserialize, Serialize};

use crate::documents::define_doc;
use crate::types::{
    CommonDocDefinition, ConversationDocToken, ConversationId, DocArgs, DocDefinition,
    DocumentFork, DocumentHistory, DocumentSemantics, Tx,
};

/// Ledger of one conversation's own spend: its entries, and compaction summarization attempts, which have none.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageState {
    /// Assistant entries and summarization attempts, keyed `provider/modelId`.
    pub models: IndexMap<String, Usage>,
    /// Tool results, keyed by tool name; their usage has no model identity.
    pub tools: IndexMap<String, Usage>,
}

/// `pi.usage`, v1: conversation scope, history `latest`, fork `initial`, checkpointed on every change.
pub static USAGE_DOC: LazyLock<ConversationDocToken<UsageState>> = LazyLock::new(|| {
    define_doc(DocDefinition {
        common: CommonDocDefinition {
            kind: "pi.usage".to_owned(),
            version: 1,
            migrate: None,
            checkpoint_when: Arc::new(|_, _, _| Ok(true)),
        },
        semantics: DocumentSemantics::Conversation {
            history: DocumentHistory::Latest,
            fork: DocumentFork::Initial,
        },
        initial: Arc::new(|| Ok(Json::from(serde_json::json!({ "models": {}, "tools": {} })))),
        _value: PhantomData,
    })
    .expect("pi.usage is a valid document definition")
});

/// A bucket of `UsageState` (`keyof UsageState`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum UsageBucket {
    Models,
    Tools,
}

impl UsageBucket {
    /// The bucket's key in `UsageState`.
    pub fn key(self) -> &'static str {
        match self {
            Self::Models => "models",
            Self::Tools => "tools",
        }
    }
}

/// Add `usage` to one bucket of the conversation's `pi.usage`, in the commit that records the response.
pub async fn record_usage(
    tx: &dyn Tx,
    conversation_id: ConversationId,
    bucket: UsageBucket,
    key: &str,
    usage: &Usage,
) -> Result<(), AbortReason> {
    let doc = tx
        .doc(&USAGE_DOC.erased(), DocArgs::owned(conversation_id), None)
        .await?;
    let totals = doc.at(bucket.key()).map_err(AbortReason::error)?;
    match totals.get(key).map_err(AbortReason::error)? {
        // Providers may leave optional counters `undefined`; drafts take strict JSON, which serde's skips give. The
        // copy keeps the key order of the provider's object (`Usage::key_order`), as `copyJson` does.
        None => totals
            .set(key, usage_json(usage))
            .map_err(AbortReason::error),
        Some(_) => add_usage(&totals.at(key).map_err(AbortReason::error)?, usage),
    }
}

fn usage_json(usage: &Usage) -> Json {
    Json::from(serde_json::to_value(usage).expect("a usage serializes"))
}

/// `draft[key] += delta`; an optional counter that is missing counts as 0.
fn add_number(draft: &Draft, key: &str, delta: f64) -> Result<(), AbortReason> {
    let current = draft
        .get(key)
        .map_err(AbortReason::error)?
        .and_then(|value| value.as_f64())
        .unwrap_or(0.0);
    draft
        .set(key, Json::from(current + delta))
        .map_err(AbortReason::error)
}

/// Add every counter of `usage` to the draft `total`; optional counters are added once either side reports them.
pub fn add_usage(total: &Draft, usage: &Usage) -> Result<(), AbortReason> {
    add_number(total, "input", usage.input)?;
    add_number(total, "output", usage.output)?;
    add_number(total, "cacheRead", usage.cache_read)?;
    add_number(total, "cacheWrite", usage.cache_write)?;
    add_number(total, "totalTokens", usage.total_tokens)?;
    if let Some(value) = usage.cache_write_1h {
        add_number(total, "cacheWrite1h", value)?;
    }
    if let Some(value) = usage.reasoning {
        add_number(total, "reasoning", value)?;
    }
    if let Some(value) = usage.image_output {
        add_number(total, "imageOutput", value)?;
    }
    let cost = total.at("cost").map_err(AbortReason::error)?;
    add_number(&cost, "input", usage.cost.input)?;
    add_number(&cost, "output", usage.cost.output)?;
    add_number(&cost, "cacheRead", usage.cost.cache_read)?;
    add_number(&cost, "cacheWrite", usage.cost.cache_write)?;
    add_number(&cost, "total", usage.cost.total)
}

/// Add every counter of `usage` to `total`, a plain value (`addUsage(total: Usage, ...)`).
pub fn add_usage_value(total: &mut Usage, usage: &Usage) {
    total.input += usage.input;
    total.output += usage.output;
    total.cache_read += usage.cache_read;
    total.cache_write += usage.cache_write;
    total.total_tokens += usage.total_tokens;
    if let Some(value) = usage.cache_write_1h {
        total.cache_write_1h = Some(total.cache_write_1h.unwrap_or(0.0) + value);
    }
    if let Some(value) = usage.reasoning {
        total.reasoning = Some(total.reasoning.unwrap_or(0.0) + value);
    }
    if let Some(value) = usage.image_output {
        total.image_output = Some(total.image_output.unwrap_or(0.0) + value);
    }
    total.cost.input += usage.cost.input;
    total.cost.output += usage.cost.output;
    total.cost.cache_read += usage.cost.cache_read;
    total.cost.cache_write += usage.cost.cache_write;
    total.cost.total += usage.cost.total;
}

/// Add every bucket of `state` into `sum`.
pub fn add_usage_state(sum: &mut UsageState, state: &UsageState) {
    for (sum_bucket, bucket) in [
        (&mut sum.models, &state.models),
        (&mut sum.tools, &state.tools),
    ] {
        for (key, usage) in bucket {
            match sum_bucket.get_mut(key) {
                Some(total) => add_usage_value(total, usage),
                None => {
                    sum_bucket.insert(key.clone(), usage.clone());
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use pi_ai::types::{UsageCost, UsageKeyOrder};

    use super::*;

    fn usage(input: f64, reasoning: Option<f64>) -> Usage {
        Usage {
            input,
            output: 2.0,
            cache_read: 0.0,
            cache_write: 0.0,
            cache_write_1h: None,
            reasoning,
            image_output: None,
            total_tokens: input + 2.0,
            cost: UsageCost {
                input: 0.5,
                output: 0.25,
                cache_read: 0.0,
                cache_write: 0.0,
                total: 0.75,
                total_from_provider: None,
            },
            key_order: UsageKeyOrder::default(),
        }
    }

    /// The keys of the usage `record_usage` stores first for `p/m`.
    async fn first_usage_keys(usage: Usage) -> Vec<String> {
        use futures::FutureExt;

        use crate::harness::inbox::tests::{commit, session_with_root};
        use crate::types::ROOT_CONVERSATION_ID;

        let session = session_with_root().await;
        let value = commit(&session, move |tx| {
            async move {
                record_usage(tx, ROOT_CONVERSATION_ID, UsageBucket::Models, "p/m", &usage).await?;
                let doc = tx
                    .doc(
                        &USAGE_DOC.erased(),
                        DocArgs::owned(ROOT_CONVERSATION_ID),
                        None,
                    )
                    .await?;
                Ok(doc.value().map_err(AbortReason::error)?.to_value())
            }
            .boxed()
        })
        .await
        .unwrap();
        value["models"]["p/m"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn record_usage_keeps_the_key_order_of_the_providers_object() {
        // Anthropic assigns `cacheWrite1h` and `reasoning` to an object that already has `totalTokens` and `cost`.
        let mut anthropic = usage(1.0, Some(3.0));
        anthropic.cache_write_1h = Some(0.0);
        assert_eq!(
            first_usage_keys(anthropic).await,
            [
                "input",
                "output",
                "cacheRead",
                "cacheWrite",
                "totalTokens",
                "cost",
                "cacheWrite1h",
                "reasoning"
            ]
        );
        // OpenAI Codex builds the object with `reasoning` before `totalTokens`.
        let mut codex = usage(1.0, Some(3.0));
        codex.key_order = UsageKeyOrder::splits_before_total();
        assert_eq!(
            first_usage_keys(codex).await,
            [
                "input",
                "output",
                "cacheRead",
                "cacheWrite",
                "reasoning",
                "totalTokens",
                "cost"
            ]
        );
    }

    #[test]
    fn add_usage_value_adds_optional_counters_once_reported() {
        let mut total = usage(1.0, None);
        add_usage_value(&mut total, &usage(3.0, Some(4.0)));
        assert_eq!(total.input, 4.0);
        assert_eq!(total.total_tokens, 8.0);
        assert_eq!(total.reasoning, Some(4.0));
        assert_eq!(total.cache_write_1h, None);
        assert_eq!(total.cost.total, 1.5);
    }

    #[test]
    fn add_usage_state_sums_buckets_and_copies_new_keys() {
        let mut sum = UsageState::default();
        sum.models.insert("a/m".to_owned(), usage(1.0, None));
        let mut state = UsageState::default();
        state.models.insert("a/m".to_owned(), usage(2.0, None));
        state.tools.insert("__proto__".to_owned(), usage(5.0, None));
        add_usage_state(&mut sum, &state);
        assert_eq!(sum.models["a/m"].input, 3.0);
        assert_eq!(sum.tools["__proto__"], usage(5.0, None));
    }

    #[test]
    fn usage_doc_is_pi_usage_v1() {
        let definition = &USAGE_DOC.definition;
        assert_eq!(definition.kind, "pi.usage");
        assert_eq!(definition.version, 1);
        assert_eq!(
            definition.initial(None).unwrap().to_value(),
            serde_json::json!({ "models": {}, "tools": {} })
        );
    }

    #[tokio::test]
    async fn record_usage_copies_the_first_usage_and_adds_later_ones() {
        use futures::FutureExt;

        use crate::harness::inbox::tests::{commit, session_with_root};
        use crate::types::ROOT_CONVERSATION_ID;

        let session = session_with_root().await;
        let value = commit(&session, |tx| {
            async move {
                record_usage(
                    tx,
                    ROOT_CONVERSATION_ID,
                    UsageBucket::Models,
                    "p/m",
                    &usage(1.0, None),
                )
                .await?;
                let mut second = usage(2.0, Some(3.0));
                second.cache_write_1h = Some(4.0);
                record_usage(
                    tx,
                    ROOT_CONVERSATION_ID,
                    UsageBucket::Models,
                    "p/m",
                    &second,
                )
                .await?;
                record_usage(
                    tx,
                    ROOT_CONVERSATION_ID,
                    UsageBucket::Tools,
                    "read",
                    &usage(5.0, None),
                )
                .await?;
                let doc = tx
                    .doc(
                        &USAGE_DOC.erased(),
                        DocArgs::owned(ROOT_CONVERSATION_ID),
                        None,
                    )
                    .await?;
                Ok(doc.value().map_err(AbortReason::error)?.to_value())
            }
            .boxed()
        })
        .await
        .unwrap();
        let model = &value["models"]["p/m"];
        assert_eq!(model["input"].as_f64(), Some(3.0));
        assert_eq!(model["reasoning"].as_f64(), Some(3.0));
        assert_eq!(model["cacheWrite1h"].as_f64(), Some(4.0));
        assert_eq!(model["cost"]["total"].as_f64(), Some(1.5));
        // Counters a total lacked are appended after its other keys, as JavaScript assigns them.
        let keys: Vec<&str> = model
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            [
                "input",
                "output",
                "cacheRead",
                "cacheWrite",
                "totalTokens",
                "cost",
                "cacheWrite1h",
                "reasoning"
            ]
        );
        assert_eq!(value["tools"]["read"]["input"].as_f64(), Some(5.0));
        assert!(value["tools"]["read"].get("reasoning").is_none());
    }
}
