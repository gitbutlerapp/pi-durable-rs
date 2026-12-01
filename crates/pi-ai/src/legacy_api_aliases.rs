//! Port of packages/ai/src/legacy-api-aliases.ts at upstream 0b251093e.
//!
//! Partial port (tasks.toml): the aliases of every API, as data. Upstream binds each deprecated export, such as
//! `streamAnthropic`, to the `stream` or `streamSimple` function of an API's lazy module. Here an alias names the API
//! and the function; whoever calls one looks the API up in the API registry (task ai-models-src) and calls that
//! function. That reference is plain, with no lazy loading, and works the same for the APIs ported in phase 7, which
//! exist only as names until then.
//!
//! Not ported: the `*.lazy.ts` imports and the `StreamFunction` casts: JavaScript lazy-loading shims and
//! TypeScript types.

/// Which function of an API's streams an alias stands for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LegacyStreamFunction {
    /// The API's `stream`, with the API's own options.
    Stream,
    /// The API's `streamSimple`, with `SimpleStreamOptions`.
    StreamSimple,
}

/// A deprecated top-level stream export of pi-ai.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LegacyApiAlias {
    /// The export's name upstream, such as `streamAnthropic`.
    pub name: &'static str,
    /// The API whose function it is, such as `anthropic-messages`.
    pub api: &'static str,
    pub function: LegacyStreamFunction,
}

/// Every alias, in upstream's order.
pub const LEGACY_API_ALIASES: [LegacyApiAlias; 16] = [
    // Deprecated upstream. Use `stream` from `@earendil-works/pi-ai/api/anthropic-messages` or `anthropicMessagesApi().stream`.
    LegacyApiAlias {
        name: "streamAnthropic",
        api: "anthropic-messages",
        function: LegacyStreamFunction::Stream,
    },
    // Deprecated upstream. Use `streamSimple` from `@earendil-works/pi-ai/api/anthropic-messages` or `anthropicMessagesApi().streamSimple`.
    LegacyApiAlias {
        name: "streamSimpleAnthropic",
        api: "anthropic-messages",
        function: LegacyStreamFunction::StreamSimple,
    },
    // Deprecated upstream. Use `stream` from `@earendil-works/pi-ai/api/azure-openai-responses` or `azureOpenAIResponsesApi().stream`.
    LegacyApiAlias {
        name: "streamAzureOpenAIResponses",
        api: "azure-openai-responses",
        function: LegacyStreamFunction::Stream,
    },
    // Deprecated upstream. Use `streamSimple` from `@earendil-works/pi-ai/api/azure-openai-responses` or `azureOpenAIResponsesApi().streamSimple`.
    LegacyApiAlias {
        name: "streamSimpleAzureOpenAIResponses",
        api: "azure-openai-responses",
        function: LegacyStreamFunction::StreamSimple,
    },
    // Deprecated upstream. Use `stream` from `@earendil-works/pi-ai/api/google-generative-ai` or `googleGenerativeAIApi().stream`.
    LegacyApiAlias {
        name: "streamGoogle",
        api: "google-generative-ai",
        function: LegacyStreamFunction::Stream,
    },
    // Deprecated upstream. Use `streamSimple` from `@earendil-works/pi-ai/api/google-generative-ai` or `googleGenerativeAIApi().streamSimple`.
    LegacyApiAlias {
        name: "streamSimpleGoogle",
        api: "google-generative-ai",
        function: LegacyStreamFunction::StreamSimple,
    },
    // Deprecated upstream. Use `stream` from `@earendil-works/pi-ai/api/google-vertex` or `googleVertexApi().stream`.
    LegacyApiAlias {
        name: "streamGoogleVertex",
        api: "google-vertex",
        function: LegacyStreamFunction::Stream,
    },
    // Deprecated upstream. Use `streamSimple` from `@earendil-works/pi-ai/api/google-vertex` or `googleVertexApi().streamSimple`.
    LegacyApiAlias {
        name: "streamSimpleGoogleVertex",
        api: "google-vertex",
        function: LegacyStreamFunction::StreamSimple,
    },
    // Deprecated upstream. Use `stream` from `@earendil-works/pi-ai/api/mistral-conversations` or `mistralConversationsApi().stream`.
    LegacyApiAlias {
        name: "streamMistral",
        api: "mistral-conversations",
        function: LegacyStreamFunction::Stream,
    },
    // Deprecated upstream. Use `streamSimple` from `@earendil-works/pi-ai/api/mistral-conversations` or `mistralConversationsApi().streamSimple`.
    LegacyApiAlias {
        name: "streamSimpleMistral",
        api: "mistral-conversations",
        function: LegacyStreamFunction::StreamSimple,
    },
    // Deprecated upstream. Use `stream` from `@earendil-works/pi-ai/api/openai-codex-responses` or `openAICodexResponsesApi().stream`.
    LegacyApiAlias {
        name: "streamOpenAICodexResponses",
        api: "openai-codex-responses",
        function: LegacyStreamFunction::Stream,
    },
    // Deprecated upstream. Use `streamSimple` from `@earendil-works/pi-ai/api/openai-codex-responses` or `openAICodexResponsesApi().streamSimple`.
    LegacyApiAlias {
        name: "streamSimpleOpenAICodexResponses",
        api: "openai-codex-responses",
        function: LegacyStreamFunction::StreamSimple,
    },
    // Deprecated upstream. Use `stream` from `@earendil-works/pi-ai/api/openai-completions` or `openAICompletionsApi().stream`.
    LegacyApiAlias {
        name: "streamOpenAICompletions",
        api: "openai-completions",
        function: LegacyStreamFunction::Stream,
    },
    // Deprecated upstream. Use `streamSimple` from `@earendil-works/pi-ai/api/openai-completions` or `openAICompletionsApi().streamSimple`.
    LegacyApiAlias {
        name: "streamSimpleOpenAICompletions",
        api: "openai-completions",
        function: LegacyStreamFunction::StreamSimple,
    },
    // Deprecated upstream. Use `stream` from `@earendil-works/pi-ai/api/openai-responses` or `openAIResponsesApi().stream`.
    LegacyApiAlias {
        name: "streamOpenAIResponses",
        api: "openai-responses",
        function: LegacyStreamFunction::Stream,
    },
    // Deprecated upstream. Use `streamSimple` from `@earendil-works/pi-ai/api/openai-responses` or `openAIResponsesApi().streamSimple`.
    LegacyApiAlias {
        name: "streamSimpleOpenAIResponses",
        api: "openai-responses",
        function: LegacyStreamFunction::StreamSimple,
    },
];

/// The alias with this export name.
pub fn legacy_api_alias(name: &str) -> Option<&'static LegacyApiAlias> {
    LEGACY_API_ALIASES.iter().find(|alias| alias.name == name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_each_api_function_once() {
        let alias = legacy_api_alias("streamSimpleOpenAICodexResponses").unwrap();
        assert_eq!(alias.api, "openai-codex-responses");
        assert_eq!(alias.function, LegacyStreamFunction::StreamSimple);
        assert_eq!(
            legacy_api_alias("streamGoogle").unwrap().api,
            "google-generative-ai"
        );
        let mut seen = std::collections::HashSet::new();
        assert!(
            LEGACY_API_ALIASES
                .iter()
                .all(|alias| seen.insert((alias.api, alias.function)))
        );
        assert!(
            LEGACY_API_ALIASES
                .iter()
                .all(|alias| crate::types::KNOWN_APIS.contains(&alias.api))
        );
    }
}
