//! The deprecated top-level stream exports of pi-ai, such as `streamAnthropic`, as data. An alias names the API and
//! the function; whoever calls one looks the API up in the API registry and calls that function.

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
    /// The export's name, such as `streamAnthropic`.
    pub name: &'static str,
    /// The API whose function it is, such as `anthropic-messages`.
    pub api: &'static str,
    pub function: LegacyStreamFunction,
}

/// Every alias.
pub const LEGACY_API_ALIASES: [LegacyApiAlias; 16] = [
    LegacyApiAlias {
        name: "streamAnthropic",
        api: "anthropic-messages",
        function: LegacyStreamFunction::Stream,
    },
    LegacyApiAlias {
        name: "streamSimpleAnthropic",
        api: "anthropic-messages",
        function: LegacyStreamFunction::StreamSimple,
    },
    LegacyApiAlias {
        name: "streamAzureOpenAIResponses",
        api: "azure-openai-responses",
        function: LegacyStreamFunction::Stream,
    },
    LegacyApiAlias {
        name: "streamSimpleAzureOpenAIResponses",
        api: "azure-openai-responses",
        function: LegacyStreamFunction::StreamSimple,
    },
    LegacyApiAlias {
        name: "streamGoogle",
        api: "google-generative-ai",
        function: LegacyStreamFunction::Stream,
    },
    LegacyApiAlias {
        name: "streamSimpleGoogle",
        api: "google-generative-ai",
        function: LegacyStreamFunction::StreamSimple,
    },
    LegacyApiAlias {
        name: "streamGoogleVertex",
        api: "google-vertex",
        function: LegacyStreamFunction::Stream,
    },
    LegacyApiAlias {
        name: "streamSimpleGoogleVertex",
        api: "google-vertex",
        function: LegacyStreamFunction::StreamSimple,
    },
    LegacyApiAlias {
        name: "streamMistral",
        api: "mistral-conversations",
        function: LegacyStreamFunction::Stream,
    },
    LegacyApiAlias {
        name: "streamSimpleMistral",
        api: "mistral-conversations",
        function: LegacyStreamFunction::StreamSimple,
    },
    LegacyApiAlias {
        name: "streamOpenAICodexResponses",
        api: "openai-codex-responses",
        function: LegacyStreamFunction::Stream,
    },
    LegacyApiAlias {
        name: "streamSimpleOpenAICodexResponses",
        api: "openai-codex-responses",
        function: LegacyStreamFunction::StreamSimple,
    },
    LegacyApiAlias {
        name: "streamOpenAICompletions",
        api: "openai-completions",
        function: LegacyStreamFunction::Stream,
    },
    LegacyApiAlias {
        name: "streamSimpleOpenAICompletions",
        api: "openai-completions",
        function: LegacyStreamFunction::StreamSimple,
    },
    LegacyApiAlias {
        name: "streamOpenAIResponses",
        api: "openai-responses",
        function: LegacyStreamFunction::Stream,
    },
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
