//! Port of packages/ai/test/transform-messages-cross-model-thinking.test.ts at upstream 0b251093e.

use pi_ai::api::transform_messages::transform_messages;
use pi_ai::types::{AssistantContent, Message, Model};
use serde_json::{Value, json};

fn kimi() -> Model {
    serde_json::from_value(json!({
        "id": "moonshotai/Kimi-K3",
        "name": "Kimi K3",
        "api": "openai-completions",
        "provider": "sference",
        "baseUrl": "https://api.sference.com/v1",
        "reasoning": true,
        "input": ["text", "image"],
        "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0 },
        "contextWindow": 1048576,
        "maxTokens": 32768,
    }))
    .unwrap()
}

fn now() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as f64
}

/// The assistant message as JSON, so cases can override fields as upstream's spreads do.
fn assistant(model: &str, content: Value) -> Value {
    json!({
        "role": "assistant",
        "content": content,
        "api": "openai-completions",
        "provider": "sference",
        "model": model,
        "usage": {
            "input": 0,
            "output": 0,
            "cacheRead": 0,
            "cacheWrite": 0,
            "totalTokens": 0,
            "cost": { "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "total": 0 },
        },
        "stopReason": "toolUse",
        "timestamp": now(),
    })
}

fn with_stop(mut message: Value, stop_reason: &str) -> Value {
    message["stopReason"] = json!(stop_reason);
    message
}

fn user(content: &str) -> Value {
    json!({ "role": "user", "content": content, "timestamp": now() })
}

fn messages(values: Vec<Value>) -> Vec<Message> {
    values
        .into_iter()
        .map(|value| serde_json::from_value(value).unwrap())
        .collect()
}

fn assistant_contents(result: &[Message]) -> Vec<Value> {
    result
        .iter()
        .filter_map(|message| match message {
            Message::Assistant(message) => Some(serde_json::to_value(&message.content).unwrap()),
            _ => None,
        })
        .collect()
}

mod thinking_from_other_models {
    use super::*;

    // https://github.com/earendil-works/pi/issues/10995
    #[test]
    fn does_not_send_another_model_s_readable_thinking_as_text() {
        let messages = messages(vec![
            user("Why does curl work but node fails?"),
            assistant(
                "zai-org/GLM-5.3",
                json!([
                    {
                        "type": "thinking",
                        "thinking": "The user asks about ECONNRESET. Candidates: proxy, IPv6, TLS.",
                        "thinkingSignature": "reasoning_content",
                    },
                    { "type": "text", "text": "Let me check the TLS versions." },
                    { "type": "toolCall", "id": "call_1", "name": "bash", "arguments": { "command": "curl -v" } },
                ]),
            ),
            json!({
                "role": "toolResult",
                "toolCallId": "call_1",
                "toolName": "bash",
                "content": [{ "type": "text", "text": "TLSv1.2" }],
                "isError": false,
                "timestamp": now(),
            }),
        ]);

        let result = transform_messages(&messages, &kimi(), None);
        let assistant_msg = result
            .iter()
            .find_map(|message| match message {
                Message::Assistant(message) => Some(message),
                _ => None,
            })
            .unwrap();

        let content: Vec<AssistantContent> = serde_json::from_value(json!([
            { "type": "text", "text": "Let me check the TLS versions." },
            { "type": "toolCall", "id": "call_1", "name": "bash", "arguments": { "command": "curl -v" } },
        ]))
        .unwrap();
        assert_eq!(assistant_msg.content, content);
    }

    #[test]
    fn keeps_thinking_only_from_the_target_model_when_models_alternate() {
        let thinking = |text: &str| {
            json!({
                "type": "thinking",
                "thinking": text,
                "thinkingSignature": "reasoning_content",
            })
        };
        let text = |text: &str| json!({ "type": "text", "text": text });
        let messages = messages(vec![
            user("1"),
            with_stop(
                assistant("moonshotai/Kimi-K3", json!([thinking("kimi 1"), text("a")])),
                "stop",
            ),
            user("2"),
            with_stop(
                assistant("zai-org/GLM-5.3", json!([thinking("glm 1"), text("b")])),
                "stop",
            ),
            user("3"),
            with_stop(
                assistant("moonshotai/Kimi-K3", json!([thinking("kimi 2"), text("c")])),
                "stop",
            ),
            user("4"),
            with_stop(
                assistant("zai-org/GLM-5.3", json!([thinking("glm 2"), text("d")])),
                "stop",
            ),
            user("hi"),
        ]);

        let result = transform_messages(&messages, &kimi(), None);

        assert_eq!(
            assistant_contents(&result),
            vec![
                json!([thinking("kimi 1"), text("a")]),
                json!([text("b")]),
                json!([thinking("kimi 2"), text("c")]),
                json!([text("d")]),
            ]
        );
    }
}
