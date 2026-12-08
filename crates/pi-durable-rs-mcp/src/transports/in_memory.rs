//! - `queueMicrotask(() => peer.deliver(copy))` is a channel to a delivery task the peer starts in `start()`,
//!   so messages arrive after `send` returns and in the order they were sent. The task needs a tokio runtime.
//! - `structuredClone(message)` is `clone()`, which refuses a message nested more than `pi_durable_rs_js::MAX_DEPTH` levels
//!   deep with `pi_durable_rs_js::StackOverflow`, where `structuredClone` throws a `RangeError`.
//! - The transports of a pair are `Arc`s. `close()` lets go of the peer, so a closed pair frees itself.

use std::sync::{Arc, Weak};

use async_trait::async_trait;
use parking_lot::Mutex;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::protocol::jsonrpc::{JsonRpcMessage, JsonRpcResponse, McpConnectionClosedError};
use crate::transports::transport::{
    McpTransport, McpTransportCloseListener, McpTransportError, McpTransportErrorListener,
    McpTransportMessageListener, McpTransportSendOptions, McpTransportUnsubscribe, TransportEvents,
};

pub struct InMemoryTransport {
    events: TransportEvents,
    this: Weak<InMemoryTransport>,
    state: Mutex<InMemoryState>,
}

#[derive(Default)]
struct InMemoryState {
    peer: Option<Arc<InMemoryTransport>>,
    started: bool,
    closed: bool,
    /// The sending side of this transport's delivery task, set while it is started and not closed.
    inbox: Option<mpsc::UnboundedSender<JsonRpcMessage>>,
}

impl InMemoryTransport {
    pub fn new() -> Arc<InMemoryTransport> {
        Arc::new_cyclic(|this| InMemoryTransport {
            events: TransportEvents::new(),
            this: this.clone(),
            state: Mutex::new(InMemoryState::default()),
        })
    }

    pub fn connect_peer(&self, peer: Arc<InMemoryTransport>) -> Result<(), McpTransportError> {
        let mut state = self.state.lock();
        if state.peer.is_some() {
            return Err(McpTransportError::message(
                "In-memory MCP transport already has a peer",
            ));
        }
        state.peer = Some(peer);
        Ok(())
    }

    /// Exposed so tests can simulate transport-level failures.
    pub fn emit_error(&self, error: McpTransportError) {
        self.events.emit_error(error);
    }

    fn deliver(&self, message: JsonRpcMessage) {
        if self.state.lock().closed {
            return;
        }
        self.events.emit_message(message);
    }
}

#[async_trait]
impl McpTransport for InMemoryTransport {
    async fn start(&self) -> Result<(), McpTransportError> {
        let mut state = self.state.lock();
        if state.closed {
            return Err(McpConnectionClosedError::default().into());
        }
        if !state.started {
            let (inbox, mut messages) = mpsc::unbounded_channel::<JsonRpcMessage>();
            let this = self.this.clone();
            tokio::spawn(async move {
                while let Some(message) = messages.recv().await {
                    let Some(this) = this.upgrade() else { return };
                    this.deliver(message);
                }
            });
            state.inbox = Some(inbox);
        }
        state.started = true;
        Ok(())
    }

    async fn send(
        &self,
        message: &JsonRpcMessage,
        _options: McpTransportSendOptions,
    ) -> Result<(), McpTransportError> {
        let peer = {
            let state = self.state.lock();
            if !state.started || state.closed {
                return Err(McpConnectionClosedError::default().into());
            }
            state.peer.clone()
        };
        let inbox = peer.and_then(|peer| {
            let state = peer.state.lock();
            if !state.started || state.closed {
                return None;
            }
            state.inbox.clone()
        });
        let not_connected = || {
            McpConnectionClosedError::new(Some("In-memory MCP peer is not connected".to_string()))
        };
        let inbox = inbox.ok_or_else(not_connected)?;
        if message_deeper_than_max(message) {
            return Err(McpTransportError::Other(Arc::new(
                pi_durable_rs_js::StackOverflow,
            )));
        }
        inbox
            .send(message.clone())
            .map_err(|_| not_connected().into())
    }

    async fn close(&self) {
        let peer = {
            let mut state = self.state.lock();
            if state.closed {
                return;
            }
            state.closed = true;
            state.inbox = None;
            state.peer.take()
        };
        self.events.emit_close();
        if let Some(peer) = peer {
            peer.close().await;
        }
    }

    fn on_message(&self, listener: McpTransportMessageListener) -> McpTransportUnsubscribe {
        self.events.on_message(listener)
    }

    fn on_error(&self, listener: McpTransportErrorListener) -> McpTransportUnsubscribe {
        self.events.on_error(listener)
    }

    fn on_close(&self, listener: McpTransportCloseListener) -> McpTransportUnsubscribe {
        self.events.on_close(listener)
    }
}

pub struct InMemoryTransportPair {
    pub client: Arc<InMemoryTransport>,
    pub server: Arc<InMemoryTransport>,
}

/// Whether `structuredClone(message)` would throw: a member nested more than `pi_durable_rs_js::MAX_DEPTH` levels deep, counting
/// the message itself as one level.
fn message_deeper_than_max(message: &JsonRpcMessage) -> bool {
    let member: Option<&Value> = match message {
        JsonRpcMessage::Request(request) => request.params.as_deref(),
        JsonRpcMessage::Notification(notification) => notification.params.as_deref(),
        JsonRpcMessage::Response(JsonRpcResponse::Success(response)) => Some(&response.result),
        JsonRpcMessage::Response(JsonRpcResponse::Error(response)) => {
            // The data sits in the error object, one level further in.
            return response.error.data.as_ref().is_some_and(|data| {
                pi_durable_rs_js::depth::deeper_than(data, pi_durable_rs_js::MAX_DEPTH - 2)
            });
        }
    };
    member.is_some_and(|member| {
        pi_durable_rs_js::depth::deeper_than(member, pi_durable_rs_js::MAX_DEPTH - 1)
    })
}

pub fn create_in_memory_transport_pair() -> InMemoryTransportPair {
    let client = InMemoryTransport::new();
    let server = InMemoryTransport::new();
    // A new transport has no peer, so neither call fails.
    let _ = client.connect_peer(server.clone());
    let _ = server.connect_peer(client.clone());
    InMemoryTransportPair { client, server }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parking_lot::Mutex;
    use serde_json::json;

    use super::create_in_memory_transport_pair;
    use crate::protocol::jsonrpc::{JsonRpcMessage, parse_json_rpc_message};
    use crate::transports::transport::{McpTransport, McpTransportSendOptions};

    #[tokio::test]
    async fn delivers_in_order_after_send_and_closes_both_sides() {
        let pair = create_in_memory_transport_pair();
        let received: Arc<Mutex<Vec<JsonRpcMessage>>> = Arc::default();
        let sink = received.clone();
        let _ = pair
            .server
            .on_message(Arc::new(move |message| sink.lock().push(message)));
        let ping = |id: i64| {
            parse_json_rpc_message(&json!({ "jsonrpc": "2.0", "id": id, "method": "ping" }))
                .unwrap()
        };
        assert!(
            pair.client
                .send(&ping(1), McpTransportSendOptions::default())
                .await
                .is_err()
        );
        pair.client.start().await.unwrap();
        let error = pair
            .client
            .send(&ping(1), McpTransportSendOptions::default())
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "In-memory MCP peer is not connected");
        pair.server.start().await.unwrap();
        for id in 1..=3 {
            pair.client
                .send(&ping(id), McpTransportSendOptions::default())
                .await
                .unwrap();
        }
        assert!(received.lock().is_empty());
        tokio::task::yield_now().await;
        assert_eq!(
            serde_json::to_value(&*received.lock()).unwrap(),
            json!([
                { "jsonrpc": "2.0", "id": 1, "method": "ping" },
                { "jsonrpc": "2.0", "id": 2, "method": "ping" },
                { "jsonrpc": "2.0", "id": 3, "method": "ping" },
            ])
        );
        let closed = Arc::new(Mutex::new(false));
        let flag = closed.clone();
        let _ = pair.server.on_close(Arc::new(move || *flag.lock() = true));
        pair.client.close().await;
        assert!(*closed.lock());
    }
}
