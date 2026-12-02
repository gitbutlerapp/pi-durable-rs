//! Port of packages/mcp/test/helpers.ts at upstream 0b251093e.
//!
//! Deviations:
//! - Handlers get the request and the origin and return the response, whose body may stream; an `Err` is a
//!   500 response with the error's text, as a rejected handler is upstream.
//! - The servers `listen` started are kept per thread, the test's own under `#[tokio::test]`, so tests that run
//!   in parallel close only their own servers.

use std::cell::RefCell;
use std::convert::Infallible;
use std::sync::Arc;

use bytes::Bytes;
use futures::future::BoxFuture;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
use tokio::task::{JoinHandle, JoinSet};

pub type HttpBody = BoxBody<Bytes, Box<dyn std::error::Error + Send + Sync>>;

pub type HttpHandler = Arc<
    dyn Fn(Request<Incoming>, String) -> BoxFuture<'static, Result<Response<HttpBody>, String>>
        + Send
        + Sync,
>;

thread_local! {
    static SERVERS: RefCell<Vec<JoinHandle<()>>> = const { RefCell::new(Vec::new()) };
}

/// A complete body of text.
pub fn full_body(text: impl Into<Bytes>) -> HttpBody {
    Full::new(text.into())
        .map_err(|never: Infallible| match never {})
        .boxed()
}

pub async fn read_body(request: &mut Request<Incoming>) -> String {
    let bytes = request
        .body_mut()
        .collect()
        .await
        .map(|body| body.to_bytes())
        .unwrap_or_default();
    String::from_utf8_lossy(&bytes).into_owned()
}

/// Starts a loopback HTTP server and returns its origin. Call `close_servers` at the end of the test.
pub async fn listen(handler: HttpHandler) -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("HTTP test server did not bind to TCP");
    let port = listener.local_addr().unwrap().port();
    let origin = format!("http://127.0.0.1:{port}");
    let server_origin = origin.clone();
    let server = tokio::spawn(async move {
        let mut connections = JoinSet::new();
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                continue;
            };
            while connections.try_join_next().is_some() {}
            let handler = handler.clone();
            let origin = server_origin.clone();
            connections.spawn(async move {
                let service = service_fn(move |request| {
                    let response = handler(request, origin.clone());
                    async move {
                        Ok::<_, Infallible>(response.await.unwrap_or_else(|error| {
                            let mut response = Response::new(full_body(error));
                            *response.status_mut() = hyper::StatusCode::INTERNAL_SERVER_ERROR;
                            response
                        }))
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    SERVERS.with(|servers| servers.borrow_mut().push(server));
    origin
}

/// Closes the servers this thread started, with their connections.
pub async fn close_servers() {
    let servers = SERVERS.with(|servers| std::mem::take(&mut *servers.borrow_mut()));
    for server in servers {
        server.abort();
        let _ = server.await;
    }
}
