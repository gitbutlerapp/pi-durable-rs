#![allow(dead_code)]

mod auth_provider;
mod authorization_server;
mod client;
mod config;
mod config_schema;
mod content;
mod helpers;
mod http_headers;
mod input_schema;
mod lines;
mod loopback;
mod model_content;
mod naming;
mod oauth;
mod output_limit;
// pipe and stdio start `sh` scripts and signal them.
#[cfg(unix)]
mod pipe;
mod result_schema;
mod sign_in;
#[cfg(unix)]
mod stdio;
mod streamable_http;
