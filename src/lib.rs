//! The Neuron IQ streaming server: relays LLM tokens from application backends to browsers over
//! Server-Sent Events (see docs/transport-protocol.md and docs/architecture.md).

pub mod auth;
mod clock;
pub mod config;
pub mod http;
pub mod stream;

pub use config::Config;
pub use http::Server;
