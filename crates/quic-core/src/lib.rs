//! QUIC + HTTP/3 termination for Cloudflare Workers inbound UDP.

mod h3quic;
pub mod server;

#[cfg(target_arch = "wasm32")]
mod wasm;
