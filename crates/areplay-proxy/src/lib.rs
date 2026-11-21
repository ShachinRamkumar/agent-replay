//! HTTP/1.1 capture, offline replay, and counterfactual fault injection.

pub mod fingerprint;
pub mod llm;
pub mod redact;
pub mod server;

pub use fingerprint::compute_request_fingerprint;
pub use llm::{RequestInfo, extract_request_info, extract_token_usage, rewrite_request_model};
pub use redact::redact_headers;
pub use server::{
    ExchangeSink, ProxyConfig, ProxyMode, ProxyServer, RunningProxy, VecExchangeSink,
};
