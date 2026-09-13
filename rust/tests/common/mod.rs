//! Shared helpers for integration tests.
//!
//! These tests require a running Redis instance at `redis://127.0.0.1:6379`.

pub mod proxy;

use bullmq::options::RedisConnectionOptions;
use bullmq::Queue;
pub use proxy::ReconnectProxy;
use uuid::Uuid;

/// Generate a unique queue name for test isolation.
pub fn test_queue_name() -> String {
    format!(
        "test-{}",
        Uuid::new_v4().to_string().split('-').next().unwrap()
    )
}

/// Default test connection options.
#[allow(dead_code)]
pub fn test_connection() -> RedisConnectionOptions {
    RedisConnectionOptions {
        url: std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string()),
        max_connections: 4,
        ..Default::default()
    }
}

/// The real Redis address tests normally talk to, used as a
/// [`ReconnectProxy`]'s forwarding target.
#[allow(dead_code)]
pub fn redis_target_addr() -> std::net::SocketAddr {
    let raw = std::env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_string());
    let without_scheme = raw
        .trim_start_matches("redis://")
        .trim_start_matches("rediss://");
    let host_port = without_scheme.split('/').next().unwrap_or(without_scheme);
    host_port
        .parse()
        .unwrap_or_else(|_| ([127, 0, 0, 1], 6379).into())
}

/// Connection options pointed at a [`ReconnectProxy`] instead of Redis directly.
#[allow(dead_code)]
pub fn proxied_connection(proxy: &ReconnectProxy) -> RedisConnectionOptions {
    RedisConnectionOptions {
        url: proxy.url(),
        max_connections: 4,
        ..Default::default()
    }
}

/// Clean up a queue after testing.
pub async fn cleanup_queue(queue: &Queue) {
    let _ = queue.obliterate(true, 1000).await;
}
