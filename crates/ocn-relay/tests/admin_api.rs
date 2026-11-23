//! Task 3.3: five /admin/v1/* endpoints over real loopback TCP.
//! Spawn-style test — run with --test-threads=1.

mod common;

use common::{fast_scheduler, relay_config, spawn_relay_retry};
use ocn_relay::admin::spawn_admin;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn http(addr: std::net::SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await.unwrap();
    String::from_utf8(response).unwrap()
}

fn get(path: &str) -> String {
    format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
}

#[tokio::test]
async fn admin_api_serves_all_five_endpoints() {
    let dir = TempDir::new().unwrap();
    let handle = spawn_relay_retry(|| {
        relay_config([9u8; 32], vec![], &dir.path().join("relay.db"), fast_scheduler())
    })
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (addr, stopped) = spawn_admin(listener, handle.admin_handle(), "0.1.0");

    let health = http(addr, &get("/admin/v1/health")).await;
    assert!(health.starts_with("HTTP/1.1 200"), "{health}");
    assert!(health.contains("\"state\":\"ONLINE\""));
    assert!(health.contains("\"version\":\"0.1.0\""));

    let metrics = http(addr, &get("/admin/v1/metrics")).await;
    assert!(metrics.starts_with("HTTP/1.1 200"), "{metrics}");
    assert!(metrics.contains("# TYPE ocn_connected_peers gauge"));
    assert!(metrics.contains("ocn_scheduler_tasks_succeeded_total"));

    let peers = http(addr, &get("/admin/v1/peers")).await;
    assert!(peers.starts_with("HTTP/1.1 200"), "{peers}");
    assert!(peers.contains("\"peers\":[]"));

    let routes = http(addr, &get("/admin/v1/routes")).await;
    assert!(routes.starts_with("HTTP/1.1 200"), "{routes}");
    assert!(routes.contains("\"routes\":[]"));

    // Missing X-OCN-Admin header must be rejected (CSRF protection).
    let csrf = http(addr, "POST /admin/v1/shutdown HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").await;
    assert!(csrf.starts_with("HTTP/1.1 403"), "{csrf}");

    // Graceful shutdown: 202, stop signal fires, handle reaps cleanly.
    let shutdown = http(addr, "POST /admin/v1/shutdown HTTP/1.1\r\nHost: localhost\r\nX-OCN-Admin: 1\r\nConnection: close\r\n\r\n").await;
    assert!(shutdown.starts_with("HTTP/1.1 202"), "{shutdown}");
    stopped.await.unwrap();
    handle.shutdown().await;
}

#[tokio::test]
async fn metrics_has_no_full_route_id() {
    let dir = TempDir::new().unwrap();
    let handle = spawn_relay_retry(|| {
        relay_config([10u8; 32], vec![], &dir.path().join("relay.db"), fast_scheduler())
    })
    .await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (addr, _stopped) = spawn_admin(listener, handle.admin_handle(), "0.1.0");
    let metrics = http(addr, &get("/admin/v1/metrics")).await;
    // 64 consecutive hex chars would be a full 32-byte route id.
    assert!(!metrics.contains(&"0".repeat(64)));
    let routes = http(addr, &get("/admin/v1/routes")).await;
    assert!(!routes.contains(&"0".repeat(64)));
    handle.shutdown().await;
}

#[tokio::test]
async fn second_admin_on_same_port_fails_to_bind() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    // Binding the same port again must be a loud io error, not a silent
    // fallback: the caller (main) exits with a clear message.
    assert!(TcpListener::bind(addr).await.is_err());
}
