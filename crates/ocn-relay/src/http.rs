//! Minimal HTTP/1.1 GET client for CLI -> local admin API queries.
//! Loopback only, fixed endpoints, `Connection: close` responses from our
//! own server — deliberately tiny instead of pulling in reqwest.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, PartialEq)]
pub enum QueryError {
    /// Nothing is listening — node not running or admin disabled.
    Refused,
    /// Connection accepted but no timely response.
    Timeout,
    /// Non-200 status from the admin API.
    BadStatus(u16),
    /// Response did not look like HTTP from our own server.
    Malformed,
}

pub async fn admin_get(bind: SocketAddr, path: &str) -> Result<String, QueryError> {
    let work = async {
        let mut stream = TcpStream::connect(bind).await.map_err(|e| match e.kind() {
            ErrorKind::ConnectionRefused | ErrorKind::TimedOut => QueryError::Refused,
            _ => QueryError::Malformed,
        })?;
        let request = format!("GET {path} HTTP/1.1\r\nHost: {bind}\r\nConnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.map_err(|_| QueryError::Malformed)?;
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.map_err(|_| QueryError::Malformed)?;
        parse_response(&raw)
    };
    match tokio::time::timeout(Duration::from_secs(3), work).await {
        Ok(result) => result,
        Err(_) => Err(QueryError::Timeout),
    }
}

fn parse_response(raw: &[u8]) -> Result<String, QueryError> {
    let text = std::str::from_utf8(raw).map_err(|_| QueryError::Malformed)?;
    let (head, body) = text.split_once("\r\n\r\n").ok_or(QueryError::Malformed)?;
    let status = head.lines().next().ok_or(QueryError::Malformed)?;
    let code: u16 = status
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .ok_or(QueryError::Malformed)?;
    if code == 200 {
        Ok(body.to_string())
    } else {
        Err(QueryError::BadStatus(code))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn get_parses_status_and_body() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let n = sock.read(&mut buf).await.unwrap();
            assert!(std::str::from_utf8(&buf[..n]).unwrap().starts_with("GET /x"));
            sock.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello")
                .await.unwrap();
        });
        let body = admin_get(addr, "/x").await.expect("get succeeds");
        assert_eq!(body, "hello");
    }

    #[tokio::test]
    async fn refused_and_bad_status_are_distinct_errors() {
        // Bind then drop to get a very likely-free port.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        assert!(matches!(admin_get(addr, "/x").await, Err(QueryError::Refused)));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 1024];
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let _ = sock.read(&mut buf).await;
            sock.write_all(b"HTTP/1.1 500 nope\r\nContent-Length: 0\r\n\r\n").await.unwrap();
        });
        assert!(matches!(admin_get(addr, "/x").await, Err(QueryError::BadStatus(500))));
    }

    #[tokio::test]
    async fn silent_server_times_out() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (_sock, _) = listener.accept().await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        assert!(matches!(admin_get(addr, "/x").await, Err(QueryError::Timeout)));
    }
}
