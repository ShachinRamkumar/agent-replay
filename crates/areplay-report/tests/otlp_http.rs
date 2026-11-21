use std::time::Duration;

use areplay_report::{build_otlp_trace_json, demo_trajectories, send_otlp_http};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::time::timeout;

#[tokio::test]
async fn otlp_posts_json_and_headers_and_returns_collector_status() -> anyhow::Result<()> {
    let bundle = demo_trajectories().forked;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/v1/traces", listener.local_addr()?);
    let server = async {
        let (mut connection, _) = listener.accept().await?;
        let mut request = Vec::new();
        let header_end = loop {
            assert!(connection.read_buf(&mut request).await? > 0);
            if let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                break end + 4;
            }
        };
        let headers = std::str::from_utf8(&request[..header_end])?.to_ascii_lowercase();
        assert!(headers.starts_with("post /v1/traces http/1.1\r\n"));
        assert!(headers.contains("\r\ncontent-type: application/json\r\n"));
        assert!(headers.contains("\r\nx-test-collector: enabled\r\n"));
        let len = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length: "))
            .unwrap()
            .parse::<usize>()?;
        while request.len() - header_end < len {
            assert!(connection.read_buf(&mut request).await? > 0);
        }
        let payload = serde_json::from_slice::<Value>(&request[header_end..header_end + len])?;
        assert_eq!(payload, build_otlp_trace_json(&bundle));
        connection
            .write_all(
                b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await?;
        Ok::<_, anyhow::Error>(())
    };

    let headers = [("X-Test-Collector".into(), "enabled".into())];
    let client = send_otlp_http(&bundle, &endpoint, &headers);
    let (server, client) = timeout(Duration::from_secs(5), async {
        tokio::join!(server, client)
    })
    .await?;
    server?;
    assert_eq!(client?, 429);
    Ok(())
}
