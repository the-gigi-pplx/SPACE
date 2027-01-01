use super::*;
use axum::serve::Listener;

#[tokio::test]
async fn accepted_connections_have_nodelay_set() {
    let mut listener = nodelay(TcpListener::bind("127.0.0.1:0").await.unwrap());
    let address = listener.local_addr().unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (accepted, peer) = listener.accept().await;
    assert_eq!(peer, client.local_addr().unwrap());
    assert!(accepted.nodelay().unwrap());
}

async fn get(address: std::net::SocketAddr, path: &str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").as_bytes(),
        )
        .await
        .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    response.lines().next().unwrap_or_default().to_owned()
}

#[tokio::test]
async fn a_starting_listener_is_live_and_unready_until_its_router_serves() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let starting = answer_while_starting(&listener).unwrap();
    assert_eq!(get(address, "/healthz").await, "HTTP/1.1 200 OK");
    assert_eq!(
        get(address, "/readyz").await,
        "HTTP/1.1 503 Service Unavailable"
    );

    starting.stop().await;
    let app = axum::Router::new().route("/readyz", axum::routing::get(|| async { "ok" }));
    tokio::spawn(async move { axum::serve(nodelay(listener), app).await.unwrap() });
    // Once the startup listener has stopped, every connection reaches the
    // router: none is answered by the startup handle.
    for _ in 0..20 {
        assert_eq!(get(address, "/readyz").await, "HTTP/1.1 200 OK");
    }
}

#[tokio::test]
async fn a_starting_listener_fails_liveness_past_its_deadline() {
    let live_at = |deadline: tokio::time::Instant| async move {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let starting = answer_while_starting(&listener).unwrap();
        starting.live_until(deadline);
        let status = get(address, "/healthz").await;
        drop(starting);
        status
    };
    let now = tokio::time::Instant::now();
    assert_eq!(
        live_at(now + std::time::Duration::from_secs(3600)).await,
        "HTTP/1.1 200 OK"
    );
    assert_eq!(live_at(now).await, "HTTP/1.1 503 Service Unavailable");
}
