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

    drop(starting);
    let app = axum::Router::new().route("/readyz", axum::routing::get(|| async { "ok" }));
    tokio::spawn(async move { axum::serve(nodelay(listener), app).await.unwrap() });
    // The startup handle may still finish a connection it accepted before the
    // guard dropped; every one after that reaches the router.
    let mut status = String::new();
    for _ in 0..50 {
        status = get(address, "/readyz").await;
        if status == "HTTP/1.1 200 OK" {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(status, "HTTP/1.1 200 OK");
}

#[tokio::test]
async fn a_starting_listener_fails_liveness_past_its_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let starting = answer_while_starting(&listener).unwrap();
    starting.live_until(tokio::time::Instant::now() + std::time::Duration::from_secs(3600));
    assert_eq!(get(address, "/healthz").await, "HTTP/1.1 200 OK");
    let starting = answer_while_starting(&listener).unwrap();
    starting.live_until(tokio::time::Instant::now());
    // Either handle may take a connection; only the one past its deadline
    // answers 503, so probe until it does.
    let mut status = String::new();
    for _ in 0..50 {
        status = get(address, "/healthz").await;
        if status == "HTTP/1.1 503 Service Unavailable" {
            break;
        }
    }
    assert_eq!(status, "HTTP/1.1 503 Service Unavailable");
}
