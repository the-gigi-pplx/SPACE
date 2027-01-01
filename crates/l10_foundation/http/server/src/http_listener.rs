//! TCP listeners for the services' HTTP servers.

use tokio::net::{TcpListener, TcpStream};

/// A listener whose accepted connections have Nagle's algorithm disabled.
pub type NodelayListener = axum::serve::TapIo<TcpListener, fn(&mut TcpStream)>;

/// Accept connections with `TCP_NODELAY` set.
///
/// `axum::serve` leaves Nagle enabled on a plain `TcpListener`. A response
/// written in two small pieces, headers and then a short body, then waits for
/// the client's delayed ACK before the body goes out, which adds about 40ms to
/// every small response on a reused connection.
pub fn nodelay(listener: TcpListener) -> NodelayListener {
    fn set_nodelay(tcp: &mut TcpStream) {
        if let Err(error) = tcp.set_nodelay(true) {
            tracing::debug!(%error, "failed to set TCP_NODELAY on an accepted connection");
        }
    }
    axum::serve::ListenerExt::tap_io(listener, set_nodelay as fn(&mut TcpStream))
}

/// Keeps a bound listener answering until the service's own router serves on
/// it: `GET /healthz` is 200 (the process runs) and every other request is
/// 503 (it can't take traffic yet). Dropping the guard stops it; the
/// connections that arrive later queue for the router.
///
/// A service binds before it waits on anything (its release order, its
/// state). Until its router serves, the kernel only queues connections, so
/// every probe times out and the kubelet reads a replica that is holding by
/// design as dead and restarts it, resetting the hold and delaying its
/// start by the crash backoff once the hold clears. Answering here keeps
/// liveness apart from readiness for the whole startup, however long it
/// lasts.
#[must_use = "the listener stops answering when the guard drops"]
pub struct Starting {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for Starting {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

/// Answer on `listener` until the returned guard drops (see [`Starting`]).
///
/// It accepts on a second handle to the same socket, so the listener stays
/// the service's to serve on.
pub fn answer_while_starting(listener: &TcpListener) -> std::io::Result<Starting> {
    use std::os::fd::AsFd;
    let handle = std::net::TcpListener::from(listener.as_fd().try_clone_to_owned()?);
    handle.set_nonblocking(true)?;
    let handle = TcpListener::from_std(handle)?;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let app = axum::Router::new()
        .route("/healthz", axum::routing::get(|| async { "ok" }))
        .fallback(|| async { (http::StatusCode::SERVICE_UNAVAILABLE, "starting") });
    tokio::spawn(async move {
        let served = axum::serve(nodelay(handle), app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await;
        if let Err(error) = served {
            tracing::warn!(%error, "the startup listener stopped");
        }
    });
    Ok(Starting { stop: Some(stop) })
}

#[cfg(test)]
mod tests;
