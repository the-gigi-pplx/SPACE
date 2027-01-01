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
/// 503 (it can't take traffic yet). [`Starting::stop`] hands the socket to
/// the router: it returns once this listener has stopped accepting and
/// every connection it took is closed, so no request after it is answered
/// here. Dropping the guard only signals it to stop.
///
/// A service binds before it waits on anything (its release order, its
/// state). Until its router serves, the kernel only queues connections, so
/// every probe times out and the kubelet reads a replica that is holding by
/// design as dead and restarts it, resetting the hold and delaying its
/// start by the crash backoff once the hold clears. Answering here keeps
/// liveness apart from readiness for the whole startup, however long it
/// lasts. Because liveness then holds nothing up, whatever follows a hold
/// needs its own bound: [`Starting::live_until`].
#[must_use = "the listener stops answering when the guard drops"]
pub struct Starting {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    served: Option<tokio::task::JoinHandle<()>>,
    live_until: std::sync::Arc<std::sync::OnceLock<tokio::time::Instant>>,
}

/// How long [`Starting::stop`] lets the startup listener finish the
/// requests it took before it drops their connections.
const STOP_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

impl Starting {
    /// Answer `/healthz` with 503 from `deadline` on, so liveness restarts a
    /// service whose router isn't serving by then. Set once; later calls do
    /// nothing.
    pub fn live_until(&self, deadline: tokio::time::Instant) {
        let _ = self.live_until.set(deadline);
    }

    /// Stop answering, and return only once this listener accepts nothing
    /// more and holds no connection: from then on every connection reaches
    /// the service's router. Requests still in flight get
    /// [`STOP_BUDGET`] to finish; past it their connections are dropped.
    pub async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(mut served) = self.served.take()
            && tokio::time::timeout(STOP_BUDGET, &mut served)
                .await
                .is_err()
        {
            served.abort();
            let _ = served.await;
        }
    }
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
    let live_until = std::sync::Arc::new(std::sync::OnceLock::new());
    let healthz = {
        let live_until = std::sync::Arc::clone(&live_until);
        move || async move {
            match live_until.get() {
                Some(deadline) if tokio::time::Instant::now() >= *deadline => (
                    http::StatusCode::SERVICE_UNAVAILABLE,
                    "startup overran its budget",
                ),
                _ => (http::StatusCode::OK, "ok"),
            }
        }
    };
    let app = axum::Router::new()
        .route("/healthz", axum::routing::get(healthz))
        .fallback(|| async { (http::StatusCode::SERVICE_UNAVAILABLE, "starting") });
    let served = tokio::spawn(async move {
        let served = axum::serve(nodelay(handle), app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await;
        if let Err(error) = served {
            tracing::warn!(%error, "the startup listener stopped");
        }
    });
    Ok(Starting {
        stop: Some(stop),
        served: Some(served),
        live_until,
    })
}

#[cfg(test)]
mod tests;
