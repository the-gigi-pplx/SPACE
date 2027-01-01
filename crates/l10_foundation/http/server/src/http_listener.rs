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
/// 503 (it can't take traffic yet). Each connection gets one answer and is
/// closed, and every connection is a task this listener owns, so
/// [`Starting::stop`] hands the socket to the router by construction: it
/// returns once this listener has stopped accepting and every connection it
/// took is closed, answered within [`STOP_BUDGET`] or dropped, and no
/// request after it is answered here. Dropping the guard only signals it to
/// stop.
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
    live_until: LiveUntil,
}

type LiveUntil = std::sync::Arc<std::sync::OnceLock<tokio::time::Instant>>;

/// How long a connection to the startup listener has to send its request
/// and take its answer, and so how long [`Starting::stop`] can wait on one
/// before it drops it.
const STOP_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// The most of a request the startup listener reads: its request line and
/// headers, which a probe keeps short.
const MAX_REQUEST_HEAD: usize = 8 * 1024;

impl Starting {
    /// Answer `/healthz` with 503 from `deadline` on, so liveness restarts a
    /// service whose router isn't serving by then. Set once; later calls do
    /// nothing.
    pub fn live_until(&self, deadline: tokio::time::Instant) {
        let _ = self.live_until.set(deadline);
    }

    /// Stop answering, and return only once this listener accepts nothing
    /// more and holds no connection: from then on every connection reaches
    /// the service's router. A connection still being answered gets what is
    /// left of its [`STOP_BUDGET`]; past it it is dropped.
    pub async fn stop(mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(served) = self.served.take() {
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
    #[cfg(unix)]
    let owned = std::os::fd::AsFd::as_fd(listener).try_clone_to_owned()?;
    #[cfg(windows)]
    let owned = std::os::windows::io::AsSocket::as_socket(listener).try_clone_to_owned()?;
    let handle = std::net::TcpListener::from(owned);
    handle.set_nonblocking(true)?;
    let handle = TcpListener::from_std(handle)?;
    let (stop, mut stopped) = tokio::sync::oneshot::channel::<()>();
    let live_until = LiveUntil::default();
    let served = tokio::spawn({
        let live_until = std::sync::Arc::clone(&live_until);
        async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    // A send or a dropped guard: either way, stop.
                    _ = &mut stopped => break,
                    accepted = handle.accept() => match accepted {
                        Ok((stream, _)) => {
                            connections.spawn(answer(stream, std::sync::Arc::clone(&live_until)));
                        }
                        Err(error) => {
                            tracing::debug!(%error, "the startup listener failed to accept");
                            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                        }
                    },
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                }
            }
            drop(handle);
            // Each connection ends within its budget; whatever hasn't by
            // then is dropped with its socket.
            let _ = tokio::time::timeout(STOP_BUDGET, async {
                while connections.join_next().await.is_some() {}
            })
            .await;
            connections.shutdown().await;
        }
    });
    Ok(Starting {
        stop: Some(stop),
        served: Some(served),
        live_until,
    })
}

/// One answer on `stream`, then close it: 200 to `GET /healthz` until the
/// deadline, 503 to anything else.
async fn answer(mut stream: TcpStream, live_until: LiveUntil) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    if let Err(error) = stream.set_nodelay(true) {
        tracing::debug!(%error, "failed to set TCP_NODELAY on an accepted connection");
    }
    let answered = tokio::time::timeout(STOP_BUDGET, async {
        let mut head = Vec::with_capacity(1024);
        let mut chunk = [0_u8; 1024];
        while !head.windows(4).any(|end| end == b"\r\n\r\n") && head.len() < MAX_REQUEST_HEAD {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                return Ok(());
            }
            head.extend_from_slice(chunk.get(..read).unwrap_or_default());
        }
        let (status, body) = if is_healthz(&head) {
            match live_until.get() {
                Some(deadline) if tokio::time::Instant::now() >= *deadline => {
                    ("503 Service Unavailable", "startup overran its budget")
                }
                _ => ("200 OK", "ok"),
            }
        } else {
            ("503 Service Unavailable", "starting")
        };
        let response = format!(
            "HTTP/1.1 {status}\r\ncontent-type: text/plain; charset=utf-8\r\n\
             content-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await?;
        stream.shutdown().await
    })
    .await;
    if let Ok(Err(error)) = answered {
        tracing::debug!(%error, "the startup listener's answer failed");
    }
}

/// Whether a request head asks `GET /healthz` (with or without a query).
fn is_healthz(head: &[u8]) -> bool {
    let line = head.split(|byte| *byte == b'\n').next().unwrap_or_default();
    let mut parts = line.split(|byte| *byte == b' ');
    let (method, target) = (parts.next(), parts.next());
    method == Some(b"GET".as_slice())
        && target.is_some_and(|target| target == b"/healthz" || target.starts_with(b"/healthz?"))
}

#[cfg(test)]
mod tests;
