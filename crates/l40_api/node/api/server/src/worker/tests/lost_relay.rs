//! Node-api relays a pause's or a resume's failure as sandbox-manager sent
//! it, so sandbox-manager's mark of what it knows of the VM mutation
//! ([`MutationOutcome`]) reaches the control plane. A failure node-api's own
//! transport made after the call went out (a lost connection, an HTTP/2
//! reset) reaches it marked `unknown`, since serializing the status drops the
//! source that would tell the control plane so.

use pplx_space_common_grpc::MutationOutcome;

use super::*;

/// A sandbox-manager on a Unix socket that cuts every connection once a
/// call arrives on it, as a connection lost under a call. Counts the
/// connections it cut.
async fn cutting_sandbox_manager(
    socket: &std::path::Path,
) -> (
    crate::clients::BackendClients,
    tokio::task::JoinHandle<()>,
    Arc<AtomicUsize>,
) {
    let listener = tokio::net::UnixListener::bind(socket).unwrap();
    let cut = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&cut);
    let server = tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let counted = Arc::clone(&counted);
            tokio::spawn(async move {
                read_until_call_headers(&stream).await;
                drop(stream);
                counted.fetch_add(1, Ordering::SeqCst);
            });
        }
    });
    let clients = crate::clients::BackendClients::with_channel(
        pplx_space_common_grpc::connect_uds_channel_with_retrying_redials(
            "sandbox-manager",
            socket,
            tonic::transport::Endpoint::from_static("http://[::]:50051"),
            pplx_space_common_grpc::DEFAULT_GRPC_CONNECT_RETRY_POLICY,
        )
        .await
        .unwrap(),
    );
    (clients, server, cut)
}

/// A sandbox-manager that answers every call with `answer`, its metadata
/// included.
async fn marking_sandbox_manager(answer: Status) -> (tonic::transport::Channel, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let backend = axum::Router::new().fallback(move || {
        counted.fetch_add(1, Ordering::SeqCst);
        let answer = answer.clone();
        async move { answer.into_http::<axum::body::Body>() }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, backend).await.unwrap() });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    (channel, calls)
}

async fn pause(service: &WorkerApiService) -> Status {
    service
        .pause_sandbox(Request::new(proto::PauseRequest {
            sandbox_id: SandboxId::new().to_string(),
        }))
        .await
        .unwrap_err()
}

async fn resume(service: &WorkerApiService) -> Status {
    service
        .resume_sandbox(Request::new(proto::ResumeRequest {
            sandbox_id: SandboxId::new().to_string(),
            ..Default::default()
        }))
        .await
        .unwrap_err()
}

#[tokio::test]
async fn a_pause_or_resume_cut_after_it_went_out_reaches_the_caller_as_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("sandbox-manager.sock");
    let (clients, server, cut) = cutting_sandbox_manager(&socket).await;
    let service = service_with_clients(clients);

    for (method, status) in [
        ("Pause", pause(&service).await),
        ("Resume", resume(&service).await),
    ] {
        assert!(
            matches!(
                status.code(),
                tonic::Code::Unknown | tonic::Code::Internal | tonic::Code::Unavailable
            ),
            "{method}: {status:?}"
        );
        assert_eq!(
            MutationOutcome::from_status(&status),
            Some(MutationOutcome::Unknown),
            "{method}: {status:?}"
        );
        assert!(
            !pplx_space_common_grpc::is_refused_before_start(&status),
            "{method}: the call may have reached sandbox-manager"
        );
    }
    // Each call went out once: neither is replayed on a new connection.
    assert_eq!(cut.load(Ordering::SeqCst), 2);
    server.abort();
}

/// A sandbox-manager that speaks just enough HTTP/2 to reset every call it
/// gets with `ENHANCE_YOUR_CALM`, which tonic reports as
/// `ResourceExhausted`. Counts the calls it reset.
async fn resetting_sandbox_manager() -> (tonic::transport::Channel, Arc<AtomicUsize>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    const SETTINGS: u8 = 0x4;
    const HEADERS: u8 = 0x1;
    const RST_STREAM: u8 = 0x3;
    const ENHANCE_YOUR_CALM: u32 = 0xb;
    async fn frame(
        socket: &mut tokio::net::TcpStream,
        kind: u8,
        flags: u8,
        stream: u32,
        payload: &[u8],
    ) -> std::io::Result<()> {
        let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
        let mut bytes = length.get(1..).unwrap().to_vec();
        bytes.extend_from_slice(&[kind, flags]);
        bytes.extend_from_slice(&stream.to_be_bytes());
        bytes.extend_from_slice(payload);
        socket.write_all(&bytes).await
    }
    async fn reset_every_call(
        mut socket: tokio::net::TcpStream,
        reset: Arc<AtomicUsize>,
    ) -> std::io::Result<()> {
        let mut preface = [0_u8; 24];
        socket.read_exact(&mut preface).await?;
        frame(&mut socket, SETTINGS, 0, 0, &[]).await?;
        loop {
            let mut header = [0_u8; 9];
            socket.read_exact(&mut header).await?;
            let [l0, l1, l2, kind, flags, s0, s1, s2, s3] = header;
            let mut payload = vec![0_u8; u32::from_be_bytes([0, l0, l1, l2]) as usize];
            socket.read_exact(&mut payload).await?;
            let stream = u32::from_be_bytes([s0, s1, s2, s3]) & 0x7fff_ffff;
            if kind == SETTINGS && flags & 0x1 == 0 {
                frame(&mut socket, SETTINGS, 0x1, 0, &[]).await?;
            } else if kind == HEADERS {
                frame(
                    &mut socket,
                    RST_STREAM,
                    0,
                    stream,
                    &ENHANCE_YOUR_CALM.to_be_bytes(),
                )
                .await?;
                reset.fetch_add(1, Ordering::SeqCst);
            }
        }
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let reset = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&reset);
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            tokio::spawn(reset_every_call(socket, Arc::clone(&counted)));
        }
    });
    let channel = tonic::transport::Endpoint::from_shared(endpoint)
        .unwrap()
        .connect()
        .await
        .unwrap();
    (channel, reset)
}

#[tokio::test]
async fn a_pause_or_resume_reset_on_the_way_reaches_the_caller_as_unknown() {
    let (channel, reset) = resetting_sandbox_manager().await;
    let service = service_with_clients(crate::clients::BackendClients::with_channel(channel));
    for (method, status) in [
        ("Pause", pause(&service).await),
        ("Resume", resume(&service).await),
    ] {
        assert_eq!(
            status.code(),
            tonic::Code::ResourceExhausted,
            "{method}: {status:?}"
        );
        assert_eq!(
            MutationOutcome::from_status(&status),
            Some(MutationOutcome::Unknown),
            "{method}: {status:?}"
        );
    }
    // Each call went out once: neither is replayed.
    assert_eq!(reset.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn sandbox_managers_mark_on_a_pause_or_resume_answer_survives_the_relay() {
    for (code, message, outcome) in [
        (
            tonic::Code::Unavailable,
            "network policy refresh failed",
            MutationOutcome::Known,
        ),
        (
            tonic::Code::Internal,
            "resume failed",
            MutationOutcome::Unknown,
        ),
    ] {
        let (channel, calls) =
            marking_sandbox_manager(outcome.mark(Status::new(code, message))).await;
        let service = service_with_clients(crate::clients::BackendClients::with_channel(channel));
        for (method, status) in [
            ("Pause", pause(&service).await),
            ("Resume", resume(&service).await),
        ] {
            assert_eq!(
                (status.code(), status.message()),
                (code, message),
                "{method}"
            );
            assert_eq!(
                MutationOutcome::from_status(&status),
                Some(outcome),
                "{method}"
            );
        }
        assert!(calls.load(Ordering::SeqCst) >= 2);
    }
}
