//! Node-api relays a pause's or a resume's failure as sandbox-manager sent
//! it, so sandbox-manager's mark of what it knows of the VM mutation
//! ([`MutationOutcome`]) reaches the control plane. A connection lost after
//! the call went out reaches it with no mark, which the control plane counts
//! as a call whose outcome is unknown.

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
async fn a_pause_or_resume_cut_after_it_went_out_reaches_the_caller_unmarked() {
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
            None,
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
