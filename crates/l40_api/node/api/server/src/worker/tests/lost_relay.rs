//! A pause or a resume whose connection to sandbox-manager is lost after
//! the call went out is answered as a lost relay, so the control plane
//! leaves its operation for the reconciler. An answer sandbox-manager gave,
//! and a dial that never connected, are relayed as they are.

use pplx_space_common_grpc::RelayTransportLost;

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
async fn a_pause_or_resume_cut_after_it_went_out_is_answered_as_a_lost_relay() {
    let dir = tempfile::tempdir().unwrap();
    let socket = dir.path().join("sandbox-manager.sock");
    let (clients, server, cut) = cutting_sandbox_manager(&socket).await;
    let service = service_with_clients(clients);

    for (method, status) in [
        ("Pause", pause(&service).await),
        ("Resume", resume(&service).await),
    ] {
        assert_eq!(
            status.code(),
            tonic::Code::Unavailable,
            "{method}: {status:?}"
        );
        assert_eq!(
            RelayTransportLost::from_status(&status),
            Some(RelayTransportLost),
            "{method}: {status:?}"
        );
        assert!(
            pplx_space_common_grpc::RelayMarksTransportLoss::from_status(&status).is_some(),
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
async fn a_pause_or_resume_sandbox_manager_answered_is_relayed_as_it_is() {
    // Sandbox-manager's own unavailable answer, and its answer with a
    // transport error's text, are its answers: nothing was lost on the way.
    for (code, message) in [
        (tonic::Code::Unavailable, "network policy refresh failed"),
        (
            tonic::Code::Internal,
            "cannot connect to node-manager: transport error",
        ),
    ] {
        let (channel, calls) = answering_sandbox_manager(code, message).await;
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
            assert_eq!(RelayTransportLost::from_status(&status), None, "{method}");
            assert!(
                pplx_space_common_grpc::RelayMarksTransportLoss::from_status(&status).is_some(),
                "{method}: an answer this relay passes on says it marks a lost connection"
            );
        }
        assert!(calls.load(Ordering::SeqCst) >= 2);
    }
}

#[test]
fn a_dial_that_never_connected_is_relayed_as_it_is() {
    let mut status = Status::unavailable("error trying to connect");
    status.set_source(Arc::new(std::io::Error::from(
        std::io::ErrorKind::ConnectionRefused,
    )));
    let relayed = lost_in_relay(status);
    assert_eq!(relayed.code(), tonic::Code::Unavailable);
    assert_eq!(RelayTransportLost::from_status(&relayed), None);
    assert!(pplx_space_common_grpc::RelayMarksTransportLoss::from_status(&relayed).is_some());
}
