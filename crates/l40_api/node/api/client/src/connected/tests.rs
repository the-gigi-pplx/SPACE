use std::time::Instant;

use pplx_space_common_grpc::ConnectionWatch;

use super::*;

#[test]
fn node_api_endpoint_is_scheme_aware() {
    if !pplx_space_test_env::enter_test_process(&[("SPACE_INTERNAL_RPC_INSECURE_DEV", None)]) {
        return;
    }

    let connect = Duration::from_secs(3);
    let request = Duration::from_secs(10);

    // Bare host/port inputs advertise the secure default.
    let bare = node_api_endpoint("worker-1:9800", connect, request).unwrap();
    assert_eq!(bare.uri().scheme_str(), Some("https"));
    assert_eq!(bare.uri().host(), Some("worker-1"));
    assert_eq!(bare.uri().port_u16(), Some(9800));

    // An `http://`-qualified input is not double-prefixed.
    let http = node_api_endpoint("http://worker-1:9800", connect, request).unwrap();
    assert_eq!(http.uri().scheme_str(), Some("http"));
    assert_eq!(http.uri().host(), Some("worker-1"));
    assert_eq!(http.uri().port_u16(), Some(9800));

    // Endpoint construction handles addressing; the shared TLS tests own
    // connection policy and server-identity validation.
    let https = node_api_endpoint("https://worker-1:9800", connect, request).unwrap();
    assert_eq!(https.uri().scheme_str(), Some("https"));
}

#[test]
fn a_native_client_describes_its_connection_only_after_a_long_hold() {
    let watch = ConnectionWatch::default();
    let report = |held: Duration| KeptCallReport {
        handed_out: Instant::now() - held,
        kept: true,
        connection_age: Duration::from_secs(40),
        idle: Duration::from_millis(30),
        connections_at_handout: watch.connections_opened(),
        watch: watch.clone(),
    };
    assert_eq!(report(Duration::ZERO).slow_call(), None);

    watch.close();
    let slow = report(SLOW_KEPT_CALL + Duration::from_millis(1))
        .slow_call()
        .expect("a long hold is described");
    assert!(slow.kept);
    assert_eq!(slow.connection_age, Duration::from_secs(40));
    assert_eq!(slow.idle, Duration::from_millis(30));
    assert_eq!(slow.redials, 0);
    assert!(
        slow.connection_closed,
        "the connection ended while it was held"
    );
}

#[test]
fn the_channel_interceptor_carries_the_callers_fencing_token() {
    use pplx_space_fencing_token::{GRPC_METADATA_KEY, Token, scope};
    use tonic::service::Interceptor;

    if !pplx_space_test_env::enter_test_process(&[
        ("SPACE_NODE_API_TOKEN_PATH", None),
        (
            "SPACE_INTERNAL_TOKEN",
            Some(std::ffi::OsStr::new("static-tok")),
        ),
    ]) {
        return;
    }
    let mut interceptor = NodeApiInterceptor {
        bearer: SpaceBearerInterceptor::new(SpaceBearerToken::NodeApi),
    };
    let unfenced = interceptor.call(tonic::Request::new(())).expect("bearer");
    assert!(unfenced.metadata().get(GRPC_METADATA_KEY).is_none());
    assert!(unfenced.metadata().get("authorization").is_some());

    let token = Token::parse("00000000-0000-0000-0000-000000000007:3").expect("token");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    let fenced = runtime
        .block_on(scope(Some(token), async {
            interceptor.call(tonic::Request::new(()))
        }))
        .expect("bearer");
    let carried = fenced
        .metadata()
        .get(GRPC_METADATA_KEY)
        .and_then(|value| value.to_str().ok())
        .and_then(Token::parse);
    assert_eq!(carried, Some(token));
    assert_eq!(
        fenced
            .metadata()
            .get("authorization")
            .and_then(|value| value.to_str().ok()),
        Some("Bearer static-tok")
    );
}
