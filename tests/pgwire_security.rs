use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use datafusion::prelude::SessionContext;
use igloo::cache_layer::Cache;
use igloo::datafusion_engine::DataFusionEngine;
use igloo::server::{serve_with_security, PgWireSecurity, TlsIdentity};
use rustls::{ClientConfig, RootCertStore};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_postgres::config::{ChannelBinding, SslMode};
use tokio_postgres::{Config, NoTls};
use tokio_postgres_rustls::MakeRustlsConnect;

#[path = "support/pgwire.rs"]
mod pgwire_support;
use pgwire_support::{password, USER};

fn engine() -> Arc<DataFusionEngine> {
    Arc::new(DataFusionEngine {
        ctx: SessionContext::new(),
    })
}

fn cache() -> Arc<Cache> {
    Arc::new(Cache::new(16, Duration::from_secs(60)))
}

async fn start(listener: TcpListener, security: PgWireSecurity) -> (SocketAddr, JoinHandle<()>) {
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        serve_with_security(engine(), cache(), listener, security)
            .await
            .unwrap();
    });
    (address, task)
}

#[tokio::test]
async fn loopback_requires_scram_and_locks_out_user_after_ten_failures() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (address, server) = start(listener, pgwire_support::security()).await;
    let mut config = Config::new();
    config
        .hostaddr(address.ip())
        .port(address.port())
        .user(USER)
        .password(uuid::Uuid::new_v4().to_string())
        .ssl_mode(SslMode::Disable);

    let before = Instant::now();
    let error = config
        .connect(NoTls)
        .await
        .err()
        .expect("reject bad password");
    assert_eq!(error.code().unwrap().code(), "28P01");
    assert!(before.elapsed() >= Duration::from_millis(500));

    let mut valid: Config = pgwire_support::connection_string(address).parse().unwrap();
    valid.ssl_mode(SslMode::Disable);
    let mut unknown = valid.clone();
    unknown.user("unconfigured-account");
    let error = unknown
        .connect(NoTls)
        .await
        .err()
        .expect("reject an unknown account");
    assert_eq!(error.code().unwrap().code(), "28P01");

    let (client, connection) = valid.connect(NoTls).await.unwrap();
    let connection = tokio::spawn(connection);
    assert_eq!(
        client
            .query_one("SELECT 1", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        1
    );
    drop(client);
    connection.abort();

    for _ in 1..10 {
        let error = config
            .connect(NoTls)
            .await
            .err()
            .expect("reject bad password");
        assert_eq!(error.code().unwrap().code(), "28P01");
    }
    // The intervening valid login does not reset the previous failure.
    let error = valid
        .connect(NoTls)
        .await
        .err()
        .expect("reject locked user");
    assert_eq!(error.code().unwrap().code(), "28P01");
    server.abort();
}

#[tokio::test]
async fn refuses_a_non_loopback_listener_without_tls() {
    let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
    let error = tokio::time::timeout(
        Duration::from_secs(2),
        serve_with_security(engine(), cache(), listener, pgwire_support::security()),
    )
    .await
    .expect("listener must fail before accepting clients")
    .unwrap_err();
    assert!(error.to_string().contains("requires TLS"));
}

#[tokio::test]
async fn requires_tls_when_configured_and_negotiates_verified_scram_plus() {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let cert = identity.cert.pem();
    let key = identity.signing_key.serialize_pem();
    let tls = TlsIdentity::from_pem(cert.as_bytes(), key.as_bytes()).unwrap();
    let security = PgWireSecurity::new(USER, password(), Some(tls)).unwrap();
    let listener = TcpListener::bind("0.0.0.0:0").await.unwrap();
    let (address, server) = start(listener, security).await;

    let mut config = Config::new();
    config
        .host("localhost")
        .hostaddr(std::net::Ipv4Addr::LOCALHOST.into())
        .port(address.port())
        .user(USER)
        .password(password())
        .ssl_mode(SslMode::Disable);

    let error = config
        .connect(NoTls)
        .await
        .err()
        .expect("reject plaintext downgrade");
    assert_eq!(error.code().unwrap().code(), "28000");

    let mut roots = RootCertStore::empty();
    roots.add(identity.cert.der().clone()).unwrap();
    let tls =
        ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
    config
        .ssl_mode(SslMode::Require)
        .channel_binding(ChannelBinding::Require);
    let (client, connection) = config.connect(MakeRustlsConnect::new(tls)).await.unwrap();
    let connection = tokio::spawn(connection);
    assert_eq!(
        client
            .query_one("SELECT 42", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        42
    );
    drop(client);
    connection.abort();
    server.abort();
}
