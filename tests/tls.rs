//! TLS against a rustls proxy in front of the in-process `TestBroker`: custom CA, mutual TLS,
//! ALPN, server name override and certificate rotation on disk.
//!
//! The certificates come from `tests/certs/generate.sh`.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mqtt_glide::testing::TestBroker;
use mqtt_glide::{
    ClientBuilder, ConnectError, MqttClient, NoReconnect, QoS, StandardReconnectPolicy, TlsConfig, TransportError,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

const TIMEOUT: Duration = Duration::from_secs(5);

fn cert_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/certs").join(name)
}

fn read(name: &str) -> Vec<u8> {
    std::fs::read(cert_path(name)).expect("test certificate")
}

fn certificate(name: &str) -> CertificateDer<'static> {
    CertificateDer::from_pem_file(cert_path(name)).expect("certificate")
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    #[cfg(feature = "tls-rustls-ring")]
    #[allow(deprecated, reason = "the test server uses the provider the client was built with")]
    let provider = rustls::crypto::ring::default_provider();
    #[cfg(not(feature = "tls-rustls-ring"))]
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    Arc::new(provider)
}

/// What the proxy saw in the last TLS handshake it completed.
#[derive(Debug, Default, Clone)]
struct Handshake {
    alpn: Option<Vec<u8>>,
    sni: Option<String>,
    client_certificate: Option<CertificateDer<'static>>,
}

/// Terminates TLS with `server.pem` and forwards the plain bytes to a `TestBroker`.
struct TlsProxy {
    port: u16,
    last: Arc<Mutex<Option<Handshake>>>,
    task: tokio::task::JoinHandle<()>,
}

impl TlsProxy {
    /// `require_client_cert`: only clients with a certificate from `ca.pem` get through.
    async fn start(broker: &TestBroker, require_client_cert: bool, alpn: &[&str]) -> Self {
        Self::start_with(broker, require_client_cert, alpn, false).await
    }

    /// Serves MQTT over WebSocket inside the TLS (`wss://`).
    #[cfg(feature = "websocket")]
    async fn start_websocket(broker: &TestBroker) -> Self {
        Self::start_with(broker, false, &[], true).await
    }

    async fn start_with(broker: &TestBroker, require_client_cert: bool, alpn: &[&str], websocket: bool) -> Self {
        let chain = vec![certificate("server.pem")];
        let key = PrivateKeyDer::from_pem_file(cert_path("server.key")).expect("server key");
        let builder = rustls::ServerConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()
            .expect("protocol versions");
        let builder = if require_client_cert {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(certificate("ca.pem")).expect("ca");
            let verifier = WebPkiClientVerifier::builder_with_provider(roots.into(), provider())
                .build()
                .expect("client verifier");
            builder.with_client_cert_verifier(verifier)
        } else {
            builder.with_no_client_auth()
        };
        let mut config = builder.with_single_cert(chain, key).expect("server config");
        config.alpn_protocols = alpn.iter().map(|protocol| protocol.as_bytes().to_vec()).collect();
        let acceptor = TlsAcceptor::from(Arc::new(config));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let broker_port = broker.port();
        let last = Arc::new(Mutex::new(None));
        let seen = Arc::clone(&last);
        let task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else { return };
                let acceptor = acceptor.clone();
                let seen = Arc::clone(&seen);
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let (_, connection) = tls.get_ref();
                    *seen.lock().expect("lock") = Some(Handshake {
                        alpn: connection.alpn_protocol().map(<[u8]>::to_vec),
                        sni: connection.server_name().map(str::to_owned),
                        client_certificate: connection
                            .peer_certificates()
                            .and_then(|chain| chain.first())
                            .map(|cert| cert.clone().into_owned()),
                    });
                    let Ok(mut upstream) = TcpStream::connect(("127.0.0.1", broker_port)).await else {
                        return;
                    };
                    if websocket {
                        #[cfg(feature = "websocket")]
                        websocket_to_tcp(tls, upstream).await;
                        return;
                    }
                    let _ = tokio::io::copy_bidirectional(&mut tls, &mut upstream).await;
                });
            }
        });
        Self { port, last, task }
    }

    fn url(&self, host: &str) -> String {
        format!("mqtts://{host}:{}", self.port)
    }

    fn last(&self) -> Handshake {
        self.last
            .lock()
            .expect("lock")
            .clone()
            .expect("a completed TLS handshake")
    }
}

/// Unwraps the binary WebSocket frames from `tls` to `upstream` and wraps its bytes back.
#[cfg(feature = "websocket")]
async fn websocket_to_tcp(tls: tokio_rustls::server::TlsStream<TcpStream>, mut upstream: TcpStream) {
    use futures_util::{SinkExt, StreamExt};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};
    use tokio_tungstenite::tungstenite::http::HeaderValue;

    let select_mqtt = |_: &Request, mut response: Response| {
        response
            .headers_mut()
            .insert("Sec-WebSocket-Protocol", HeaderValue::from_static("mqtt"));
        Ok(response)
    };
    let Ok(ws) = tokio_tungstenite::accept_hdr_async(tls, select_mqtt).await else {
        return;
    };
    let (mut to_client, mut from_client) = ws.split();
    let (mut from_broker, mut to_broker) = upstream.split();
    let up = async {
        while let Some(Ok(Message::Binary(bytes))) = from_client.next().await {
            if to_broker.write_all(&bytes).await.is_err() {
                return;
            }
        }
    };
    let down = async {
        let mut buf = vec![0u8; 16 * 1024];
        while let Ok(n @ 1..) = from_broker.read(&mut buf).await {
            let frame = Message::Binary(bytes::Bytes::copy_from_slice(&buf[..n]));
            if to_client.send(frame).await.is_err() {
                return;
            }
        }
    };
    tokio::select! {
        () = up => {}
        () = down => {}
    }
}

impl Drop for TlsProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn connect(url: &str, tls: TlsConfig) -> Result<MqttClient, ConnectError> {
    ClientBuilder::new(url)
        .expect("url")
        .options(|o| o.tls(tls).connect_timeout(TIMEOUT))
        .reconnect(NoReconnect)
        .discard_inbound()
        .connect()
        .await
}

/// A QoS 1 publish through the proxy reaches the broker.
async fn assert_publishes(client: &MqttClient, broker: &TestBroker) {
    client
        .publish("tls/test", "hello")
        .qos(QoS::AtLeastOnce)
        .await
        .expect("publish over TLS");
    assert_eq!(broker.wait_for_publishes(1, TIMEOUT).await.len(), 1);
}

fn tls_error(result: Result<MqttClient, ConnectError>) -> mqtt_glide::ErrorDetail {
    match result {
        Err(ConnectError::Failed(mqtt_glide::ConnectionOutcome::Transport(TransportError::Tls(detail)))) => detail,
        Err(other) => panic!("expected a TLS error, got {other:?}"),
        Ok(_) => panic!("expected a TLS error, the client connected"),
    }
}

#[tokio::test]
async fn a_broker_on_a_private_ca_is_trusted_with_that_ca() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, false, &[]).await;

    let client = connect(&proxy.url("localhost"), TlsConfig::ca_pem(read("ca.pem")).expect("ca"))
        .await
        .expect("connect");
    assert_publishes(&client, &broker).await;
    assert_eq!(proxy.last().sni.as_deref(), Some("localhost"));
    client.shutdown().await;
}

#[tokio::test]
async fn a_broker_on_a_private_ca_is_refused_with_system_roots_or_another_ca() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, false, &[]).await;

    let message = tls_error(connect(&proxy.url("localhost"), TlsConfig::system_roots()).await);
    assert!(message.message().contains("UnknownIssuer"), "{message}");
    let other = TlsConfig::ca_pem(read("other-ca.pem")).expect("other ca");
    let detail = tls_error(connect(&proxy.url("localhost"), other).await);
    assert!(detail.message().contains("UnknownIssuer"), "{detail}");
    // The rustls error itself is there for a program to look at.
    let rustls_error = detail
        .get_ref()
        .and_then(|cause| cause.downcast_ref::<std::io::Error>())
        .and_then(std::io::Error::get_ref)
        .and_then(|inner| inner.downcast_ref::<rustls::Error>());
    assert!(
        matches!(
            rustls_error,
            Some(rustls::Error::InvalidCertificate(
                rustls::CertificateError::UnknownIssuer
            ))
        ),
        "{rustls_error:?}"
    );
    assert_eq!(broker.connect_count(), 0);
}

#[tokio::test]
async fn the_private_ca_works_next_to_the_system_roots() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, false, &[]).await;

    let tls = TlsConfig::ca_pem_file(cert_path("ca.pem")).with_system_roots();
    let client = connect(&proxy.url("localhost"), tls).await.expect("connect");
    assert_publishes(&client, &broker).await;
    client.shutdown().await;
}

#[tokio::test]
async fn mutual_tls_presents_the_client_certificate() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, true, &[]).await;

    let tls = TlsConfig::ca_pem(read("ca.pem"))
        .and_then(|tls| tls.client_auth_pem(read("client.pem"), read("client.key")))
        .expect("tls");
    let client = connect(&proxy.url("localhost"), tls).await.expect("connect");
    assert_publishes(&client, &broker).await;
    assert_eq!(proxy.last().client_certificate, Some(certificate("client.pem")));
    client.shutdown().await;
}

/// Under TLS 1.3 the client finishes its handshake before the broker has checked the client
/// certificate, so the refusal can arrive as a TLS alert while waiting for CONNACK.
#[tokio::test]
async fn mutual_tls_without_a_client_certificate_is_refused() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, true, &[]).await;

    let result = connect(&proxy.url("localhost"), TlsConfig::ca_pem(read("ca.pem")).expect("ca")).await;
    match result {
        Err(ConnectError::Failed(mqtt_glide::ConnectionOutcome::Transport(
            TransportError::Tls(_) | TransportError::Connection(_),
        ))) => {}
        Err(other) => panic!("expected a transport error, got {other:?}"),
        Ok(_) => panic!("the broker requires a client certificate"),
    }
    assert_eq!(broker.connect_count(), 0);
}

#[tokio::test]
async fn alpn_offers_the_configured_protocols() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, false, &["mqtt", "x-amzn-mqtt-ca"]).await;

    let tls = TlsConfig::ca_pem(read("ca.pem"))
        .and_then(|tls| tls.alpn(["x-amzn-mqtt-ca"]))
        .expect("tls");
    let client = connect(&proxy.url("localhost"), tls).await.expect("connect");
    assert_eq!(proxy.last().alpn.as_deref(), Some(&b"x-amzn-mqtt-ca"[..]));
    client.shutdown().await;

    let client = connect(&proxy.url("localhost"), TlsConfig::ca_pem(read("ca.pem")).expect("ca"))
        .await
        .expect("connect");
    assert_eq!(proxy.last().alpn, None, "no ALPN unless configured");
    client.shutdown().await;
}

/// The override names the certificate to expect and the SNI to send; the URL still names where
/// to connect.
#[tokio::test]
async fn server_name_overrides_the_url_host_for_verification_and_sni() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, false, &[]).await;
    let ca = TlsConfig::ca_pem(read("ca.pem")).expect("ca");

    let tls = ca.clone().server_name("broker.internal").expect("name");
    let client = connect(&proxy.url("127.0.0.1"), tls).await.expect("connect");
    assert_eq!(proxy.last().sni.as_deref(), Some("broker.internal"));
    client.shutdown().await;

    let tls = ca.server_name("wrong.internal").expect("name");
    let message = tls_error(connect(&proxy.url("127.0.0.1"), tls).await);
    assert!(message.message().contains("not valid for name"), "{message}");
}

/// A renewed client certificate on disk is presented from the next reconnect on.
#[tokio::test]
async fn certificate_files_are_read_again_on_reconnect() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, true, &[]).await;
    let dir = std::env::temp_dir().join(format!("mqtt-glide-tls-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let (cert, key) = (dir.join("tls.crt"), dir.join("tls.key"));
    std::fs::copy(cert_path("client.pem"), &cert).expect("copy cert");
    std::fs::copy(cert_path("client.key"), &key).expect("copy key");

    let tls = TlsConfig::ca_pem_file(cert_path("ca.pem")).client_auth_pem_files(&cert, &key);
    let client = ClientBuilder::new(proxy.url("localhost"))
        .expect("url")
        .options(|o| o.tls(tls).connect_timeout(TIMEOUT))
        .reconnect(StandardReconnectPolicy::backoff(
            Duration::from_millis(20),
            Duration::from_millis(200),
        ))
        .discard_inbound()
        .connect()
        .await
        .expect("connect");
    assert_eq!(proxy.last().client_certificate, Some(certificate("client.pem")));

    std::fs::copy(cert_path("client2.pem"), &cert).expect("rotate cert");
    std::fs::copy(cert_path("client2.key"), &key).expect("rotate key");
    broker.drop_connections();
    assert!(broker.wait_for_connects(2, TIMEOUT).await, "reconnected");
    assert_eq!(proxy.last().client_certificate, Some(certificate("client2.pem")));

    client.shutdown().await;
    let _ = std::fs::remove_dir_all(&dir);
}

/// A certificate file whose read never returns (here a FIFO nobody writes, in practice a hung
/// network mount) fails the connect within `connect_timeout` instead of blocking the runtime.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_hanging_certificate_file_is_bounded_by_the_connect_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("mqtts://127.0.0.1:{}", listener.local_addr().expect("addr").port());
    let fifo = std::env::temp_dir().join(format!("mqtt-glide-fifo-{}.pem", std::process::id()));
    let _ = std::fs::remove_file(&fifo);
    let made = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("mkfifo");
    assert!(made.success(), "mkfifo");
    // Lets the blocked read finish after the test, or the test fail instead of hang without the
    // fix. With a valid CA: an empty read would be retried and block on the FIFO again, and the
    // runtime waits for that blocking read when it shuts down.
    let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
    let unblock = {
        let fifo = fifo.clone();
        std::thread::spawn(move || {
            let _ = done_rx.recv_timeout(Duration::from_secs(5));
            if let Ok(mut writer) = std::fs::OpenOptions::new().write(true).open(&fifo) {
                let _ = std::io::Write::write_all(&mut writer, &read("ca.pem"));
            }
        })
    };

    let options = mqtt_glide::ConnectOptions::new(mqtt_glide::BrokerUrl::parse(&url).expect("url"))
        .tls(TlsConfig::ca_pem_file(&fifo))
        .connect_timeout(Duration::from_millis(300));
    let (tx, _rx) = tokio::sync::mpsc::channel::<mqtt_glide::InboundMessage>(1);
    let (_client, connection, _phase) = mqtt_glide::connect(
        options,
        mqtt_glide::AnonymousCredentials,
        NoReconnect,
        tx,
        mqtt_glide::NoopLifecycle,
    )
    .expect("wiring");
    let outcome = tokio::time::timeout(Duration::from_secs(3), tokio::spawn(connection.run()))
        .await
        .expect("the driver gives up within the connect timeout")
        .expect("driver task");
    match outcome {
        Err(mqtt_glide::ConnectionOutcome::Transport(TransportError::Tls(message))) => {
            assert!(message.message().contains("timed out"), "{message}");
            assert_eq!(message.kind(), Some(std::io::ErrorKind::TimedOut), "{message}");
        }
        other => panic!("expected a TLS timeout, got {other:?}"),
    }

    drop(done_tx);
    unblock.join().expect("unblock");
    let _ = std::fs::remove_file(&fifo);
    drop(listener);
}

/// A server that takes the TCP connection but never answers the TLS handshake fails the
/// connect within `connect_timeout`, as a timeout.
#[tokio::test]
async fn a_silent_tls_server_is_a_timed_out_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("mqtts://localhost:{}", listener.local_addr().expect("addr").port());
    let hold = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("accept");
        tokio::time::sleep(Duration::from_secs(5)).await;
        drop(socket);
    });

    let options = mqtt_glide::ConnectOptions::new(mqtt_glide::BrokerUrl::parse(&url).expect("url"))
        .tls(TlsConfig::ca_pem(read("ca.pem")).expect("ca"))
        .connect_timeout(Duration::from_millis(300));
    let (tx, _rx) = tokio::sync::mpsc::channel::<mqtt_glide::InboundMessage>(1);
    let (_client, connection, _phase) = mqtt_glide::connect(
        options,
        mqtt_glide::AnonymousCredentials,
        NoReconnect,
        tx,
        mqtt_glide::NoopLifecycle,
    )
    .expect("wiring");
    let outcome = tokio::time::timeout(Duration::from_secs(3), connection.run())
        .await
        .expect("the driver gives up within the connect timeout");
    match outcome {
        Err(mqtt_glide::ConnectionOutcome::Transport(TransportError::Tls(detail))) => {
            assert!(detail.message().contains("handshake timed out"), "{detail}");
            assert_eq!(detail.kind(), Some(std::io::ErrorKind::TimedOut), "{detail}");
        }
        other => panic!("expected a TLS handshake timeout, got {other:?}"),
    }
    hold.abort();
}

#[tokio::test]
async fn a_missing_ca_file_fails_the_connect_naming_the_file() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start(&broker, false, &[]).await;

    let missing = cert_path("does-not-exist.pem");
    let detail = tls_error(connect(&proxy.url("localhost"), TlsConfig::ca_pem_file(&missing)).await);
    assert!(detail.message().contains("does-not-exist.pem"), "{detail}");
    assert_eq!(detail.kind(), Some(std::io::ErrorKind::NotFound));
}

/// A publish over TLS that drains slower than the stall limit (1.5 x Keep Alive) is no dead
/// broker while its bytes keep leaving the socket. TLS takes up to 64 KiB at once and drains it
/// inside its flush, where the client's own buffer shows no progress; here the first 48 KiB of
/// 64 KiB leave at about 20 KiB/s, nearly all of it from inside TLS, for 2.4 s. The rest goes
/// fast: the broker answers no PINGREQ, and the one after the flush must not time out first.
///
/// On macOS the kernel takes the whole 64 KiB despite the 4 KiB buffers asked for, so the
/// flush ends at once and the PINGREQ queues behind bytes the broker has not read yet. No
/// portable API tells how many bytes the kernel still holds, so the PINGRESP watchdog cannot
/// see them: a lasting limit (see the README on Keep Alive), and the test does not run there.
#[tokio::test]
#[cfg_attr(
    target_os = "macos",
    ignore = "the macOS kernel buffers the whole publish; no portable API shows its unsent bytes"
)]
async fn slow_but_progressing_publish_over_tls_keeps_the_connection() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const PAYLOAD_LEN: usize = 64 * 1024;

    let key = PrivateKeyDer::from_pem_file(cert_path("server.key")).expect("server key");
    let config = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certificate("server.pem")], key)
        .expect("server config");
    let acceptor = TlsAcceptor::from(Arc::new(config));
    // A small receive buffer, inherited by the accepted socket: the client's writes block soon.
    let socket = tokio::net::TcpSocket::new_v4().expect("socket");
    socket.set_recv_buffer_size(4096).expect("receive buffer");
    socket.bind("127.0.0.1:0".parse().expect("addr")).expect("bind");
    let listener = socket.listen(8).expect("listen");
    let port = listener.local_addr().expect("addr").port();
    let (received_tx, received_rx) = tokio::sync::oneshot::channel();
    let broker = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept");
        let mut tls = acceptor.accept(tcp).await.expect("TLS handshake");
        let mut chunk = vec![0u8; 2048];
        let _ = tls.read(&mut chunk).await.expect("CONNECT");
        tls.write_all(&[0x20, 0x03, 0x00, 0x00, 0x00]).await.expect("CONNACK");
        tls.flush().await.expect("flush");
        let mut received = 0;
        let mut received_tx = Some(received_tx);
        loop {
            match tls.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(read) => {
                    received += read;
                    if received >= PAYLOAD_LEN {
                        let _ = received_tx.take().map(|tx| tx.send(()));
                    }
                    if received < 48 * 1024 {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    });

    let options = mqtt_glide::ConnectOptions::new(
        mqtt_glide::BrokerUrl::parse(&format!("mqtts://localhost:{port}")).expect("url"),
    )
    .tls(TlsConfig::ca_pem(read("ca.pem")).expect("ca"))
    .keep_alive(1)
    .tcp_send_buffer_size(std::num::NonZeroU32::new(4096).expect("nz"));
    let (tx, _rx) = tokio::sync::mpsc::channel::<mqtt_glide::InboundMessage>(4);
    let (client, connection, mut phase) = mqtt_glide::connect(
        options,
        mqtt_glide::AnonymousCredentials,
        NoReconnect,
        tx,
        mqtt_glide::NoopLifecycle,
    )
    .expect("wiring");
    let run = tokio::spawn(connection.run());
    tokio::time::timeout(
        TIMEOUT,
        phase.wait_for(|phase| matches!(phase, mqtt_glide::SessionPhase::Connected { .. })),
    )
    .await
    .expect("connected in time")
    .expect("watch");

    // QoS 0: queued, not yet on the wire.
    client
        .publish("big/blob", bytes::Bytes::from(vec![0x55u8; PAYLOAD_LEN]))
        .await
        .expect("queued");
    let lost = phase.wait_for(|phase| matches!(phase, mqtt_glide::SessionPhase::Disconnected(_)));
    tokio::select! {
        received = tokio::time::timeout(Duration::from_secs(10), received_rx) => {
            received.expect("received in time").expect("broker alive");
        }
        lost = lost => panic!("connection closed while the publish was going out: {lost:?}"),
    }

    client.shutdown().await;
    let _ = tokio::time::timeout(TIMEOUT, run).await;
    broker.abort();
}

/// `wss://`: the WebSocket handshake and frames run inside the TLS session.
#[cfg(feature = "websocket")]
#[tokio::test]
async fn websocket_over_tls_carries_the_session() {
    let broker = TestBroker::start().await.expect("broker");
    let proxy = TlsProxy::start_websocket(&broker).await;
    let url = format!("wss://localhost:{}/mqtt", proxy.port);
    let client = connect(&url, TlsConfig::ca_pem(read("ca.pem")).expect("ca"))
        .await
        .expect("connect");
    assert_publishes(&client, &broker).await;
    assert_eq!(proxy.last().sni.as_deref(), Some("localhost"));
    client.shutdown().await;
}

/// `mqtts://` through an HTTP proxy: the TLS session runs end to end inside the CONNECT tunnel,
/// verified against the broker's host name, not the proxy's.
#[tokio::test]
async fn tls_runs_inside_an_http_proxy_tunnel() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let broker = TestBroker::start().await.expect("broker");
    let tls = TlsProxy::start(&broker, false, &[]).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let http_proxy = mqtt_glide::HttpProxy::new("127.0.0.1", listener.local_addr().expect("addr").port());
    let tls_port = tls.port;
    let tunnel = tokio::spawn(async move {
        let (client, _) = listener.accept().await.expect("accept");
        let mut client = BufReader::new(client);
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            client.read_until(b'\n', &mut head).await.expect("request");
        }
        let request = String::from_utf8(head).expect("utf8");
        let mut upstream = TcpStream::connect(("127.0.0.1", tls_port)).await.expect("upstream");
        let mut client = client.into_inner();
        client
            .write_all(b"HTTP/1.1 200 Connection established\r\n\r\n")
            .await
            .expect("respond");
        let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
        request
    });
    let client = ClientBuilder::new(tls.url("localhost"))
        .expect("url")
        .options(|o| {
            o.tls(TlsConfig::ca_pem(read("ca.pem")).expect("ca"))
                .http_proxy(http_proxy)
                .connect_timeout(TIMEOUT)
        })
        .reconnect(NoReconnect)
        .discard_inbound()
        .connect()
        .await
        .expect("connect");
    assert_publishes(&client, &broker).await;
    assert_eq!(tls.last().sni.as_deref(), Some("localhost"));
    client.shutdown().await;
    let request = tunnel.await.expect("tunnel");
    assert!(
        request.starts_with(&format!("CONNECT localhost:{tls_port} ")),
        "{request}"
    );
}

/// `shutdown()` before the CONNACK ends TLS with close_notify after the DISCONNECT, not with a
/// bare TCP close the broker logs as an unexpected EOF.
#[tokio::test]
async fn shutdown_before_the_connack_closes_tls_cleanly() {
    use tokio::io::AsyncReadExt;

    let key = PrivateKeyDer::from_pem_file(cert_path("server.key")).expect("server key");
    let config = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .expect("protocol versions")
        .with_no_client_auth()
        .with_single_cert(vec![certificate("server.pem")], key)
        .expect("server config");
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("mqtts://localhost:{}", listener.local_addr().expect("addr").port());
    let (connect_tx, connect_rx) = tokio::sync::oneshot::channel();
    let broker = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept");
        let mut tls = acceptor.accept(tcp).await.expect("TLS handshake");
        let mut chunk = vec![0u8; 2048];
        let _ = tls.read(&mut chunk).await.expect("CONNECT");
        let _ = connect_tx.send(()); // no CONNACK
        let mut received = Vec::new();
        loop {
            match tls.read(&mut chunk).await {
                Ok(0) => return Ok(received),
                Ok(read) => received.extend_from_slice(&chunk[..read]),
                Err(error) => return Err(error.kind()),
            }
        }
    });

    let options = mqtt_glide::ConnectOptions::new(mqtt_glide::BrokerUrl::parse(&url).expect("url"))
        .tls(TlsConfig::ca_pem(read("ca.pem")).expect("ca"));
    let (tx, _rx) = tokio::sync::mpsc::channel::<mqtt_glide::InboundMessage>(1);
    let (client, connection, _phase) = mqtt_glide::connect(
        options,
        mqtt_glide::AnonymousCredentials,
        NoReconnect,
        tx,
        mqtt_glide::NoopLifecycle,
    )
    .expect("wiring");
    let run = tokio::spawn(connection.run());
    tokio::time::timeout(TIMEOUT, connect_rx)
        .await
        .expect("CONNECT in time")
        .expect("broker");
    tokio::time::timeout(TIMEOUT, client.shutdown())
        .await
        .expect("shutdown in time");
    let _ = tokio::time::timeout(TIMEOUT, run).await.expect("driver stops");
    let received = tokio::time::timeout(TIMEOUT, broker)
        .await
        .expect("broker done")
        .expect("join")
        .expect("close_notify, not an unexpected EOF");
    assert_eq!(
        received.first().map(|b| b >> 4),
        Some(14),
        "a DISCONNECT came first: {received:?}"
    );
}
