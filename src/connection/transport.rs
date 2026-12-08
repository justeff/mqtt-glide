//! TCP/TLS dial and framed CONNECT/CONNACK handshake.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytestring::ByteString;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite, ReadHalf, WriteHalf, split};
use tokio::net::{TcpSocket, TcpStream};
use tokio::time::timeout_at;
use tokio_rustls::{TlsConnector, client::TlsStream};
use tokio_util::codec::{FramedRead, FramedWrite};

use super::handshake::{ConnectCredentials, SessionParams, apply_connack, build_connect, on_auth_failure};
use super::redirect::ServerRedirect;
use super::subscriptions::refuse_packet;
use crate::auth::check_auth_data;
use crate::client::SharedCredentials;
use crate::codec::v5::ToReasonCode;
use crate::codec::{Auth, AuthReasonCode, ConnectAck, DecodeError, DecodedFrame, DisconnectReason, Packet, V5Codec};
use crate::error::ConnectionFailure;
use crate::error::{ConnectionOutcome, ProtocolError, TransportError};
use crate::options::ConnectOptions;

type TlsIo = TlsStream<MarkWritten<TcpStream>>;

/// The rustls configuration across connection attempts.
#[derive(Default)]
pub(crate) struct TlsConfigLoad {
    /// A read that outlived its attempt; the next one waits for it.
    loading: Option<tokio::task::JoinHandle<Result<rustls::ClientConfig, String>>>,
    /// The configuration of a [`crate::TlsConfig`] that names no files, kept: the OS trust
    /// store is not read again for every connection, and reconnects can resume the TLS session
    /// from its cache. Dropped after a failed handshake, so a changed trust store counts then.
    built: Option<Arc<rustls::ClientConfig>>,
}
#[cfg(feature = "websocket")]
type WsIo<S> = super::websocket::WsByteStream<super::read::MarkActivity<S>>;

/// The socket under TLS or WebSocket, setting `written` whenever bytes leave it.
///
/// Those layers take up to a TLS record or a WebSocket frame (64 KiB) at once and drain it
/// inside their flush, so the write task cannot see progress in its own buffer: a link carrying
/// less than that per stall limit looked like a broker that stopped reading. Plain TCP needs
/// no wrapper; there the write task's buffer is the socket's.
pub(crate) struct MarkWritten<S> {
    inner: S,
    written: Arc<std::sync::atomic::AtomicBool>,
}

impl<S> MarkWritten<S> {
    pub(crate) fn new(inner: S, written: Arc<std::sync::atomic::AtomicBool>) -> Self {
        Self { inner, written }
    }

    fn mark(&self, wrote: &std::task::Poll<io::Result<usize>>) {
        use std::sync::atomic::Ordering;
        // Load first, like `MarkActivity`: the write task clears the flag only while it waits.
        if matches!(wrote, std::task::Poll::Ready(Ok(n)) if *n > 0) && !self.written.load(Ordering::Relaxed) {
            self.written.store(true, Ordering::Relaxed);
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for MarkWritten<S> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for MarkWritten<S> {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        let wrote = std::pin::Pin::new(&mut self.inner).poll_write(cx, buf);
        self.mark(&wrote);
        wrote
    }

    fn poll_write_vectored(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> std::task::Poll<io::Result<usize>> {
        let wrote = std::pin::Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.mark(&wrote);
        wrote
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// CONNECT/CONNACK on already-split transport halves, with the enhanced authentication
/// exchange in between when an [`Authenticator`](crate::Authenticator) is set (§4.12).
///
/// How far it got is left in `progress`, also when the caller drops it half way.
pub(crate) async fn establish_session_on<R, W>(
    framed_read: &mut FramedRead<R, V5Codec>,
    framed_write: &mut FramedWrite<W, V5Codec>,
    options: &ConnectOptions,
    client_id: &str,
    credentials: &SharedCredentials,
    deadline: Instant,
    progress: &mut HandshakeProgress,
) -> Result<SessionParams, ConnectionOutcome>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let authenticator = options.authenticator.as_ref();
    let auth_failed = |outcome| on_auth_failure(credentials, authenticator, outcome);

    // Every step is bounded by the connect budget: a credentials provider that hangs, or a
    // broker that stops reading while CONNECT or AUTH does not fit the socket buffer, would
    // otherwise keep the driver connecting for good.
    let (username, password) = match within_connect(deadline, options, "credentials", credentials.credentials()).await?
    {
        Ok(pair) => pair,
        Err(error) => return Err(auth_failed(ConnectionOutcome::Auth(error)).await),
    };

    let connect_credentials = ConnectCredentials { username, password };
    if let Err(error) = connect_credentials.check() {
        return Err(auth_failed(ConnectionOutcome::Auth(error)).await);
    }
    let mut connect = build_connect(options, client_id, &connect_credentials);
    let session_expiry = connect.session_expiry_interval;
    let mut exchange = match authenticator {
        Some(authenticator) => {
            match within_connect(deadline, options, "enhanced authentication", authenticator.start()).await? {
                Ok((exchange, data)) => {
                    if let Err(error) = check_auth_data(&data) {
                        return Err(auth_failed(ConnectionOutcome::Auth(error)).await);
                    }
                    connect.auth_method = Some(authenticator.method().clone());
                    connect.auth_data = data;
                    Some(exchange)
                }
                Err(error) => return Err(auth_failed(ConnectionOutcome::Auth(error)).await),
            }
        }
        None => None,
    };

    // Set first: from its first poll the CONNECT is in the write buffer, and a caller giving
    // up must end it with a DISCONNECT rather than drop it.
    progress.disconnect_owed = true;
    within_connect(
        deadline,
        options,
        "CONNECT",
        framed_write.send(Packet::Connect(Box::new(connect))),
    )
    .await?
    .map_err(map_connect_send_error)?;
    progress.last_write = Some(tokio::time::Instant::now());

    let ack = loop {
        let challenge = match read_connack(framed_read, deadline, options.connect_timeout).await {
            Ok(HandshakePacket::ConnectAck(ack)) => break ack,
            Ok(HandshakePacket::Auth(auth)) => auth,
            Err((outcome, None)) => return Err(outcome),
            Err((outcome, Some(reason))) => {
                return Err(refuse_after_connect(progress, framed_write, reason, outcome).await);
            }
        };
        // Only AUTH or DISCONNECT may go out before CONNACK ([MQTT-3.1.2-30]).
        let (Some(authenticator), Some(exchange)) = (authenticator, exchange.as_mut()) else {
            let outcome = protocol_violation("AUTH before CONNACK without an Authentication Method in CONNECT");
            return Err(refuse_after_connect(progress, framed_write, DisconnectReason::ProtocolError, outcome).await);
        };
        if let Err(error) = check_broker_auth(&challenge, authenticator.method(), AuthReasonCode::ContinueAuth) {
            let outcome = ConnectionOutcome::Protocol(error);
            return Err(refuse_after_connect(progress, framed_write, DisconnectReason::ProtocolError, outcome).await);
        }
        let answered = within_connect(
            deadline,
            options,
            "enhanced authentication",
            exchange.respond(challenge.auth_data),
        )
        .await?;
        let data = match answered.and_then(|data| check_auth_data(&data).map(|()| data)) {
            Ok(data) => data,
            Err(error) => {
                let outcome = auth_failed(ConnectionOutcome::Auth(error)).await;
                return Err(
                    refuse_after_connect(progress, framed_write, DisconnectReason::UnspecifiedError, outcome).await,
                );
            }
        };
        // [MQTT-4.12.0-3] Continue authentication, [MQTT-4.12.0-5] with the CONNECT's method.
        let answer = Auth {
            reason_code: AuthReasonCode::ContinueAuth,
            auth_method: Some(authenticator.method().clone()),
            auth_data: data,
            ..Auth::default()
        };
        within_connect(deadline, options, "AUTH", framed_write.send(Packet::Auth(answer)))
            .await?
            .map_err(map_connect_send_error)?;
        progress.last_write = Some(tokio::time::Instant::now());
    };
    let session = match apply_connack(options.keep_alive, session_expiry, client_id, &ack) {
        Ok(session) => session,
        Err(outcome) => {
            // The broker refused the CONNECT; it closes the connection, nothing more is owed.
            progress.disconnect_owed = false;
            progress.redirect = ServerRedirect::from_connack(&ack);
            return Err(auth_failed(outcome).await);
        }
    };
    // A CONNECT without Client Identifier starts a new one ([MQTT-3.1.3-7]): no session can be
    // present. Reconnecting into the same claim would loop, so this stops the driver.
    if client_id.is_empty() && session.session_present {
        let outcome = ConnectionOutcome::Application(crate::error::AppError::SessionPresentInconsistent(
            "broker set Session Present = 1 for a CONNECT without Client Identifier".into(),
        ));
        return Err(refuse_after_connect(progress, framed_write, DisconnectReason::ProtocolError, outcome).await);
    }
    if let (Some(authenticator), Some(mut exchange)) = (authenticator, exchange) {
        // A broker that left the method out may never have run the exchange; `finish` would
        // then accept a client that was not authenticated with this method at all.
        if ack.auth_method.as_ref() != Some(authenticator.method()) {
            let outcome = protocol_violation("CONNACK without the CONNECT's Authentication Method ([MQTT-4.12.0-5])");
            return Err(refuse_after_connect(progress, framed_write, DisconnectReason::ProtocolError, outcome).await);
        }
        if let Err(error) = within_connect(
            deadline,
            options,
            "enhanced authentication",
            exchange.finish(ack.auth_data),
        )
        .await?
        {
            let outcome = auth_failed(ConnectionOutcome::Auth(error)).await;
            return Err(
                refuse_after_connect(progress, framed_write, DisconnectReason::UnspecifiedError, outcome).await,
            );
        }
    } else if ack.auth_method.is_some() || ack.auth_data.is_some() {
        // [MQTT-4.12.0-6] Without a method in CONNECT the broker must not name one, and data
        // means something only for a method.
        let outcome =
            protocol_violation("CONNACK Authentication Method or Data without a method in CONNECT ([MQTT-4.12.0-6])");
        return Err(refuse_after_connect(progress, framed_write, DisconnectReason::ProtocolError, outcome).await);
    }
    apply_session_limits_to_codecs(framed_write, &session);
    Ok(session)
}

/// What [`establish_session_on`] got done.
#[derive(Debug, Default)]
pub(crate) struct HandshakeProgress {
    /// The CONNECT went to the write buffer and the broker may accept it: a caller giving up
    /// ends the connection with a DISCONNECT. Not once the handshake sent its own, or the
    /// broker refused the CONNECT ([MQTT-3.14.4-1]: nothing after a DISCONNECT).
    pub(crate) disconnect_owed: bool,
    /// Where a CONNACK that refused the client redirected it (§4.11).
    pub(crate) redirect: Option<ServerRedirect>,
    /// When the client last wrote to the broker (CONNECT or an AUTH answer): Keep Alive counts
    /// from there ([MQTT-3.1.2-22]), not from the start of the session.
    pub(crate) last_write: Option<tokio::time::Instant>,
}

/// [`refuse_packet`] during the handshake: after its DISCONNECT none is owed any more.
async fn refuse_after_connect<W>(
    progress: &mut HandshakeProgress,
    framed_write: &mut FramedWrite<W, V5Codec>,
    reason: DisconnectReason,
    outcome: ConnectionOutcome,
) -> ConnectionOutcome
where
    W: AsyncWrite + Unpin,
{
    progress.disconnect_owed = false;
    refuse_packet(framed_write, reason, outcome).await
}

/// Framed halves with this client's codec limits, for [`establish_session_on`].
pub(crate) fn framed_halves<R: AsyncRead, W: AsyncWrite>(
    read_half: R,
    write_half: W,
    options: &ConnectOptions,
) -> (FramedRead<R, V5Codec>, FramedWrite<W, V5Codec>) {
    // The outbound limit comes with the CONNACK (`apply_session_limits_to_codecs`).
    (
        FramedRead::new(read_half, V5Codec::new(options.max_packet_size.get(), 0)),
        FramedWrite::new(write_half, V5Codec::new(0, 0)),
    )
}

/// A step of the CONNECT exchange (`what`), bounded by the connect budget like the rest of
/// the handshake.
async fn within_connect<T>(
    deadline: Instant,
    options: &ConnectOptions,
    what: &str,
    step: impl Future<Output = T>,
) -> Result<T, ConnectionOutcome> {
    timeout_at(tokio::time::Instant::from_std(deadline), step)
        .await
        .map_err(|_| {
            ConnectionOutcome::Transport(TransportError::Connection(ConnectionFailure::timed_out(format!(
                "{what} timed out after {:?}",
                options.connect_timeout
            ))))
        })
}

/// A broker AUTH must carry the expected reason and the CONNECT's method ([MQTT-4.12.0-5]).
pub(crate) fn check_broker_auth(
    auth: &Auth,
    method: &ByteString,
    expected: AuthReasonCode,
) -> Result<(), ProtocolError> {
    if auth.reason_code != expected {
        return Err(ProtocolError::Violation(format!(
            "broker AUTH with reason {:?} where {expected:?} belongs",
            auth.reason_code
        )));
    }
    // Only a Success without any properties may leave the method out (§3.15.2.1); Data, a
    // Reason String or User Properties need the method next to them.
    let bare_success = auth.reason_code == AuthReasonCode::Success
        && auth.auth_data.is_none()
        && auth.reason_string.is_none()
        && auth.user_properties.is_empty();
    match &auth.auth_method {
        Some(received) if received != method => Err(ProtocolError::Violation(
            "broker AUTH Authentication Method differs from CONNECT ([MQTT-4.12.0-5])".into(),
        )),
        None if !bare_success => Err(ProtocolError::Violation(
            "broker AUTH without Authentication Method".into(),
        )),
        _ => Ok(()),
    }
}

fn protocol_violation(message: &str) -> ConnectionOutcome {
    ConnectionOutcome::Protocol(ProtocolError::Violation(message.into()))
}

/// Applies the broker Maximum Packet Size from CONNACK to the **outbound** encoder only.
///
/// The broker's limit constrains client→server packets ([MQTT-3.2.2-15]). Inbound stays
/// at the client Maximum Packet Size advertised in CONNECT ([MQTT-3.1.2-24]).
fn apply_session_limits_to_codecs<W>(framed_write: &mut FramedWrite<W, V5Codec>, session: &SessionParams) {
    if let Some(max_packet_size) = session.max_packet_size {
        framed_write.encoder_mut().set_max_outbound_size(max_packet_size);
    }
}

fn map_connect_send_error(error: crate::codec::EncodeError) -> ConnectionOutcome {
    match error {
        crate::codec::EncodeError::Io(failure) => ConnectionOutcome::Transport(TransportError::Connection(failure)),
        // The options themselves cannot go out: retrying would fail the same way every time.
        other => ConnectionOutcome::Application(crate::error::AppError::InvalidRequest(format!(
            "CONNECT cannot be encoded: {other}"
        ))),
    }
}

/// TCP to the broker, or through [`ConnectOptions::http_proxy`] to it.
pub(crate) async fn open_tcp(options: &ConnectOptions, deadline: Instant) -> Result<TcpStream, ConnectionOutcome> {
    let (host, port) = (options.broker_url.host(), options.broker_url.port());
    let addr = match &options.http_proxy {
        Some(proxy) => (proxy.host(), proxy.port()),
        None => (host, port),
    };
    let dial = connect_tcp(addr.0, addr.1, options, deadline);
    let mut stream = match timeout_at(tokio::time::Instant::from_std(deadline), dial).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(error)) => {
            return Err(ConnectionOutcome::Transport(TransportError::Connection(error.into())));
        }
        Err(_) => {
            return Err(ConnectionOutcome::Transport(TransportError::Connection(
                ConnectionFailure::timed_out(format!("TCP connect timed out after {:?}", options.connect_timeout)),
            )));
        }
    };

    let configured = stream
        .set_nodelay(options.tcp_nodelay)
        .and_then(|()| match options.tcp_keepalive {
            Some(keepalive) => set_tcp_keepalive(&stream, keepalive),
            None => Ok(()),
        });
    if let Err(error) = configured {
        return Err(ConnectionOutcome::Transport(TransportError::Connection(error.into())));
    }

    if let Some(proxy) = &options.http_proxy {
        let tunnel = super::proxy::tunnel(&mut stream, proxy, host, port);
        match timeout_at(tokio::time::Instant::from_std(deadline), tunnel).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(ConnectionOutcome::Transport(error)),
            Err(_) => {
                return Err(ConnectionOutcome::Transport(TransportError::Connection(
                    ConnectionFailure::timed_out(format!(
                        "HTTP proxy tunnel timed out after {:?}",
                        options.connect_timeout
                    )),
                )));
            }
        }
    }

    Ok(stream)
}

/// Turns on keepalive probes with the given timing (see [`TcpKeepalive`]).
fn set_tcp_keepalive(stream: &TcpStream, keepalive: crate::TcpKeepalive) -> io::Result<()> {
    let socket = socket2::SockRef::from(stream);
    let params = socket2::TcpKeepalive::new().with_time(keepalive.idle());
    #[cfg(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "windows",
        target_os = "freebsd",
        target_os = "netbsd"
    ))]
    let params = params
        .with_interval(keepalive.interval())
        .with_retries(keepalive.retries());
    socket.set_tcp_keepalive(&params)?;
    // Probes wait while written data is unacknowledged; this bounds that case too.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    socket.set_tcp_user_timeout(Some(keepalive.give_up_after()))?;
    Ok(())
}

/// [`TcpStream::connect`] with the socket options that must be set before the handshake:
/// tries each resolved address in turn and reports the last error.
///
/// Each address but the last gets an equal share of what is left of the connect budget, at
/// least [`MIN_ADDRESS_ATTEMPT`]: an address whose SYNs are silently dropped (often the IPv6
/// one of a dual-stack host) would otherwise take the whole budget, and the address that works
/// would never be tried. The last one gets the rest; the caller's deadline still ends it.
async fn connect_tcp(host: &str, port: u16, options: &ConnectOptions, deadline: Instant) -> io::Result<TcpStream> {
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
    connect_any(&addrs, options, deadline).await
}

/// [`connect_tcp`] after the lookup.
async fn connect_any(addrs: &[SocketAddr], options: &ConnectOptions, deadline: Instant) -> io::Result<TcpStream> {
    let mut last_error = None;
    for (index, &addr) in addrs.iter().enumerate() {
        let left = addrs.len() - index;
        let socket = match tcp_socket(addr, options) {
            Ok(socket) => socket,
            Err(error) => {
                last_error = Some(error);
                continue;
            }
        };
        let attempt = if left == 1 {
            socket.connect(addr).await
        } else {
            let share = deadline
                .saturating_duration_since(Instant::now())
                .checked_div(u32::try_from(left).unwrap_or(u32::MAX))
                .unwrap_or_default()
                .max(MIN_ADDRESS_ATTEMPT);
            match tokio::time::timeout(share, socket.connect(addr)).await {
                Ok(attempt) => attempt,
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("TCP connect to {addr} timed out after {share:?}"),
                )),
            }
        };
        match attempt {
            Ok(stream) => return Ok(stream),
            Err(error) => last_error = Some(error),
        }
    }
    Err(last_error.unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "could not resolve to any address")))
}

/// The least time [`connect_tcp`] gives an address before it tries the next one.
const MIN_ADDRESS_ATTEMPT: Duration = Duration::from_millis(250);

/// An unconnected socket for `addr` with the configured send / receive buffer sizes.
fn tcp_socket(addr: SocketAddr, options: &ConnectOptions) -> io::Result<TcpSocket> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()?
    } else {
        TcpSocket::new_v6()?
    };
    if let Some(bytes) = options.tcp_send_buffer_size {
        socket.set_send_buffer_size(bytes.get())?;
    }
    if let Some(bytes) = options.tcp_recv_buffer_size {
        socket.set_recv_buffer_size(bytes.get())?;
    }
    Ok(socket)
}

/// TCP, split into owned halves.
pub(crate) async fn dial_tcp(
    options: &ConnectOptions,
    deadline: Instant,
) -> Result<(tokio::net::tcp::OwnedReadHalf, tokio::net::tcp::OwnedWriteHalf), ConnectionOutcome> {
    Ok(open_tcp(options, deadline).await?.into_split())
}

/// TCP + TLS, split.
pub(crate) async fn dial_tls(
    options: &ConnectOptions,
    deadline: Instant,
    written: Arc<std::sync::atomic::AtomicBool>,
    load: &mut TlsConfigLoad,
) -> Result<(ReadHalf<TlsIo>, WriteHalf<TlsIo>), ConnectionOutcome> {
    let tcp_stream = MarkWritten::new(open_tcp(options, deadline).await?, written);
    Ok(split(tls_connect(options, tcp_stream, deadline, load).await?))
}

/// TCP + WebSocket handshake, split.
#[cfg(feature = "websocket")]
pub(crate) async fn dial_ws(
    options: &ConnectOptions,
    deadline: Instant,
    activity: Arc<std::sync::atomic::AtomicBool>,
    written: Arc<std::sync::atomic::AtomicBool>,
) -> Result<
    (
        ReadHalf<WsIo<MarkWritten<TcpStream>>>,
        WriteHalf<WsIo<MarkWritten<TcpStream>>>,
    ),
    ConnectionOutcome,
> {
    let tcp_stream = MarkWritten::new(open_tcp(options, deadline).await?, written);
    let tcp_stream = super::read::MarkActivity::new(tcp_stream, activity);
    Ok(split(super::websocket::handshake(options, tcp_stream, deadline).await?))
}

/// TCP + TLS (this crate's rustls setup) + WebSocket handshake, split.
#[cfg(feature = "websocket")]
pub(crate) async fn dial_wss(
    options: &ConnectOptions,
    deadline: Instant,
    activity: Arc<std::sync::atomic::AtomicBool>,
    written: Arc<std::sync::atomic::AtomicBool>,
    load: &mut TlsConfigLoad,
) -> Result<(ReadHalf<WsIo<TlsIo>>, WriteHalf<WsIo<TlsIo>>), ConnectionOutcome> {
    let tcp_stream = MarkWritten::new(open_tcp(options, deadline).await?, written);
    let tls_stream = super::read::MarkActivity::new(tls_connect(options, tcp_stream, deadline, load).await?, activity);
    Ok(split(super::websocket::handshake(options, tls_stream, deadline).await?))
}

async fn tls_connect(
    options: &ConnectOptions,
    tcp_stream: MarkWritten<TcpStream>,
    deadline: Instant,
    load: &mut TlsConfigLoad,
) -> Result<TlsIo, ConnectionOutcome> {
    let tls = options.tls.clone().unwrap_or_default();
    let tls_error = |message| ConnectionOutcome::Transport(TransportError::Tls(message));
    let server_name = tls.server_name_for(options.broker_url.host()).map_err(tls_error)?;
    let config = match load.built.clone() {
        Some(config) => config,
        None => {
            let keep = !tls.reads_files();
            // Reading certificate files and the OS trust store blocks (a hung network mount for
            // good), so it runs on the blocking pool under the connect deadline, and shutdown can
            // end the wait. A read that outlives the attempt is kept, and the next attempt waits
            // for it instead of tying up another blocking thread.
            let loading = load
                .loading
                .get_or_insert_with(|| tokio::task::spawn_blocking(move || tls.client_config()));
            let config = match timeout_at(tokio::time::Instant::from_std(deadline), loading).await {
                Ok(loaded) => {
                    load.loading = None;
                    match loaded {
                        Ok(config) => Arc::new(config.map_err(tls_error)?),
                        Err(error) => return Err(tls_error(format!("TLS configuration failed: {error}"))),
                    }
                }
                Err(_) => {
                    return Err(tls_error(format!(
                        "reading the TLS configuration timed out after {:?}",
                        options.connect_timeout
                    )));
                }
            };
            if keep {
                load.built = Some(Arc::clone(&config));
            }
            config
        }
    };
    let connector = TlsConnector::from(config);
    match timeout_at(
        tokio::time::Instant::from_std(deadline),
        connector.connect(server_name, tcp_stream),
    )
    .await
    {
        Ok(Ok(stream)) => Ok(stream),
        Ok(Err(error)) => {
            load.built = None;
            Err(ConnectionOutcome::Transport(TransportError::Tls(error.to_string())))
        }
        Err(_) => Err(ConnectionOutcome::Transport(TransportError::Tls(format!(
            "TLS handshake timed out after {:?}",
            options.connect_timeout
        )))),
    }
}

/// What may come before the session: the CONNACK, or an AUTH of the exchange (§4.12).
enum HandshakePacket {
    ConnectAck(ConnectAck),
    Auth(Auth),
}

/// The next handshake packet, or why there is none: with the DISCONNECT reason when the
/// broker sent a packet that is broken or has no place before CONNACK.
type ConnackRead = Result<HandshakePacket, (ConnectionOutcome, Option<DisconnectReason>)>;

async fn read_connack<R>(
    framed_read: &mut FramedRead<R, V5Codec>,
    deadline: Instant,
    connect_timeout: Duration,
) -> ConnackRead
where
    R: AsyncRead + Unpin,
{
    timeout_at(
        tokio::time::Instant::from_std(deadline),
        read_connack_unbounded(framed_read),
    )
    .await
    .unwrap_or_else(|_| {
        Err((
            ConnectionOutcome::Transport(TransportError::Connection(ConnectionFailure::timed_out(format!(
                "CONNACK timed out after {connect_timeout:?}"
            )))),
            None,
        ))
    })
}

async fn read_connack_unbounded<R>(framed_read: &mut FramedRead<R, V5Codec>) -> ConnackRead
where
    R: AsyncRead + Unpin,
{
    let unexpected = |packet: String| {
        Err((
            ConnectionOutcome::Protocol(ProtocolError::Violation(format!("expected CONNACK, got {packet}"))),
            Some(DisconnectReason::ProtocolError),
        ))
    };
    match framed_read.next().await {
        Some(Ok((DecodedFrame::Control(Packet::ConnectAck(ack)), _wire_len))) => Ok(HandshakePacket::ConnectAck(*ack)),
        Some(Ok((DecodedFrame::Control(Packet::Auth(auth)), _wire_len))) => Ok(HandshakePacket::Auth(auth)),
        Some(Ok((DecodedFrame::Control(other), _))) => unexpected(format!("{:?}", other.packet_type())),
        Some(Ok((DecodedFrame::Publish(_), _))) => unexpected("PUBLISH".into()),
        Some(Err(DecodeError::Io(failure))) => {
            Err((ConnectionOutcome::Transport(TransportError::Connection(failure)), None))
        }
        Some(Err(error)) => Err((
            ConnectionOutcome::Protocol(ProtocolError::Decode(error.to_string())),
            Some(error.to_reason_code()),
        )),
        None => Err((
            ConnectionOutcome::Transport(TransportError::Connection("connection closed before CONNACK".into())),
            None,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::V5Codec;
    use crate::util::BrokerUrl;
    use tokio_util::codec::{FramedRead, FramedWrite};

    /// A CONNECT the options make unencodable stops the driver; a failed write is retried.
    #[test]
    fn a_connect_that_cannot_be_encoded_is_an_application_error() {
        use crate::codec::EncodeError;
        use crate::error::AppError;

        for error in [EncodeError::InvalidLength, EncodeError::MalformedPacket] {
            assert!(matches!(
                map_connect_send_error(error),
                ConnectionOutcome::Application(AppError::InvalidRequest(_))
            ));
        }
        assert!(matches!(
            map_connect_send_error(EncodeError::Io("reset".into())),
            ConnectionOutcome::Transport(TransportError::Connection(_))
        ));
    }

    /// A broker AUTH leaves the method out only as a Success without any properties.
    #[test]
    fn broker_auth_without_method_only_as_bare_success() {
        use bytes::Bytes;

        let method = ByteString::from("scripted");
        let bare = Auth::default();
        check_broker_auth(&bare, &method, AuthReasonCode::Success).expect("bare Success");

        let with_method = Auth {
            auth_method: Some(method.clone()),
            auth_data: Some(Bytes::from_static(b"server-ok")),
            ..Auth::default()
        };
        check_broker_auth(&with_method, &method, AuthReasonCode::Success).expect("Success with method");

        let data_only = Auth {
            auth_data: Some(Bytes::from_static(b"server-ok")),
            ..Auth::default()
        };
        let reason_only = Auth {
            reason_string: Some("ok".into()),
            ..Auth::default()
        };
        let continue_without_method = Auth {
            reason_code: AuthReasonCode::ContinueAuth,
            ..Auth::default()
        };
        for (auth, expected) in [
            (data_only, AuthReasonCode::Success),
            (reason_only, AuthReasonCode::Success),
            (continue_without_method, AuthReasonCode::ContinueAuth),
        ] {
            assert!(check_broker_auth(&auth, &method, expected).is_err(), "{auth:?}");
        }
    }

    /// The first byte the client puts on a fresh connection is the CONNECT Fixed Header
    /// ([MQTT-3.1.0-1]).
    #[tokio::test]
    async fn handshake_sends_connect_as_first_client_packet() {
        use bytes::BytesMut;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        use crate::client::Password;
        use crate::client::{CredentialsProvider, SharedCredentials};
        use crate::codec::{ConnectAck, ConnectAckReason, Packet};
        use crate::error::AuthError;
        use crate::options::ConnectOptions;
        use crate::util::BrokerUrl;

        use tokio_util::codec::Encoder;

        struct TestCreds;

        impl CredentialsProvider for TestCreds {
            async fn credentials(&self) -> Result<(String, Password), AuthError> {
                Ok(("user".into(), Password::from("pass")))
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let saw_connect = Arc::new(AtomicBool::new(false));
        let saw_connect_peer = Arc::clone(&saw_connect);

        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut header = [0_u8; 1];
            stream.read_exact(&mut header).await.expect("read first byte");
            if header[0] == 0x10 {
                saw_connect_peer.store(true, Ordering::SeqCst);
            }
            let mut buf = BytesMut::new();
            V5Codec::with_max_packet_size(0)
                .encode(
                    Packet::ConnectAck(Box::new(ConnectAck {
                        reason_code: ConnectAckReason::Success,
                        ..Default::default()
                    })),
                    &mut buf,
                )
                .expect("encode CONNACK");
            stream.write_all(&buf).await.expect("write CONNACK");
        });

        let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{}", addr.port())).expect("valid");
        let options = ConnectOptions::new(url);
        let credentials = SharedCredentials::new(TestCreds);
        let deadline = crate::util::std_deadline_after(options.connect_timeout);
        let tcp_stream = open_tcp(&options, deadline).await.expect("tcp");
        let (read_half, write_half) = tcp_stream.into_split();
        let (mut read, mut write) = framed_halves(read_half, write_half, &options);
        let mut progress = HandshakeProgress::default();
        establish_session_on(
            &mut read,
            &mut write,
            &options,
            "c",
            &credentials,
            deadline,
            &mut progress,
        )
        .await
        .expect("handshake");

        server.await.expect("server join");
        assert!(
            saw_connect.load(Ordering::SeqCst),
            "first client packet on the wire must be CONNECT (0x10)"
        );
    }

    /// §3.2 SHOULD: missing CONNACK within the shared `connect_timeout` ends the attempt.
    #[tokio::test]
    async fn connack_timeout_surfaces_transport_error() {
        use tokio::net::TcpListener;

        use crate::client::Password;
        use crate::client::{CredentialsProvider, SharedCredentials};
        use crate::error::AuthError;

        struct TestCreds;

        impl CredentialsProvider for TestCreds {
            async fn credentials(&self) -> Result<(String, Password), AuthError> {
                Ok(("user".into(), Password::from("pass")))
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        // Accept + hold the socket open without sending CONNACK.
        let server = tokio::spawn(async move {
            let (_stream, _) = listener.accept().await.expect("accept");
            std::future::pending::<()>().await;
        });

        let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{}", addr.port())).expect("valid");
        let options = ConnectOptions::new(url).connect_timeout(Duration::from_millis(50));
        let credentials = SharedCredentials::new(TestCreds);
        let deadline = crate::util::std_deadline_after(options.connect_timeout);
        let tcp_stream = open_tcp(&options, deadline).await.expect("tcp");
        let (read_half, write_half) = tcp_stream.into_split();
        let (mut read, mut write) = framed_halves(read_half, write_half, &options);
        let mut progress = HandshakeProgress::default();
        let err = match establish_session_on(
            &mut read,
            &mut write,
            &options,
            "c",
            &credentials,
            deadline,
            &mut progress,
        )
        .await
        {
            Err(outcome) => outcome,
            Ok(_) => panic!("CONNACK must time out"),
        };
        match err {
            ConnectionOutcome::Transport(TransportError::Connection(message)) => {
                assert!(
                    message.message().contains("CONNACK timed out"),
                    "unexpected message: {message}"
                );
                assert_eq!(message.kind(), Some(io::ErrorKind::TimedOut));
            }
            other => panic!("expected Transport CONNACK timeout, got {other:?}"),
        }

        server.abort();
    }

    /// Elapsed connect budget during dial surfaces a TCP-stage timeout.
    #[tokio::test]
    async fn tcp_connect_timeout_surfaces_transport_error() {
        let url = BrokerUrl::parse("mqtt://127.0.0.1:9").expect("valid");
        let options = ConnectOptions::new(url).connect_timeout(Duration::from_millis(80));
        // Past deadline exercises the timeout branch without depending on routing/firewall.
        let deadline = Instant::now() - Duration::from_secs(1);
        let err = open_tcp(&options, deadline).await.expect_err("dial must time out");
        match err {
            ConnectionOutcome::Transport(TransportError::Connection(message)) => {
                assert!(
                    message.message().contains("TCP connect timed out"),
                    "unexpected message: {message}"
                );
                assert_eq!(message.kind(), Some(io::ErrorKind::TimedOut));
            }
            other => panic!("expected Transport TCP timeout, got {other:?}"),
        }
    }

    /// The configured buffer sizes are on the socket before it connects (the kernel may round
    /// them up: Linux doubles them).
    #[test]
    fn tcp_socket_applies_buffer_sizes() {
        use nonzero_ext::nonzero;

        let url = BrokerUrl::parse("mqtt://127.0.0.1:1883").expect("valid");
        let default = ConnectOptions::new(url.clone());
        let tuned = ConnectOptions::new(url)
            .tcp_send_buffer_size(nonzero!(48_000u32))
            .tcp_recv_buffer_size(nonzero!(96_000u32));
        let addr: SocketAddr = "127.0.0.1:1883".parse().expect("addr");

        let socket = tcp_socket(addr, &tuned).expect("socket");
        assert!(socket.send_buffer_size().expect("SO_SNDBUF") >= 48_000);
        assert!(socket.recv_buffer_size().expect("SO_RCVBUF") >= 96_000);
        tcp_socket(addr, &default).expect("socket without buffer sizes");
    }

    /// A broker reached with buffer sizes set behaves like any other.
    #[tokio::test]
    async fn open_tcp_connects_with_buffer_sizes() {
        use nonzero_ext::nonzero;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let accept = tokio::spawn(async move { listener.accept().await.expect("accept") });
        let url = BrokerUrl::parse(&format!("mqtt://localhost:{port}")).expect("valid");
        let options = ConnectOptions::new(url)
            .tcp_send_buffer_size(nonzero!(32_768u32))
            .tcp_recv_buffer_size(nonzero!(32_768u32));
        let stream = open_tcp(&options, crate::util::std_deadline_after(options.connect_timeout))
            .await
            .expect("tcp");
        let (server, _) = accept.await.expect("join accept");
        assert_eq!(stream.peer_addr().expect("peer"), server.local_addr().expect("local"));
    }

    /// The keepalive timing lands on the socket (and, on Linux, the matching user timeout);
    /// without the option the probes stay off.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[tokio::test]
    async fn open_tcp_sets_the_keepalive_timing() {
        use crate::TcpKeepalive;
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let accept = tokio::spawn(async move {
            for _ in 0..2 {
                let _ = listener.accept().await.expect("accept");
            }
        });
        let url = BrokerUrl::parse(&format!("mqtt://127.0.0.1:{port}")).expect("valid");
        let plain = ConnectOptions::new(url.clone());
        let keepalive = TcpKeepalive::new(Duration::from_secs(60), Duration::from_secs(10), 3);
        let probing = ConnectOptions::new(url).tcp_keepalive(keepalive);

        let deadline = crate::util::std_deadline_after(Duration::from_secs(5));
        let stream = open_tcp(&plain, deadline).await.expect("tcp");
        assert!(!socket2::SockRef::from(&stream).keepalive().expect("read"));

        let stream = open_tcp(&probing, deadline).await.expect("tcp");
        let socket = socket2::SockRef::from(&stream);
        assert!(socket.keepalive().expect("read"));
        assert_eq!(socket.tcp_keepalive_time().expect("read"), Duration::from_secs(60));
        assert_eq!(socket.tcp_keepalive_interval().expect("read"), Duration::from_secs(10));
        assert_eq!(socket.tcp_keepalive_retries().expect("read"), 3);
        #[cfg(target_os = "linux")]
        assert_eq!(socket.tcp_user_timeout().expect("read"), Some(Duration::from_secs(90)));
        accept.await.expect("join accept");
    }

    #[tokio::test]
    async fn connack_max_packet_size_applied_to_codecs() {
        use crate::codec::ConnectAck;
        use tokio::net::{TcpListener, TcpStream};

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let accept = tokio::spawn(async move { listener.accept().await.expect("accept") });
        let client = TcpStream::connect(addr).await.expect("connect");
        let _server = accept.await.expect("join accept");

        let (read_half, write_half) = client.into_split();
        let framed_read = FramedRead::new(read_half, V5Codec::with_max_packet_size(0));
        let mut framed_write = FramedWrite::new(write_half, V5Codec::with_max_packet_size(0));

        let ack = ConnectAck {
            max_packet_size: Some(1024),
            ..Default::default()
        };
        let session = apply_connack(60, 0, "", &ack).expect("success");
        apply_session_limits_to_codecs(&mut framed_write, &session);

        // Outbound capped by broker CONNACK ([MQTT-3.2.2-15]); this unit test starts with
        // unbounded inbound — production framed halves use ConnectOptions::max_packet_size.
        assert_eq!(framed_write.encoder().max_outbound_size(), 1024);
        assert_eq!(framed_read.decoder().max_inbound_size(), 0);
    }

    /// An address that never answers gets only its share of the connect budget, so the next
    /// address, which works, is still reached in time.
    #[tokio::test]
    async fn a_silent_address_does_not_take_the_whole_connect_budget() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let working = listener.local_addr().expect("addr");
        // TEST-NET-1 (RFC 5737): never routed, so SYNs go unanswered or fail at once.
        let silent: SocketAddr = format!("192.0.2.1:{}", working.port()).parse().expect("addr");
        let options =
            ConnectOptions::new(BrokerUrl::parse(&format!("mqtt://127.0.0.1:{}", working.port())).expect("url"));
        let started = Instant::now();
        let deadline = Instant::now() + Duration::from_secs(1);
        let stream = connect_any(&[silent, working], &options, deadline)
            .await
            .expect("the second address connects");
        assert_eq!(stream.peer_addr().expect("peer"), working);
        assert!(
            started.elapsed() < Duration::from_millis(900),
            "took {:?}",
            started.elapsed()
        );
    }
}
