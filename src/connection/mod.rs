//! Connection coordinator: `run()`, state machine, channels, task supervision.

mod ack_deadlines;
mod channels;
mod handshake;
mod io_batch;
mod lifecycle;
pub(crate) mod packet_id;
mod proxy;
pub(crate) mod read;
pub(crate) mod reauth;
mod redirect;
pub(crate) mod session_policy;
mod state;
mod stop;
pub(crate) mod subscriptions;
pub(crate) mod topic_alias;
mod transport;
#[cfg(feature = "websocket")]
mod websocket;
pub(crate) mod write;

use std::sync::Arc;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use futures_util::SinkExt;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::codec::{FramedRead, FramedWrite};

use tokio_util::sync::CancellationToken;

use self::write::WriteOutcome;
use crate::client::{ReconnectPolicy, SharedCredentials};
use crate::codec::{Disconnect, DisconnectReason, Packet, V5Codec};
use crate::connection::handshake::invalidate_rejected;
use crate::error::{
    AuthError, ClientError, ConnectionOutcome, FatalError, ProtocolError, ShutdownError, TransportError,
};
use crate::inbound_sink::InboundSink;
use crate::options::ConnectOptions;
use bytestring::ByteString;

#[cfg(test)]
pub(crate) const COMMAND_CHANNEL_CAPACITY: usize = crate::options::DEFAULT_COMMAND_CHANNEL_CAPACITY.get();
pub(crate) use ack_deadlines::AckDeadlines;
#[cfg(test)]
use channels::CONTROL_CHANNEL_CAPACITY;
pub(crate) use channels::control_channel_capacity;
pub(crate) use channels::{
    Abandoned, ClientCommand, CommandReceiver, CommandSender, ControlMessage, ControlReceiver, PublishReply,
    PublishTicket, SubscribeReply, UnsubscribeReply, publish_reply,
};
pub use handshake::SessionParams;
pub(crate) use handshake::{TlsMode, resolve_tls_mode};
pub(crate) use handshake::{topic_name_invalid_reason, validate_will_message};
pub(crate) use io_batch::io_batch;
pub use lifecycle::{LifecycleHook, NoopLifecycle, SessionPhase};
pub(crate) use session_policy::{inbound_publish_policy, validate_publish_against_broker_limits};
pub(crate) use state::Generation;
pub(crate) use stop::StopSignal;
pub(crate) use subscriptions::SubscriptionRegistry;

use self::read::ReadOutcome;

/// Per-connection channel bundle created by [`crate::connect`].
pub(crate) struct ConnectionChannels<H: InboundSink> {
    pub control_tx: channels::ControlSender,
    pub control_rx: ControlReceiver,
    /// Shared with [`crate::MqttClient`]. One channel for the life of the client, so commands
    /// queued while disconnected wait for the next session; only replaced if its receiver was
    /// lost with a panicked write task.
    pub command_tx: Arc<ArcSwap<CommandSender>>,
    /// The command receiver between sessions; lent to each session's write task, which hands
    /// it back when it ends.
    pub command_rx: Option<CommandReceiver>,
    /// The inbound sink, cloned into each session's read task; held here, it never closes.
    pub handoff: H,
    /// Latest session phase for application readiness (source of truth).
    pub phase_tx: watch::Sender<SessionPhase>,
    /// Optional sync side effects for lifecycle transitions.
    pub lifecycle: Arc<dyn LifecycleHook>,
    /// Shared with [`crate::MqttClient::is_connected`]; true between Connected and Disconnected.
    pub connected: Arc<std::sync::atomic::AtomicBool>,
    /// True from a connection's CONNACK until it ends, also while subscriptions are still
    /// restored (before Connected): commands go out at once then. Behind
    /// [`crate::ConnectOptions::fail_fast_when_disconnected`].
    pub link_up: Arc<std::sync::atomic::AtomicBool>,
    /// Routes request/response replies to waiting [`crate::Requester`] requests.
    pub response_router: Arc<crate::request::ResponseRouter>,
    /// Re-authentication requests for the read tasks; `None` without an authenticator.
    pub reauth: Option<reauth::ReauthLink>,
    /// Counters behind [`crate::MqttClient::stats`].
    pub stats: crate::stats::Stats,
    /// Behind [`crate::MqttClient::refused_subscriptions`], kept current by the registry.
    pub refused_subscriptions: watch::Sender<Vec<crate::ack::RefusedSubscription>>,
    /// Set when the last [`crate::MqttClient`] was dropped, just before it shut the driver down.
    pub handles_dropped: Arc<std::sync::atomic::AtomicBool>,
    /// Test/supervision hooks: clone senders before [`Connection::run`].
    #[cfg(test)]
    #[allow(dead_code, reason = "held so the stub read task keeps running")]
    pub read_stub_exit_tx: mpsc::Sender<()>,
    #[cfg(test)]
    pub read_stub_exit_rx: mpsc::Receiver<()>,
    #[cfg(test)]
    #[allow(dead_code, reason = "held so the stub write task keeps running")]
    pub write_stub_exit_tx: mpsc::Sender<()>,
    #[cfg(test)]
    pub write_stub_exit_rx: mpsc::Receiver<()>,
}

impl<H: InboundSink> std::fmt::Debug for ConnectionChannels<H> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ConnectionChannels")
            .field("handoff", &std::any::type_name::<H>())
            .finish_non_exhaustive()
    }
}

impl<H: InboundSink> ConnectionChannels<H> {
    /// Recreates the per-session control channel after a connection loss.
    ///
    /// The command channel stays: [`crate::MqttClient`] keeps sending into it across reconnects.
    /// Only if its receiver was lost (a panicked write task) is it replaced, and the shared
    /// sender swapped. Under `cfg(test)`, stub-exit channels are also replenished so supervision
    /// hooks that clone senders before [`Connection::run`] remain valid across reconnect sessions.
    pub(crate) fn replenish_session_channels(
        &mut self,
        command_channel_capacity: usize,
        control_channel_capacity: usize,
    ) {
        let (control_tx, control_rx) = mpsc::channel(control_channel_capacity);
        self.control_tx = control_tx;
        self.control_rx = control_rx;
        if self.command_rx.is_none() {
            let (command_tx, command_rx) = mpsc::channel(command_channel_capacity);
            self.command_tx.store(Arc::new(command_tx));
            self.command_rx = Some(command_rx);
        }

        #[cfg(test)]
        {
            let (read_stub_exit_tx, read_stub_exit_rx) = mpsc::channel(1);
            self.read_stub_exit_tx = read_stub_exit_tx;
            self.read_stub_exit_rx = read_stub_exit_rx;
            let (write_stub_exit_tx, write_stub_exit_rx) = mpsc::channel(1);
            self.write_stub_exit_tx = write_stub_exit_tx;
            self.write_stub_exit_rx = write_stub_exit_rx;
        }
    }
}

/// Aborts a task when dropped.
struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// How long the supervisor lets the read task finish after the write task failed on the
/// socket, before cutting it off: enough to decode a DISCONNECT the broker sent before closing.
const READ_GRACE_AFTER_WRITE_ERROR: Duration = Duration::from_millis(100);

/// I/O driver: connect, read/write tasks, reconnect until shutdown.
pub struct Connection<H: InboundSink = mpsc::Sender<crate::codec::InboundMessage>> {
    options: ConnectOptions,
    credentials: SharedCredentials,
    reconnect: Arc<dyn ReconnectPolicy>,
    channels: ConnectionChannels<H>,
    cancel: CancellationToken,
    /// Priority graceful-shutdown notify shared with [`crate::MqttClient`].
    shutdown_notify: StopSignal,
    /// Acknowledgement timeouts of the client's publishes, swept while [`Self::run`] runs.
    ack_deadlines: AckDeadlines,
    generation: Generation,
    /// Publish vs subscribe/unsubscribe Packet-ID pots.
    ///
    /// Moved into the write task when [`Connection::run`] starts.
    inflight: packet_id::InflightPots,
    /// Topic filters to restore after Clean Start reconnect.
    subscription_registry: Arc<std::sync::RwLock<SubscriptionRegistry>>,
    /// What one connection still owes the application, handed to the next connection
    /// (never-sent publishes always; unacknowledged QoS 1 when the session is resumable).
    session_carry: write::SessionCarry,
    /// Where the next connection goes after a 0x9C redirect (one connection only).
    redirect_once: Option<crate::util::broker_url::BrokerUrl>,
    /// A TLS configuration still being read (see `transport::tls_connect`).
    tls_load: transport::TlsConfigLoad,
    /// Redirects followed since a connection last ended without one.
    redirects_in_row: u8,
    /// When the current session came up; taken when it ends.
    session_up_since: Option<Instant>,
    /// Attempts in a row handed to the [`ReconnectPolicy`] since a session last stayed up for
    /// its `stable_after` (see [`crate::ReconnectContext::attempt`]).
    reconnect_attempt: u32,
    /// The outcome of the last of those attempts, and how many in a row ended with it (see
    /// [`crate::ReconnectContext::same_in_row`]).
    last_outcome: Option<(ConnectionOutcome, u32)>,
    /// Without a configured Client Identifier: the one a server assigned, and that server.
    /// Later connections to it present this id; another server would not know it.
    assigned_client_id: Option<(crate::util::ClientId, crate::util::broker_url::BrokerUrl)>,
    /// Without a configured Client Identifier: the server of the current attempt.
    attempt_server: Option<crate::util::broker_url::BrokerUrl>,
}

impl<H: InboundSink> std::fmt::Debug for Connection<H> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Connection")
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

impl<H: InboundSink> Connection<H> {
    /// Builds a connection driver with per-connection channels (no global state).
    pub(crate) fn new(
        options: ConnectOptions,
        credentials: SharedCredentials,
        reconnect: Arc<dyn ReconnectPolicy>,
        channels: ConnectionChannels<H>,
        cancel: CancellationToken,
        shutdown_notify: StopSignal,
        ack_deadlines: AckDeadlines,
    ) -> Self {
        let inflight = packet_id::InflightPots::new(options.receive_maximum);
        let session_carry = Arc::new(std::sync::Mutex::new(write::Carry::default()));
        let subscription_registry = Arc::new(std::sync::RwLock::new(SubscriptionRegistry::new(
            channels.refused_subscriptions.clone(),
        )));
        Self {
            options,
            credentials,
            reconnect,
            channels,
            cancel,
            shutdown_notify,
            ack_deadlines,
            generation: Generation(0),
            inflight,
            subscription_registry,
            session_carry,
            redirect_once: None,
            assigned_client_id: None,
            attempt_server: None,
            tls_load: transport::TlsConfigLoad::default(),
            redirects_in_row: 0,
            session_up_since: None,
            reconnect_attempt: 0,
            last_outcome: None,
        }
    }

    /// Fails everything still carried or queued (driver stopping).
    fn fail_carried(&mut self) {
        if let Some(command_rx) = self.channels.command_rx.as_mut() {
            let refused = if self.cancel.is_cancelled() {
                ClientError::ShuttingDown
            } else {
                ClientError::ConnectionLost
            };
            channels::fail_queued_commands(command_rx, &refused);
        }
        let (unacked, unsent) = self
            .session_carry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take_all();
        for entry in unacked {
            entry.reply.send(Err(ClientError::ConnectionLost));
        }
        for publish in unsent {
            publish.reply.send(Err(ClientError::ConnectionLost));
        }
    }

    /// A session ended. If the broker ended it with a DISCONNECT whose reason can refuse a
    /// publish, or the ack watchdog ended it because the oldest publish stayed unacknowledged,
    /// charges the oldest publish that was on the wire, which is where the broker stopped, and
    /// gives it up after [`write::BROKER_REFUSALS_BEFORE_GIVING_UP`] such connections in a row.
    ///
    /// A connection that ends any other way clears the counts: they are for refusals in a row.
    fn count_broker_refusal(&self, outcome: &ConnectionOutcome, disconnect: Option<BrokerDisconnect>) {
        let mut carry = self
            .session_carry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let unanswered = matches!(
            outcome,
            ConnectionOutcome::Transport(TransportError::Unresponsive {
                awaited: crate::Awaited::PubAck,
                ..
            })
        );
        let give_up_with = match disconnect.filter(|(reason, _)| refuses_publish(*reason)) {
            Some((reason, reason_string)) => ClientError::PublishRefusedByDisconnect { reason, reason_string },
            None if unanswered => ClientError::PublishUnanswered,
            None => {
                carry.oldest_on_wire = None;
                for entry in &mut carry.unacked {
                    entry.refusals = 0;
                }
                return;
            }
        };
        let Some(oldest) = carry.oldest_on_wire.take() else {
            return;
        };
        let Some(index) = carry.unacked.iter().position(|entry| entry.packet_id == oldest) else {
            return;
        };
        let entry = &mut carry.unacked[index];
        entry.refusals += 1;
        if entry.refusals < write::BROKER_REFUSALS_BEFORE_GIVING_UP {
            return;
        }
        let entry = carry.unacked.remove(index);
        drop(carry);
        tracing::warn!(
            error = %give_up_with,
            topic = %entry.message.topic,
            "giving up a QoS 1 publish"
        );
        entry.reply.send(Err(give_up_with));
    }

    /// The broker holds no session: unacknowledged publishes are not resent (never-sent ones
    /// still go) and every remembered subscription waits for its answer again.
    fn discard_session_state(&self) {
        self.fail_carried_unacked();
        if let Ok(mut registry) = self.subscription_registry.write() {
            registry.forget_answers();
        }
    }

    /// Fails carried *unacknowledged* publishes: the broker has no session to resend into.
    fn fail_carried_unacked(&self) {
        let unacked = std::mem::take(
            &mut self
                .session_carry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .unacked,
        );
        for entry in unacked {
            entry.reply.send(Err(ClientError::ConnectionLost));
        }
    }

    /// Returns a clone of the read-stub exit signal sender (test/supervision hook).
    #[cfg(test)]
    pub(crate) fn read_stub_exit_sender(&self) -> mpsc::Sender<()> {
        self.channels.read_stub_exit_tx.clone()
    }

    /// Returns a clone of the write-stub exit signal sender (test/supervision hook).
    #[cfg(test)]
    pub(crate) fn write_stub_exit_sender(&self) -> mpsc::Sender<()> {
        self.channels.write_stub_exit_tx.clone()
    }

    /// Returns a clone of the control-path sender (test hook for dual-task isolation tests).
    #[cfg(test)]
    pub(crate) fn control_sender(&self) -> channels::ControlSender {
        self.channels.control_tx.clone()
    }

    /// Publishes `Connected` on the phase watch and invokes the lifecycle hook (sync).
    fn notify_connected(&self, generation: u64, session: SessionParams) {
        let phase = SessionPhase::Connected { generation, session };
        self.channels
            .connected
            .store(true, std::sync::atomic::Ordering::Release);
        self.channels.phase_tx.send_replace(phase.clone());
        self.channels.lifecycle.on_lifecycle(&phase);
    }

    /// Keeps the Client Identifier a server assigned for the next connections to it. One that
    /// the CONNECT could not carry is not kept: the server is asked again.
    fn adopt_assigned_client_id(&mut self, session: &SessionParams) {
        if self.options.client_id.is_some() || self.assigned_client_id.is_some() || session.client_id.is_empty() {
            return;
        }
        let Some(server) = self.attempt_server.take() else {
            return;
        };
        match crate::util::ClientId::try_new(&*session.client_id) {
            Ok(id) => self.assigned_client_id = Some((id, server)),
            Err(error) => {
                let client_id = crate::util::printable(&session.client_id, BROKER_TEXT_MAX);
                tracing::warn!(%client_id, %error, "not keeping the assigned Client Identifier");
            }
        }
    }

    /// The Client Identifier the server of this attempt assigned before, if any.
    fn assigned_here(&self) -> Option<&crate::util::ClientId> {
        let (id, from) = self.assigned_client_id.as_ref()?;
        (self.attempt_server.as_ref() == Some(from)).then_some(id)
    }

    /// Whether the last [`crate::MqttClient`] was dropped, which shut the driver down.
    fn handles_dropped(&self) -> bool {
        self.channels.handles_dropped.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Publishes `Disconnected` on the phase watch and invokes the lifecycle hook (sync).
    fn notify_disconnected(&self, outcome: ConnectionOutcome) {
        let phase = SessionPhase::Disconnected(outcome);
        self.channels
            .connected
            .store(false, std::sync::atomic::Ordering::Release);
        self.channels.phase_tx.send_replace(phase.clone());
        self.channels.lifecycle.on_lifecycle(&phase);
    }

    /// Runs the connection driver until shutdown or a fatal outcome.
    ///
    /// Spawn on a Tokio runtime (for example `tokio::spawn(connection.run())`) and
    /// **await** the returned future — it is not fire-and-forget.
    ///
    /// Connects again after a failed attempt or a lost session as the [`ReconnectPolicy`] says;
    /// a shutdown stops it.
    ///
    /// Returns `Ok(())` once [`crate::MqttClient::shutdown`] stopped it, or the last client handle
    /// was dropped, whatever the connection was doing at the time (connected, connecting or
    /// waiting to reconnect).
    ///
    /// # Errors
    ///
    /// The outcome that made the driver stop on its own: the [`ReconnectPolicy`] gave up after
    /// it, or an application error (such as a closed inbound sink).
    pub async fn run(mut self) -> Result<(), ConnectionOutcome> {
        // Stops with the driver, however it ends (returned or dropped).
        let _sweeper = AbortOnDrop(tokio::spawn(self.ack_deadlines.sweep()));
        // Nothing routes responses once the driver is gone: the waiting requests end now.
        let _requests = FailRequestsOnDrop(Arc::clone(&self.channels.response_router));
        // Dropping this future ends the session (see `CancelOnDrop`), but then nothing would
        // say so: `is_connected()` and the phase watch would show a session that is gone.
        let _ended_on_drop = DisconnectedOnDrop {
            connected: Arc::clone(&self.channels.connected),
            phase_tx: self.channels.phase_tx.clone(),
            lifecycle: Arc::clone(&self.channels.lifecycle),
        };
        loop {
            if self.cancel.is_cancelled() {
                self.fail_carried();
                return Ok(());
            }

            match self.run_one_session().await {
                SessionDisposition::Retry => continue,
                SessionDisposition::Stop(result) => {
                    self.fail_carried();
                    return result;
                }
            }
        }
    }

    /// One TCP connect + supervised read/write session.
    async fn run_one_session(&mut self) -> SessionDisposition {
        let deadline = crate::util::std_deadline_after(self.options.connect_timeout);

        // Dial under `select!` with borrowed `options` (no per-attempt `ConnectOptions` clone,
        // except towards a one-off redirect target); the borrow ends before `&mut self` resumes
        // in `session_after_dial`.
        let redirected = self.redirect_once.take().map(|broker_url| ConnectOptions {
            broker_url,
            ..self.options.clone()
        });
        if self.options.client_id.is_none() {
            let server = redirected
                .as_ref()
                .map_or(&self.options.broker_url, |options| &options.broker_url);
            // A server the client moved to for good does not know the old server's id. A
            // one-off redirect keeps it: the next attempt goes back to that server.
            if redirected.is_none() && self.assigned_client_id.as_ref().is_some_and(|(_, from)| from != server) {
                self.assigned_client_id = None;
            }
            self.attempt_server = Some(server.clone());
        }
        let options = redirected.as_ref().unwrap_or(&self.options);
        let websocket = options.broker_url.websocket_path().is_some();
        // Any bytes from the broker prove it alive, not only whole packets: a large PUBLISH on
        // a slow link takes longer than the Keep Alive to arrive. Over WebSocket the bytes are
        // counted below the WebSocket layer, which hands on only whole messages.
        let activity = Arc::new(std::sync::atomic::AtomicBool::new(false));
        // Over TLS and WebSocket the bytes leaving the socket show a slow flush still moving
        // (see `transport::MarkWritten`).
        let written = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let link = |socket_written| LinkActivity {
            inbound: Arc::clone(&activity),
            socket_written,
            handshake_written: None,
        };
        match (resolve_tls_mode(options), websocket) {
            (TlsMode::PlainTcp, false) => {
                let dialed = dial_or_cancel(&self.cancel, transport::dial_tcp(options, deadline)).await;
                self.session_after_dial(dialed, deadline, link(None)).await
            }
            (TlsMode::Rustls, false) => {
                let dialed = dial_or_cancel(
                    &self.cancel,
                    transport::dial_tls(options, deadline, Arc::clone(&written), &mut self.tls_load),
                )
                .await;
                self.session_after_dial(dialed, deadline, link(Some(written))).await
            }
            #[cfg(feature = "websocket")]
            (TlsMode::PlainTcp, true) => {
                let dialed = dial_or_cancel(
                    &self.cancel,
                    transport::dial_ws(options, deadline, Arc::clone(&activity), Arc::clone(&written)),
                )
                .await;
                self.session_after_dial(dialed, deadline, link(Some(written))).await
            }
            #[cfg(feature = "websocket")]
            (TlsMode::Rustls, true) => {
                let dialed = dial_or_cancel(
                    &self.cancel,
                    transport::dial_wss(
                        options,
                        deadline,
                        Arc::clone(&activity),
                        Arc::clone(&written),
                        &mut self.tls_load,
                    ),
                )
                .await;
                self.session_after_dial(dialed, deadline, link(Some(written))).await
            }
            // `BrokerUrl::parse` rejects ws:// / wss:// without the feature.
            #[cfg(not(feature = "websocket"))]
            (_, true) => unreachable!("WebSocket URL without the `websocket` feature"),
        }
    }

    /// Continues after a dial attempt: handshake + session, or the dial's failure / cancel.
    async fn session_after_dial<R, W>(
        &mut self,
        dialed: Option<Result<(R, W), ConnectionOutcome>>,
        deadline: Instant,
        link: LinkActivity,
    ) -> SessionDisposition
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        match dialed {
            Some(Ok((read_half, write_half))) => {
                self.run_one_session_from_halves(read_half, write_half, deadline, link)
                    .await
            }
            Some(Err(outcome)) => self.finish_session(outcome).await,
            None => {
                self.finish_session(ConnectionOutcome::Shutdown(ShutdownError::Cancelled))
                    .await
            }
        }
    }

    /// Runs CONNECT/CONNACK on dialed halves, then supervises the session.
    async fn run_one_session_from_halves<R, W>(
        &mut self,
        read_half: R,
        write_half: W,
        deadline: Instant,
        link: LinkActivity,
    ) -> SessionDisposition
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let read_half = read::MarkActivity::new(read_half, Arc::clone(&link.inbound));
        let (mut framed_read, mut framed_write) = transport::framed_halves(
            self.channels.stats.count_reads(read_half),
            self.channels.stats.count_writes(write_half),
            &self.options,
        );
        let mut progress = transport::HandshakeProgress::default();
        // A configured id, else the one this server assigned before, else none: the server
        // assigns one ([MQTT-3.1.3-6]).
        let client_id = match (&self.options.client_id, self.assigned_here()) {
            (Some(id), _) | (None, Some(id)) => id.as_str(),
            (None, None) => "",
        };
        let establish = transport::establish_session_on(
            &mut framed_read,
            &mut framed_write,
            &self.options,
            client_id,
            &self.credentials,
            deadline,
            &mut progress,
        );

        let established = tokio::select! {
            result = establish => Some(result),
            () = self.cancel.cancelled() => None,
        };
        // No session on the broker: the client MUST discard its own state too ([MQTT-3.2.2-5]),
        // also when this connection ends before it starts, or the next one would resume the
        // empty session this CONNECT created as if it were the old one.
        if progress.broker_session_absent {
            self.discard_session_state();
        }
        let session = match established {
            Some(Ok(session)) if !self.cancel.is_cancelled() => {
                self.adopt_assigned_client_id(&session);
                session
            }
            Some(Err(outcome)) => {
                // An assigned id the server no longer takes: ask it for a new one.
                if self.assigned_here().is_some()
                    && matches!(
                        &outcome,
                        ConnectionOutcome::Transport(TransportError::ConnectRefused {
                            reason: crate::codec::ConnectAckReason::ClientIdentifierNotValid,
                            ..
                        })
                    )
                {
                    self.assigned_client_id = None;
                }
                // Closed now, not held open (with whatever the broker sent) through the backoff.
                drop((framed_read, framed_write));
                return self.finish_session_or_redirect(outcome, false, progress.redirect).await;
            }
            // `shutdown()` after the CONNECT went out, or as its CONNACK came: the broker may have
            // accepted it, and a dropped connection would make it publish the Will. DISCONNECT
            // may precede the CONNACK ([MQTT-3.1.2-30]).
            None | Some(Ok(_)) => {
                if progress.disconnect_owed {
                    self.disconnect_normally(&mut framed_write).await;
                }
                return self
                    .finish_session(ConnectionOutcome::Shutdown(ShutdownError::Cancelled))
                    .await;
            }
        };

        let link = LinkActivity {
            handshake_written: progress.last_write,
            ..link
        };
        self.run_supervised_session(framed_read, framed_write, session, link)
            .await
    }

    /// Ends a connection the tasks never took over with DISCONNECT 0x00, which tells the broker
    /// not to publish the Will, or with 0x04 when the last client handle was dropped and a Will
    /// is configured (only `shutdown()` discards it); bounded by the shutdown timeout.
    async fn disconnect_normally<W>(&self, framed_write: &mut FramedWrite<W, V5Codec>)
    where
        W: AsyncWrite + Unpin,
    {
        let reason = closing_reason(self.options.will_message.is_some() && self.handles_dropped());
        // Closing ends TLS with close_notify and WebSocket with a Close frame, as the drained
        // shutdown does; both stay inside the budget.
        let disconnect = async {
            framed_write.send(Packet::Disconnect(Disconnect::new(reason))).await?;
            SinkExt::<Packet>::close(framed_write).await
        };
        let _ = tokio::time::timeout(self.options.shutdown_timeout, disconnect).await;
    }

    /// Post-handshake session: resubscribe, spawn read/write tasks, supervise until exit.
    async fn run_supervised_session<R, W>(
        &mut self,
        framed_read: FramedRead<R, V5Codec>,
        framed_write: FramedWrite<W, V5Codec>,
        session: SessionParams,
        link: LinkActivity,
    ) -> SessionDisposition
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let LinkActivity {
            inbound: inbound_activity,
            socket_written,
            handshake_written,
        } = link;
        self.generation = self.generation.next();
        let keep_alive = session.keep_alive;
        let session_expiry = session.session_expiry_interval;
        // Not enforcing, the client treats every SUBSCRIBE feature as offered; `SessionParams`
        // still shows what the broker announced.
        let enforce = self.options.enforce_server_subscription_capabilities;
        let subscription_identifiers_available = session.subscription_identifiers_available || !enforce;
        let filter_support = subscriptions::FilterSupport {
            wildcard: session.wildcard_subscription_available || !enforce,
            shared: session.shared_subscription_available || !enforce,
        };
        // Topic Aliases are per network connection ([MQTT-3.3.2-7]): fresh maps every time.
        let inbound_topic_aliases = topic_alias::InboundTopicAliases::new(self.options.topic_alias_maximum);
        let outbound_topic_aliases = self
            .options
            .outbound_topic_aliases
            .min(session.server_topic_alias_maximum);
        let max_qos = session.maximum_qos;
        let broker_max_packet_size = session.maximum_packet_size.map(std::num::NonZeroU32::get);
        let retain_available = session.retain_available;
        self.inflight.set_publish_capacity(session.server_receive_maximum);

        let resumed_session = session.session_present;
        // What the broker's session never answered waits for the write task to ask: every
        // remembered subscription when it holds none ([`Self::discard_session_state`]).
        let unanswered = self
            .subscription_registry
            .read()
            .map(|registry| registry.has_unanswered())
            .ok();
        let Some(restoring) = unanswered else {
            let poisoned = FatalError::Internal("subscription registry lock poisoned".into());
            return self.finish_session(ConnectionOutcome::Fatal(poisoned)).await;
        };

        // Not tied to the driver cancel: `MqttClient::shutdown` cancels that too, but an
        // active session must stay up to drain. The write task sees `shutdown_notify`, drains
        // (bounded by the graceful budget) and only then stops the read task with
        // `read_cancel`; the supervisor cancels the rest.
        let read_cancel = StopSignal::new();
        let write_cancel = StopSignal::new();

        let control_tx = self.channels.control_tx.clone();
        let handoff = self.channels.handoff.clone();
        let generation = self.generation;

        #[cfg(test)]
        let read_stub_exit_rx = std::mem::replace(&mut self.channels.read_stub_exit_rx, mpsc::channel(1).1);
        #[cfg(test)]
        let write_stub_exit_rx = std::mem::replace(&mut self.channels.write_stub_exit_rx, mpsc::channel(1).1);
        let control_rx = std::mem::replace(
            &mut self.channels.control_rx,
            mpsc::channel(control_channel_capacity(self.options.receive_maximum)).1,
        );
        let inflight = std::mem::replace(
            &mut self.inflight,
            packet_id::InflightPots::new(self.options.receive_maximum),
        );

        // Without subscriptions to restore, Connected is published on the watch (never dropped
        // for readiness) before read/write spawn so session start cannot stall on a consumer.
        // Otherwise once the write task reports every one of them answered.
        // The link is up before anyone can see Connected: a fail-fast command issued on it
        // must be taken.
        let link_up = LinkUp::new(&self.channels.link_up);
        let (restore_ready, unannounced, mut announced) = if restoring {
            let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
            (Some(ready_tx), Some((ready_rx, session)), false)
        } else {
            let announced = self.announce(session);
            (None, None, announced)
        };

        // Read-join before DISCONNECT: write waits for this oneshot (fired when read drops).
        let (read_done_tx, read_done_rx) = tokio::sync::oneshot::channel();
        // Shared with write-task keepalive watchdog: stall skip + any-inbound liveness.
        let handoff_stalled = Arc::new(read::HandoffStall::default());

        let framed_write = write::SharedWriter::new(framed_write);
        let read_handle = tokio::spawn(read::run(
            read::ReadSession {
                cancel: read_cancel.clone(),
                generation,
                handoff_stalled: Arc::clone(&handoff_stalled),
                inbound_activity: Arc::clone(&inbound_activity),
                topic_aliases: inbound_topic_aliases,
                response_router: Arc::clone(&self.channels.response_router),
                stats: self.channels.stats.clone(),
                reauth: self
                    .channels
                    .reauth
                    .clone()
                    .map(|link| link.for_connection(broker_max_packet_size)),
                inbound_publish_ack_counter: self.options.bench_inbound_publish_ack_counter.clone(),
                receive_maximum: self.options.receive_maximum,
                resumed_session,
            },
            #[cfg(test)]
            read_stub_exit_rx,
            framed_read,
            handoff,
            control_tx,
            framed_write.clone(),
            read_done_tx,
        ));

        #[allow(
            clippy::expect_used,
            reason = "each session hands the receiver back; one lost with a panicked write task is replaced in `backoff_then_retry`"
        )]
        let mut command_rx = self
            .channels
            .command_rx
            .take()
            .expect("command receiver between sessions");
        let write_session = write::WriteSession {
            generation,
            keep_alive: Duration::from_secs(u64::from(keep_alive)),
            subscription_registry: Arc::clone(&self.subscription_registry),
            cancel: write_cancel.clone(),
            shutdown_notify: self.shutdown_notify.clone(),
            shutdown_timeout: self.options.shutdown_timeout,
            max_qos,
            retain_available,
            handoff_stalled,
            inbound_activity,
            bench_inbound_publish_ack_counter: self.options.bench_inbound_publish_ack_counter.clone(),
            session_carry: Some(Arc::clone(&self.session_carry)),
            resumable: !self.options.clean_start && session_expiry != 0,
            read_stop: read_cancel.clone(),
            outbound_topic_aliases,
            subscription_identifiers_available,
            filter_support,
            socket_written,
            stats: self.channels.stats.clone(),
            ack_timeout: self.options.ack_timeout,
            ack_stall_timeout: self
                .options
                .ack_stall_timeout
                .map(|timeout| timeout.max(self.options.ack_timeout)),
            will_on_drop: self
                .options
                .will_message
                .is_some()
                .then(|| Arc::clone(&self.channels.handles_dropped)),
            restore_ready,
            keep_alive_from: handshake_written,
        };
        // The task hands the command receiver back with its outcome.
        let write_handle = tokio::spawn(async move {
            let outcome = write::run(
                control_rx,
                &mut command_rx,
                #[cfg(test)]
                write_stub_exit_rx,
                framed_write,
                write_session,
                inflight,
                read_done_rx,
            )
            .await;
            (outcome, command_rx)
        });

        // The session tasks are spawned, so they would outlive this future if it were dropped
        // (a caller of `connect` aborting the driver): connected, sending, with the publishes
        // in flight never answered. Cancelling them on drop ends the session with it.
        let _end_session_on_drop = CancelOnDrop([read_cancel.clone(), write_cancel.clone()]);
        let mut command_rx = None;
        let (outcome, redirect, broker_reason) = {
            let supervise =
                Self::supervise_tasks(read_handle, write_handle, read_cancel, write_cancel, &mut command_rx);
            tokio::pin!(supervise);
            match unannounced {
                // A session that ends first never reports Connected: a sender dropped with the
                // write task disables the arm.
                Some((mut ready_rx, session)) => tokio::select! {
                    biased;
                    ended = &mut supervise => ended,
                    Ok(()) = &mut ready_rx => {
                        announced = self.announce(session);
                        supervise.await
                    }
                },
                None => supervise.await,
            }
        };
        self.channels.command_rx = command_rx;
        // Down before the session's end is reported: a fail-fast command then sees it.
        drop(link_up);
        self.channels.stats.outbound_window(0, 0);
        self.count_broker_refusal(&outcome, broker_reason);
        // The broker refused the client after its CONNACK (DISCONNECT 0x87) while subscriptions
        // were being restored: the cached credentials go, as in a running session.
        if !announced && matches!(outcome, ConnectionOutcome::Auth(AuthError::NotAuthorized { .. })) {
            self.invalidate_auth().await;
        }
        self.finish_session_or_redirect(outcome, announced, redirect).await
    }

    /// The session is up: `Connected` on the phase watch and to the lifecycle hook, and the
    /// session counted and timed from here. Not once `shutdown()` was asked for: that session
    /// only drains. Returns whether it was announced.
    fn announce(&mut self, session: SessionParams) -> bool {
        if self.cancel.is_cancelled() {
            return false;
        }
        self.notify_connected(self.generation.0, session);
        self.channels.stats.session_up();
        self.session_up_since = Some(Instant::now());
        true
    }

    /// Like [`Self::finish_session`], but a broker redirect that is followed starts the next
    /// connection at once, towards the referenced server (§4.11).
    async fn finish_session_or_redirect(
        &mut self,
        outcome: ConnectionOutcome,
        from_active_session: bool,
        redirect: Option<redirect::ServerRedirect>,
    ) -> SessionDisposition {
        let session_lasted = self.end_session_clock(from_active_session);
        if redirect::ends_streak(session_lasted) {
            self.redirects_in_row = 0;
        }
        if let Some(redirect) = redirect
            && self.follow_redirect(&redirect)
        {
            self.count_session_end(&outcome, from_active_session);
            // A redirecting CONNACK ended no session: the connect goes on, towards the other
            // server. Reporting it as a disconnect made `ClientBuilder::connect` give up on the
            // first connection instead of following.
            if from_active_session {
                self.notify_disconnected(outcome);
            }
            return self.backoff_then_retry(Duration::ZERO).await;
        }
        self.conclude_session(outcome, from_active_session, session_lasted)
            .await
    }

    /// How long the session that just ended was up (`None` if it never got ready), and the
    /// end of the reconnect streak if that was long enough. Taken once per session end, so a
    /// stale start time cannot count again.
    fn end_session_clock(&mut self, from_active_session: bool) -> Option<Duration> {
        let up_since = self.session_up_since.take();
        let session_lasted = up_since.filter(|_| from_active_session).map(|since| since.elapsed());
        if session_lasted.is_some_and(|lasted| lasted >= self.reconnect.stable_after()) {
            self.reconnect_attempt = 0;
            self.last_outcome = None;
        }
        session_lasted
    }

    /// One more attempt in a row, and the policy's delay for it.
    fn reconnect_delay(&mut self, outcome: &ConnectionOutcome, session_lasted: Option<Duration>) -> Option<Duration> {
        self.reconnect_attempt = self.reconnect_attempt.saturating_add(1);
        let same_in_row = match &self.last_outcome {
            Some((last, count)) if same_outcome(last, outcome) => count.saturating_add(1),
            _ => 1,
        };
        self.last_outcome = Some((outcome.clone(), same_in_row));
        let ctx = crate::client::ReconnectContext::new(self.reconnect_attempt, session_lasted).same_in_row(same_in_row);
        let delay = self.reconnect.delay_after(outcome, &ctx);
        match delay {
            Some(delay) => tracing::info!(
                outcome = outcome.category(),
                attempt = ctx.attempt,
                ?delay,
                "reconnecting"
            ),
            None => tracing::warn!(%outcome, attempt = ctx.attempt, "the reconnect policy gave up"),
        }
        delay
    }

    /// Points the next connection (0x9C) or every later one (0x9D) at the referenced server.
    /// `false` when following is off, the reference is unusable, or too many redirects came in
    /// a row.
    fn follow_redirect(&mut self, redirect: &redirect::ServerRedirect) -> bool {
        if !self.options.follow_server_redirects {
            return false;
        }
        if self.redirects_in_row >= redirect::MAX_REDIRECTS_IN_ROW {
            let reference = crate::util::printable(&redirect.reference, BROKER_TEXT_MAX);
            tracing::warn!(%reference, "too many redirects in a row; not following");
            return false;
        }
        let Some(target) = self.options.broker_url.redirected(&redirect.reference) else {
            let reference = crate::util::printable(&redirect.reference, BROKER_TEXT_MAX);
            tracing::warn!(%reference, "unusable Server Reference; not following");
            return false;
        };
        tracing::info!(
            host = target.host(),
            port = target.port(),
            permanent = redirect.permanent,
            "following broker redirect"
        );
        self.redirects_in_row += 1;
        if redirect.permanent {
            self.options.broker_url = target;
            self.redirect_once = None;
        } else {
            self.redirect_once = Some(target);
        }
        true
    }

    /// Emits `Disconnected`, applies reconnect policy, and decides whether to retry, for a
    /// connection that ended before its session came up.
    async fn finish_session(&mut self, outcome: ConnectionOutcome) -> SessionDisposition {
        self.session_up_since = None;
        self.conclude_session(outcome, false, None).await
    }

    /// Ends a connection, once it is known whether its session was up and for how long.
    async fn conclude_session(
        &mut self,
        outcome: ConnectionOutcome,
        from_active_session: bool,
        session_lasted: Option<Duration>,
    ) -> SessionDisposition {
        let outcome = match outcome {
            ConnectionOutcome::Shutdown(_) if self.handles_dropped() => {
                ConnectionOutcome::Shutdown(ShutdownError::ClientDropped)
            }
            outcome => outcome,
        };
        self.count_session_end(&outcome, from_active_session);
        self.redirects_in_row = 0;
        self.notify_disconnected(outcome.clone());

        let invalidate_credentials =
            matches!(&outcome, ConnectionOutcome::Auth(AuthError::NotAuthorized { .. })) && from_active_session;

        match &outcome {
            // A shutdown (requested, or cancelled before it could drain) ends the driver as asked.
            ConnectionOutcome::Shutdown(_) => SessionDisposition::Stop(Ok(())),
            ConnectionOutcome::Fatal(_) => SessionDisposition::Stop(Err(outcome)),
            ConnectionOutcome::Auth(_) => match self.reconnect_delay(&outcome, session_lasted) {
                None => {
                    if invalidate_credentials {
                        self.invalidate_auth().await;
                    }
                    SessionDisposition::Stop(Err(outcome))
                }
                Some(delay) => {
                    let disposition = self.backoff_then_retry(delay).await;
                    // Runs on every disposition, including a backoff cancelled by shutdown,
                    // so a rejected credential is never kept cached.
                    if invalidate_credentials {
                        self.invalidate_auth().await;
                    }
                    disposition
                }
            },
            ConnectionOutcome::Transport(_) | ConnectionOutcome::Protocol(_) => {
                match self.reconnect_delay(&outcome, session_lasted) {
                    None => SessionDisposition::Stop(Err(outcome)),
                    Some(delay) => self.backoff_then_retry(delay).await,
                }
            }
        }
    }

    /// The broker refused the client: drop cached credentials and authenticator material, each
    /// hook bounded by `connect_timeout`. A shutdown stops waiting for them, but only after a
    /// first poll, so a hook that just drops a cache still runs.
    async fn invalidate_auth(&self) {
        let invalidate = invalidate_rejected(
            &self.credentials,
            self.options.authenticator.as_ref(),
            self.options.connect_timeout,
        );
        tokio::select! {
            biased;
            () = invalidate => {}
            () = self.cancel.cancelled() => {}
        }
    }

    /// A lost session or a failed attempt for [`crate::MqttClient::stats`]; a shutdown is neither.
    fn count_session_end(&self, outcome: &ConnectionOutcome, from_active_session: bool) {
        if !matches!(outcome, ConnectionOutcome::Shutdown(_)) {
            self.channels.stats.session_ended(from_active_session);
        }
    }

    async fn backoff_then_retry(&mut self, delay: Duration) -> SessionDisposition {
        // A fresh control channel for the next session; the command channel only if a
        // panicked write task lost its receiver.
        self.channels.replenish_session_channels(
            self.options.command_channel_capacity.get(),
            control_channel_capacity(self.options.receive_maximum),
        );

        if self.cancel.is_cancelled() {
            return SessionDisposition::Stop(Ok(()));
        }
        if delay.is_zero() {
            return SessionDisposition::Retry;
        }

        tokio::select! {
            () = tokio::time::sleep(delay) => SessionDisposition::Retry,
            () = self.cancel.cancelled() => {
                SessionDisposition::Stop(Ok(()))
            }
        }
    }

    /// Waits for both session tasks; the write task's command receiver goes back into
    /// `command_rx` (left `None` if that task panicked).
    async fn supervise_tasks(
        read_handle: JoinHandle<ReadOutcome>,
        write_handle: JoinHandle<(WriteOutcome, CommandReceiver)>,
        read_cancel: StopSignal,
        write_cancel: StopSignal,
        command_rx: &mut Option<CommandReceiver>,
    ) -> (
        ConnectionOutcome,
        Option<redirect::ServerRedirect>,
        Option<BrokerDisconnect>,
    ) {
        tokio::pin!(read_handle);
        let write_handle = async {
            write_handle.await.map(|(outcome, receiver)| {
                *command_rx = Some(receiver);
                outcome
            })
        };
        tokio::pin!(write_handle);

        enum FirstResult {
            Read(Result<ReadOutcome, tokio::task::JoinError>),
            Write(Result<WriteOutcome, tokio::task::JoinError>),
        }

        let first = tokio::select! {
            read_result = read_handle.as_mut() => FirstResult::Read(read_result),
            write_result = write_handle.as_mut() => FirstResult::Write(write_result),
        };

        let redirect_of = |result: &Result<ReadOutcome, tokio::task::JoinError>| match result {
            Ok(ReadOutcome::BrokerDisconnect(disconnect)) => (
                redirect::ServerRedirect::from_disconnect(disconnect),
                Some((disconnect.reason_code, own_text(disconnect.reason_string.as_ref()))),
            ),
            _ => (None, None),
        };
        let (read_result, write_result) = match first {
            FirstResult::Read(read_result) => {
                write_cancel.cancel();
                (read_result, write_handle.as_mut().await)
            }
            FirstResult::Write(write_result) => {
                // A write that failed on the socket the broker is closing: the read task may
                // still have the broker's DISCONNECT to decode, and a cancel would drop it.
                // A link that broke both ways ends the read task as quickly.
                let write_failed = matches!(&write_result, Ok(WriteOutcome::Transport(_)));
                let read_result = if write_failed {
                    tokio::time::timeout(READ_GRACE_AFTER_WRITE_ERROR, read_handle.as_mut())
                        .await
                        .ok()
                } else {
                    None
                };
                read_cancel.cancel();
                let read_result = match read_result {
                    Some(read_result) => read_result,
                    None => read_handle.as_mut().await,
                };
                (read_result, write_result)
            }
        };
        if !Self::read_decides(&read_result, &write_result) {
            return (Self::map_write_outcome(write_result), None, None);
        }
        let (redirect, broker_reason) = redirect_of(&read_result);
        (Self::map_read_outcome(read_result), redirect, broker_reason)
    }

    /// Whether the read task's outcome ends the session rather than the write task's, whichever
    /// ended first. Only then do the broker's redirect and DISCONNECT reason count.
    fn read_decides(
        read: &Result<ReadOutcome, tokio::task::JoinError>,
        write: &Result<WriteOutcome, tokio::task::JoinError>,
    ) -> bool {
        match (read, write) {
            // A `shutdown()` drain ended the session; the read task was only cut off.
            (_, Ok(WriteOutcome::Shutdown)) => false,
            (Err(_), _) => true,
            (_, Err(_)) => false,
            // The task the other's end stopped knows nothing of its own.
            (Ok(ReadOutcome::Cancelled | ReadOutcome::WriteTaskGone), _) => false,
            (_, Ok(WriteOutcome::Cancelled)) => true,
            // The read task knows why the connection ends: that reason decides, not the write
            // error it caused on the closing socket, nor a broken acknowledgement the write task
            // came across meanwhile. A broker's DISCONNECT (a redirect, a takeover waits longer,
            // 0x87 drops the credentials), a refused re-authentication, an inbound sink the
            // application closed, which must stop the client rather than reconnect, or a
            // protocol violation of the broker.
            (
                Ok(
                    ReadOutcome::BrokerDisconnect(_)
                    | ReadOutcome::Auth(_)
                    | ReadOutcome::InboundSinkClosed
                    | ReadOutcome::Protocol(_),
                ),
                Ok(WriteOutcome::Transport(_) | WriteOutcome::Protocol(_) | WriteOutcome::BrokerViolation(_)),
            ) => true,
            _ => false,
        }
    }

    fn map_read_outcome(result: Result<ReadOutcome, tokio::task::JoinError>) -> ConnectionOutcome {
        match result {
            Ok(ReadOutcome::Cancelled) => ConnectionOutcome::Shutdown(ShutdownError::Cancelled),
            #[cfg(test)]
            Ok(ReadOutcome::StubExit) => ConnectionOutcome::Fatal(FatalError::Internal("test stub read exit".into())),
            Ok(ReadOutcome::InboundSinkClosed) => ConnectionOutcome::Fatal(FatalError::InboundSinkClosed),
            Ok(ReadOutcome::PeerClosed) => {
                ConnectionOutcome::Transport(TransportError::Connection("peer closed".into()))
            }
            Ok(ReadOutcome::WriteTaskGone) => {
                ConnectionOutcome::Fatal(FatalError::Internal("the write task dropped its channel".into()))
            }
            Ok(ReadOutcome::BrokerDisconnect(disconnect)) => map_broker_disconnect_outcome(&disconnect),
            Ok(ReadOutcome::Transport(error)) => ConnectionOutcome::Transport(error),
            Ok(ReadOutcome::Protocol(error)) => ConnectionOutcome::Protocol(error),
            Ok(ReadOutcome::Auth(error)) => ConnectionOutcome::Auth(error),
            Err(join_err) => ConnectionOutcome::Fatal(FatalError::Internal(crate::ErrorDetail::from_error(join_err))),
        }
    }

    fn map_write_outcome(result: Result<WriteOutcome, tokio::task::JoinError>) -> ConnectionOutcome {
        match result {
            Ok(WriteOutcome::Cancelled) => ConnectionOutcome::Shutdown(ShutdownError::Cancelled),
            Ok(WriteOutcome::Shutdown) => ConnectionOutcome::Shutdown(ShutdownError::Requested),
            #[cfg(test)]
            Ok(WriteOutcome::StubExit) => ConnectionOutcome::Fatal(FatalError::Internal("test stub write exit".into())),
            // Every client handle is gone.
            Ok(WriteOutcome::CommandChannelClosed) => ConnectionOutcome::Shutdown(ShutdownError::ClientDropped),
            Ok(WriteOutcome::ControlChannelClosed) => {
                ConnectionOutcome::Fatal(FatalError::Internal("the read task dropped its channel".into()))
            }
            Ok(WriteOutcome::Transport(error)) => ConnectionOutcome::Transport(error),
            Ok(WriteOutcome::Protocol(error) | WriteOutcome::BrokerViolation(error)) => {
                ConnectionOutcome::Protocol(error)
            }
            Err(join_err) => ConnectionOutcome::Fatal(FatalError::Internal(crate::ErrorDetail::from_error(join_err))),
        }
    }
}

/// Flags the transport sets for the session's watchdogs.
struct LinkActivity {
    /// Any bytes from the broker (see [`read::MarkActivity`]).
    inbound: Arc<std::sync::atomic::AtomicBool>,
    /// Bytes leaving the socket under TLS or WebSocket (see [`transport::MarkWritten`]).
    socket_written: Option<Arc<std::sync::atomic::AtomicBool>>,
    /// When the handshake last wrote to the broker (see [`transport::HandshakeProgress`]).
    handshake_written: Option<tokio::time::Instant>,
}

/// Races a dial against the driver cancel; `None` = cancelled.
async fn dial_or_cancel<T>(
    cancel: &CancellationToken,
    dial: impl Future<Output = Result<T, ConnectionOutcome>>,
) -> Option<Result<T, ConnectionOutcome>> {
    tokio::select! {
        result = dial => Some(result),
        () = cancel.cancelled() => None,
    }
}

/// Whether [`Connection::run`] should attempt another session after a disconnect.
enum SessionDisposition {
    /// Backoff elapsed (or zero delay) — start a new session.
    Retry,
    /// Driver finished; return this result to the caller.
    Stop(Result<(), ConnectionOutcome>),
}

/// The DISCONNECT that ends a connection the client closes: 0x04 Disconnect with Will Message
/// when `will_on_drop` (the last client handle was dropped and a Will is configured), as only
/// `shutdown()` discards the Will; 0x00 otherwise.
pub(crate) fn closing_reason(will_on_drop: bool) -> DisconnectReason {
    if will_on_drop {
        DisconnectReason::DisconnectWithWillMessage
    } else {
        DisconnectReason::NormalDisconnection
    }
}

/// Whether two outcomes count as the same for [`crate::ReconnectContext::same_in_row`]: the
/// peer's own wording (a proxy's reason phrase, a broker's Reason String) does not matter.
fn same_outcome(a: &ConnectionOutcome, b: &ConnectionOutcome) -> bool {
    use ConnectionOutcome::{Auth, Transport};
    match (a, b) {
        (
            Transport(TransportError::ProxyRefused { status: a, .. }),
            Transport(TransportError::ProxyRefused { status: b, .. }),
        ) => a == b,
        (
            Transport(TransportError::ConnectRefused { reason: a, .. }),
            Transport(TransportError::ConnectRefused { reason: b, .. }),
        ) => a == b,
        (
            Transport(TransportError::BrokerDisconnect { reason: a, .. }),
            Transport(TransportError::BrokerDisconnect { reason: b, .. }),
        ) => a == b,
        (Auth(AuthError::NotAuthorized { .. }), Auth(AuthError::NotAuthorized { .. }))
        | (Auth(AuthError::BadAuthenticationMethod { .. }), Auth(AuthError::BadAuthenticationMethod { .. })) => true,
        _ => a == b,
    }
}

/// Broker-supplied diagnostics for error messages: Reason String and Server Reference, with
/// control characters escaped (§5.4.9: they could drive a terminal or forge log lines).
pub(crate) fn broker_detail(reason_string: Option<&str>, server_reference: Option<&str>) -> String {
    let mut detail = String::new();
    if let Some(reason_string) = reason_string {
        detail.push_str(&format!(
            " ({})",
            crate::util::printable(reason_string, BROKER_TEXT_MAX)
        ));
    }
    if let Some(server_reference) = server_reference {
        detail.push_str(&format!(
            " [server reference: {}]",
            crate::util::printable(server_reference, BROKER_TEXT_MAX)
        ));
    }
    detail
}

/// The longest part of a broker's Reason String or Server Reference that goes into an error.
pub(crate) const BROKER_TEXT_MAX: usize = 512;

/// Ends the requests still waiting for a response when the driver stops (see [`Connection::run`]).
struct FailRequestsOnDrop(Arc<crate::request::ResponseRouter>);

impl Drop for FailRequestsOnDrop {
    fn drop(&mut self) {
        self.0.fail_all();
    }
}

/// Marks the link up while alive ([`ConnectionChannels::link_up`]); dropped when the session
/// ends, also when the driver is dropped.
struct LinkUp(Arc<std::sync::atomic::AtomicBool>);

impl LinkUp {
    fn new(link_up: &Arc<std::sync::atomic::AtomicBool>) -> Self {
        link_up.store(true, std::sync::atomic::Ordering::Release);
        Self(Arc::clone(link_up))
    }
}

impl Drop for LinkUp {
    fn drop(&mut self) {
        self.0.store(false, std::sync::atomic::Ordering::Release);
    }
}

/// Reports a session the dropped driver ended (see [`Connection::run`]) as `Disconnected`.
struct DisconnectedOnDrop {
    connected: Arc<std::sync::atomic::AtomicBool>,
    phase_tx: watch::Sender<SessionPhase>,
    lifecycle: Arc<dyn LifecycleHook>,
}

impl Drop for DisconnectedOnDrop {
    fn drop(&mut self) {
        // Only for a session still up: a driver that returned has said how it ended.
        if self.connected.swap(false, std::sync::atomic::Ordering::AcqRel) {
            let phase = SessionPhase::Disconnected(ConnectionOutcome::Shutdown(ShutdownError::Cancelled));
            self.phase_tx.send_replace(phase.clone());
            // Not while unwinding: the panic may have come from the hook, and a second one
            // here would abort the process.
            if !std::thread::panicking() {
                self.lifecycle.on_lifecycle(&phase);
            }
        }
    }
}

/// Cancels the session tasks when dropped; see `run_supervised_session`.
struct CancelOnDrop([StopSignal; 2]);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        for signal in &self.0 {
            signal.cancel();
        }
    }
}

/// The Reason Code and Reason String of a broker DISCONNECT that ended a session.
type BrokerDisconnect = (DisconnectReason, Option<ByteString>);

/// DISCONNECT Reason Codes a broker can send because of a PUBLISH it would not take; not
/// those about the connection as a whole (shutting down, session taken over, keep-alive,
/// redirects, administrative action).
fn refuses_publish(reason: DisconnectReason) -> bool {
    matches!(
        reason,
        DisconnectReason::UnspecifiedError
            | DisconnectReason::MalformedPacket
            | DisconnectReason::ProtocolError
            | DisconnectReason::ImplementationSpecificError
            | DisconnectReason::NotAuthorized
            | DisconnectReason::TopicNameInvalid
            | DisconnectReason::ReceiveMaximumExceeded
            | DisconnectReason::TopicAliasInvalid
            | DisconnectReason::PacketTooLarge
            | DisconnectReason::MessageRateTooHigh
            | DisconnectReason::QuotaExceeded
            | DisconnectReason::PayloadFormatInvalid
            | DisconnectReason::RetainNotSupported
            | DisconnectReason::QosNotSupported
    )
}

/// A copy of a broker text for an outcome: the decoded one shares the whole read buffer's
/// allocation, which an outcome kept in the session phase would pin.
pub(crate) fn own_text(text: Option<&ByteString>) -> Option<ByteString> {
    text.map(|text| ByteString::from(&**text))
}

/// Maps a broker DISCONNECT to a typed connection outcome.
pub(crate) fn map_broker_disconnect_outcome(disconnect: &Disconnect) -> ConnectionOutcome {
    let reason = disconnect.reason_code;
    match reason {
        DisconnectReason::NotAuthorized | DisconnectReason::BadAuthenticationMethod => {
            let reason_string = own_text(disconnect.reason_string.as_ref());
            ConnectionOutcome::Auth(if reason == DisconnectReason::NotAuthorized {
                AuthError::NotAuthorized { reason_string }
            } else {
                AuthError::BadAuthenticationMethod { reason_string }
            })
        }
        DisconnectReason::ProtocolError
        | DisconnectReason::MalformedPacket
        | DisconnectReason::TopicAliasInvalid
        | DisconnectReason::PacketTooLarge => {
            let detail = broker_detail(
                disconnect.reason_string.as_deref(),
                disconnect.server_reference.as_deref(),
            );
            ConnectionOutcome::Protocol(ProtocolError::Violation(detail!(
                "broker DISCONNECT: {reason:?}{detail}"
            )))
        }
        _ => ConnectionOutcome::Transport(TransportError::BrokerDisconnect {
            reason,
            reason_string: own_text(disconnect.reason_string.as_ref()),
            server_reference: own_text(disconnect.server_reference.as_ref()),
        }),
    }
}

#[cfg(test)]
pub(crate) mod test_support;

#[cfg(test)]
mod auth_tests;

#[cfg(test)]
mod io_mock_tests;

#[cfg(test)]
#[allow(
    clippy::box_default,
    clippy::manual_async_fn,
    reason = "test fixtures favour spelling things out"
)]
mod tests;

#[cfg(test)]
mod reconnect_tests;
