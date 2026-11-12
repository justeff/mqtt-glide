//! Per-connection subscription registry and Clean Start resubscribe.

use std::collections::HashMap;
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::RwLock;
use std::time::Duration;

use bytestring::ByteString;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_util::codec::{FramedRead, FramedWrite};
use tokio_util::sync::CancellationToken;

use super::packet_id::InflightPots;
use crate::ack::RefusedSubscription;
use crate::codec::v5::ToReasonCode;
use crate::codec::{
    DecodedFrame, Disconnect, DisconnectReasonCode, Packet, Subscribe, SubscribeAck, SubscribeAckReason,
    SubscriptionOptions, UnsubscribeAckReason, V5Codec, encode_publish_ack,
};
use crate::connection::session_policy::inbound_publish_policy;
use crate::error::{AppError, ConnectionOutcome, ProtocolError, ShutdownError, TransportError};
use crate::inbound_sink::InboundSink;
use crate::util::is_shared_subscription_filter;

/// Active topic filters + options remembered across reconnects (lives on [`super::Connection`]).
#[derive(Debug)]
pub(crate) struct SubscriptionRegistry {
    /// Filter → options, the Subscription Identifier it was subscribed with, and whether the
    /// broker refused to restore it.
    entries: HashMap<ByteString, Entry>,
    /// Behind [`crate::MqttClient::refused_subscriptions`]; republished on every change.
    refused_tx: watch::Sender<Vec<RefusedSubscription>>,
    /// Numbers the SUBSCRIBEs whose grants are recorded, in order.
    next_batch: u64,
}

#[derive(Debug)]
struct Entry {
    options: SubscriptionOptions,
    id: Option<NonZeroU32>,
    /// The SUBSCRIBE that granted it: restored together with the filters it came with.
    batch: u64,
    /// Last refusal while restoring it; retried until granted or unsubscribed.
    refused: Option<(SubscribeAckReason, Option<ByteString>)>,
}

impl Default for SubscriptionRegistry {
    fn default() -> Self {
        Self::new(watch::channel(Vec::new()).0)
    }
}

/// Filters granted by one SUBSCRIBE (so sharing its Subscription Identifier): re-issued as
/// one SUBSCRIBE again, which the broker took once already. Brokers cap the filters per
/// SUBSCRIBE (AWS IoT Core at 8), so the whole registry in one packet could be refused.
pub(crate) type ResubscribeGroup = (Option<NonZeroU32>, Vec<(ByteString, SubscriptionOptions)>);

impl SubscriptionRegistry {
    pub(crate) fn new(refused_tx: watch::Sender<Vec<RefusedSubscription>>) -> Self {
        Self {
            entries: HashMap::new(),
            refused_tx,
            next_batch: 0,
        }
    }

    /// Registers or replaces filters granted by the broker (no Subscription Identifier).
    #[cfg(test)]
    pub(crate) fn upsert(&mut self, filters: impl IntoIterator<Item = (ByteString, SubscriptionOptions)>) {
        self.upsert_with_id(filters, None);
    }

    /// Registers or replaces filters granted by one SUBSCRIBE with `id`.
    pub(crate) fn upsert_with_id(
        &mut self,
        filters: impl IntoIterator<Item = (ByteString, SubscriptionOptions)>,
        id: Option<NonZeroU32>,
    ) {
        let batch = self.next_batch;
        self.next_batch += 1;
        for (filter, options) in filters {
            self.entries.insert(
                filter,
                Entry {
                    options,
                    id,
                    batch,
                    refused: None,
                },
            );
        }
        self.publish_refused();
    }

    /// Removes filters after a successful UNSUBSCRIBE.
    pub(crate) fn remove(&mut self, filters: impl IntoIterator<Item = ByteString>) {
        for filter in filters {
            self.entries.remove(&filter);
        }
        self.publish_refused();
    }

    /// Flat snapshot (filter + options), for tests.
    #[cfg(test)]
    pub(crate) fn snapshot(&self) -> Vec<(ByteString, SubscriptionOptions)> {
        self.entries
            .iter()
            .map(|(filter, entry)| (filter.clone(), entry.options))
            .collect()
    }

    /// Snapshot grouped by the SUBSCRIBE that granted them, in the order they were granted.
    pub(crate) fn snapshot_grouped(&self) -> Vec<ResubscribeGroup> {
        self.grouped(|_| true)
    }

    /// Like [`Self::snapshot_grouped`], only the filters the broker refused to restore.
    pub(crate) fn refused_grouped(&self) -> Vec<ResubscribeGroup> {
        self.grouped(|entry| entry.refused.is_some())
    }

    pub(crate) fn has_refused(&self) -> bool {
        self.entries.values().any(|entry| entry.refused.is_some())
    }

    fn grouped(&self, keep: impl Fn(&Entry) -> bool) -> Vec<ResubscribeGroup> {
        let mut batches: std::collections::BTreeMap<u64, ResubscribeGroup> = std::collections::BTreeMap::new();
        for (filter, entry) in self.entries.iter().filter(|(_, entry)| keep(entry)) {
            batches
                .entry(entry.batch)
                .or_insert_with(|| (entry.id, Vec::new()))
                .1
                .push((filter.clone(), entry.options));
        }
        batches.into_values().collect()
    }

    /// Records the broker's answer to restoring `filters`: granted ones are active again,
    /// refused ones stay registered and are retried.
    ///
    /// `retry` (a SUBSCRIBE sent while the application could subscribe and unsubscribe too)
    /// only touches filters still waiting for a retry: one the application unsubscribed, or
    /// subscribed again with its own answer, is left as the application made it.
    pub(crate) fn apply_restore_ack(
        &mut self,
        filters: &[(ByteString, SubscriptionOptions)],
        reasons: &[SubscribeAckReason],
        reason_string: Option<&ByteString>,
        retry: bool,
    ) {
        for ((filter, _), reason) in filters.iter().zip(reasons) {
            let Some(entry) = self.entries.get_mut(filter) else {
                continue;
            };
            if retry && entry.refused.is_none() {
                continue;
            }
            if subscribe_reason_granted(*reason) {
                if entry.refused.take().is_some() {
                    tracing::info!(filter = %filter, "broker granted the refused subscription");
                }
            } else {
                tracing::warn!(
                    filter = %filter,
                    reason = ?reason,
                    reason_string = reason_string.map(|text| &**text),
                    "broker refused to restore a subscription; retrying on this connection"
                );
                entry.refused = Some((*reason, reason_string.cloned()));
            }
        }
        self.publish_refused();
    }

    /// Marks `filters` refused without asking the broker, with the reason it would give and
    /// `why` as the reason string; `false` when each was refused that way already.
    fn refuse_locally(&mut self, filters: &[(ByteString, SubscribeAckReason)], why: &'static str) -> bool {
        let mut changed = false;
        for (filter, reason) in filters {
            if let Some(entry) = self.entries.get_mut(filter) {
                let refused = Some((*reason, Some(ByteString::from_static(why))));
                changed |= entry.refused != refused;
                entry.refused = refused;
            }
        }
        self.publish_refused();
        changed
    }

    fn publish_refused(&self) {
        let mut refused: Vec<RefusedSubscription> = self
            .entries
            .iter()
            .filter_map(|(filter, entry)| {
                let (reason, reason_string) = entry.refused.as_ref()?;
                Some(RefusedSubscription {
                    filter: filter.clone(),
                    reason: *reason,
                    reason_string: reason_string.clone(),
                })
            })
            .collect();
        refused.sort_by(|a, b| a.filter.cmp(&b.filter));
        self.refused_tx.send_if_modified(|current| {
            let changed = *current != refused;
            if changed {
                *current = refused;
            }
            changed
        });
    }
}

/// First wait before asking again for refused subscriptions; doubles per attempt.
const RESTORE_RETRY_FIRST: Duration = if cfg!(test) {
    Duration::from_millis(50)
} else {
    Duration::from_secs(5)
};
/// Longest wait between two attempts.
const RESTORE_RETRY_MAX: Duration = if cfg!(test) {
    Duration::from_millis(400)
} else {
    Duration::from_secs(300)
};

/// Wait before retry `attempt` (0-based): doubling from [`RESTORE_RETRY_FIRST`] up to
/// [`RESTORE_RETRY_MAX`], of which a random half, so clients refused at the same moment (a
/// broker that drops every client of a changed role) do not keep retrying in lockstep.
pub(crate) fn restore_retry_delay(attempt: u32) -> Duration {
    let full = RESTORE_RETRY_FIRST
        .saturating_mul(1 << attempt.min(16))
        .min(RESTORE_RETRY_MAX);
    full.mul_f64(0.5 + crate::util::random_unit() / 2.0)
}

/// Returns whether a SUBACK reason code grants a subscription.
///
/// Connection QoS 2 is out of scope — only QoS 0/1 count as granted for the registry.
pub(crate) fn subscribe_reason_granted(reason: SubscribeAckReason) -> bool {
    matches!(
        reason,
        SubscribeAckReason::GrantedQos0 | SubscribeAckReason::GrantedQos1
    )
}

/// Snapshot filters for Clean Start resubscribe.
///
/// RwLock poison must surface as an error — never as an empty subscription list.
pub(crate) fn snapshot_for_resubscribe(
    registry: &RwLock<SubscriptionRegistry>,
) -> Result<Vec<ResubscribeGroup>, ConnectionOutcome> {
    registry
        .read()
        .map(|guard| guard.snapshot_grouped())
        .map_err(|_| ConnectionOutcome::Application(AppError::Internal("subscription registry lock poisoned".into())))
}

/// Applies per-filter SUBACK results to the registry (app-initiated subscribe only).
pub(crate) fn apply_subscribe_ack_to_registry(
    registry: &mut SubscriptionRegistry,
    filters: &[(ByteString, SubscriptionOptions)],
    id: Option<NonZeroU32>,
    reasons: &[SubscribeAckReason],
) {
    let granted: Vec<_> = filters
        .iter()
        .zip(reasons)
        .filter(|(_, reason)| subscribe_reason_granted(**reason))
        .map(|(filter, _)| filter.clone())
        .collect();
    if !granted.is_empty() {
        registry.upsert_with_id(granted, id);
    }
}

/// Removes the filters the broker no longer holds: unsubscribed, or never subscribed in its
/// session (No subscription existed, an UNSUBSCRIBE repeated or sent after a broker restart).
/// A refused UNSUBSCRIBE leaves the broker's subscription, and the filter stays.
pub(crate) fn apply_unsubscribe_ack_to_registry(
    registry: &mut SubscriptionRegistry,
    filters: &[ByteString],
    reasons: &[UnsubscribeAckReason],
) {
    let to_remove: Vec<_> = filters
        .iter()
        .zip(reasons.iter())
        .filter(|(_, reason)| reason.is_success())
        .map(|(filter, _)| filter.clone())
        .collect();
    registry.remove(to_remove);
}

/// Reason String of a subscription refused without asking the broker.
pub(crate) const NOT_OFFERED: &str = "not offered by the broker on this connection (CONNACK)";

/// The kinds of Topic Filter the broker accepts on this connection (CONNACK Wildcard and Shared
/// Subscription Available, both `true` when absent).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FilterSupport {
    pub(crate) wildcard: bool,
    pub(crate) shared: bool,
}

impl Default for FilterSupport {
    fn default() -> Self {
        Self {
            wildcard: true,
            shared: true,
        }
    }
}

/// Filters a broker refuses by its CONNACK: position in the request, filter, reason.
pub(crate) type Unsupported = Vec<(usize, ByteString, SubscribeAckReason)>;

impl FilterSupport {
    /// Splits `filters` into those this broker accepts and those it would refuse.
    pub(crate) fn split(
        self,
        filters: Vec<(ByteString, SubscriptionOptions)>,
    ) -> (Vec<(ByteString, SubscriptionOptions)>, Unsupported) {
        if self == Self::default() {
            return (filters, Vec::new());
        }
        let mut kept = Vec::with_capacity(filters.len());
        let mut refused = Vec::new();
        for (index, (filter, options)) in filters.into_iter().enumerate() {
            match self.refusal(&filter) {
                None => kept.push((filter, options)),
                Some(reason) => refused.push((index, filter, reason)),
            }
        }
        (kept, refused)
    }

    /// The SUBACK reason the broker would refuse `filter` with, if it would: it treats such a
    /// SUBSCRIBE as a Protocol Error and may close the connection over it (DISCONNECT 0xA2,
    /// 0x9E).
    pub(crate) fn refusal(self, filter: &str) -> Option<SubscribeAckReason> {
        let shared = is_shared_subscription_filter(filter);
        if shared && !self.shared {
            return Some(SubscribeAckReason::SharedSubscriptionNotSupported);
        }
        // `$share/{name}/{filter}`: the name holds no wildcard ([MQTT-4.8.2-2]).
        let topic = if shared {
            filter.splitn(3, '/').nth(2).unwrap_or_default()
        } else {
            filter
        };
        (!self.wildcard && topic.bytes().any(|byte| matches!(byte, b'+' | b'#')))
            .then_some(SubscribeAckReason::WildcardSubscriptionsNotSupported)
    }
}

/// Leaves out the filters this connection's broker does not accept; `refuse` also records them
/// as refused. Restoring one would end the connection, and every reconnect would restore it
/// again; a broker reached after a failover can announce less than the one that granted it.
pub(crate) fn without_unsupported(
    groups: Vec<ResubscribeGroup>,
    support: FilterSupport,
    registry: &RwLock<SubscriptionRegistry>,
    refuse: bool,
) -> Vec<ResubscribeGroup> {
    if support == FilterSupport::default() {
        return groups;
    }
    let mut refused = Vec::new();
    let groups = groups
        .into_iter()
        .filter_map(|(id, filters)| {
            let (kept, unsupported) = support.split(filters);
            refused.extend(unsupported.into_iter().map(|(_, filter, reason)| (filter, reason)));
            (!kept.is_empty()).then_some((id, kept))
        })
        .collect();
    if refuse
        && !refused.is_empty()
        && let Ok(mut registry) = registry.write()
        && registry.refuse_locally(&refused, NOT_OFFERED)
    {
        tracing::warn!(
            filters = ?refused.iter().map(|(filter, _)| filter).collect::<Vec<_>>(),
            "broker does not accept these subscriptions on this connection (CONNACK); not restored"
        );
    }
    groups
}

/// SUBSCRIBEs a resubscribe keeps waiting for their SUBACK at once.
const RESUBSCRIBE_WINDOW: usize = 10;

/// Splits restore SUBSCRIBEs so each fits the broker's Maximum Packet Size ([MQTT-3.2.2-15]),
/// which may be smaller than on the connection that granted them. A filter too long to fit
/// even alone cannot be restored on this connection: it is forgotten with a warning, so the
/// restore does not fail (and reconnect) over it again and again.
pub(crate) fn fit_to_packet_size(
    groups: Vec<ResubscribeGroup>,
    codec: &V5Codec,
    subscription_identifiers_available: bool,
    registry: &RwLock<SubscriptionRegistry>,
) -> Vec<ResubscribeGroup> {
    let fits = |id: Option<NonZeroU32>, filters: &[(ByteString, SubscriptionOptions)]| {
        codec.fits_outbound(&Packet::Subscribe(Subscribe {
            packet_id: NonZeroU16::MAX,
            id: id.filter(|_| subscription_identifiers_available),
            user_properties: Vec::new(),
            topic_filters: filters.to_vec(),
        }))
    };
    let mut fitted = Vec::with_capacity(groups.len());
    let mut unsendable = Vec::new();
    for (id, filters) in groups {
        if fits(id, &filters) {
            fitted.push((id, filters));
            continue;
        }
        let mut part = Vec::new();
        for filter in filters {
            part.push(filter);
            if fits(id, &part) {
                continue;
            }
            let filter = part.pop().expect("just pushed");
            if !part.is_empty() {
                fitted.push((id, std::mem::take(&mut part)));
            }
            if fits(id, std::slice::from_ref(&filter)) {
                part.push(filter);
            } else {
                unsendable.push(filter.0);
            }
        }
        if !part.is_empty() {
            fitted.push((id, part));
        }
    }
    // Kept and listed as refused, not forgotten: a later connection with a larger limit
    // restores it, and the application sees why its messages do not arrive meanwhile.
    let unsendable: Vec<_> = unsendable
        .into_iter()
        .map(|filter| (filter, SubscribeAckReason::UnspecifiedError))
        .collect();
    if !unsendable.is_empty()
        && let Ok(mut registry) = registry.write()
        && registry.refuse_locally(&unsendable, "too long for the broker's Maximum Packet Size")
    {
        tracing::warn!(
            filters = ?unsendable.iter().map(|(filter, _)| filter).collect::<Vec<_>>(),
            max_packet_size = codec.max_outbound_size(),
            "subscription too long for the broker's Maximum Packet Size; not restored on this connection"
        );
    }
    fitted
}

/// Re-issues prior SUBSCRIBE filters on a fresh session before read/write tasks start.
///
/// One SUBSCRIBE per earlier one (split where it no longer fits, see
/// [`fit_to_packet_size`]), up to [`RESUBSCRIBE_WINDOW`] unanswered at a time.
/// `cancel` must abort the wait. Inbound PUBLISH during the wait is delivered to `handoff`
/// (enqueue-before-ack PUBACK on the wire for QoS 1). A filter the broker refuses stays in
/// `registry` as refused, and the write task asks for it again; only a SUBACK that does not
/// answer the request (wrong reason count, none within `deadline` of the last one) ends the
/// connection.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resubscribe_pending<H: InboundSink, R, W>(
    framed_read: &mut FramedRead<R, V5Codec>,
    framed_write: &mut FramedWrite<W, V5Codec>,
    inflight: &mut InflightPots,
    registry: &RwLock<SubscriptionRegistry>,
    groups: Vec<ResubscribeGroup>,
    deadline: Duration,
    cancel: &CancellationToken,
    mut inbound: ResubscribeInbound<'_, H>,
) -> Result<(), ResubscribeFailure>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    if groups.iter().any(|(id, _)| id.is_some()) && !inbound.subscription_identifiers_available {
        // A broker that stopped offering identifiers must not get one (§3.2.2.3.12);
        // the subscription itself still matters more than the routing hint.
        tracing::warn!("broker no longer supports Subscription Identifiers; restoring without");
    }
    let groups = without_unsupported(groups, inbound.filter_support, registry, true);
    let groups = fit_to_packet_size(
        groups,
        framed_write.encoder(),
        inbound.subscription_identifiers_available,
        registry,
    );
    let mut groups = groups.into_iter();
    let mut waiting: HashMap<NonZeroU16, Vec<(ByteString, SubscriptionOptions)>> = HashMap::new();
    let mut ping = RestorePing::new(inbound.keep_alive);
    let result = async {
        loop {
            while waiting.len() < RESUBSCRIBE_WINDOW
                && let Some((id, filters)) = groups.next()
            {
                let packet_id = inflight.alloc_subscribe().map_err(|_| {
                    ConnectionOutcome::Protocol(ProtocolError::Violation("resubscribe packet id exhausted".into()))
                })?;
                waiting.insert(packet_id, filters.clone());
                let packet = Packet::Subscribe(Subscribe {
                    packet_id,
                    id: id.filter(|_| inbound.subscription_identifiers_available),
                    user_properties: Vec::new(),
                    topic_filters: filters,
                });
                // Open to shutdown too.
                tokio::select! {
                    () = cancel.cancelled() => {
                        return Err(ConnectionOutcome::Shutdown(ShutdownError::Cancelled).into());
                    }
                    sent = bounded_write(deadline, "SUBSCRIBE", framed_write.send(packet)) => {
                        sent?;
                        ping.wrote();
                    }
                }
            }
            if waiting.is_empty() {
                return Ok(());
            }
            let ack = tokio::select! {
                () = cancel.cancelled() => return Err(ConnectionOutcome::Shutdown(ShutdownError::Cancelled).into()),
                result = read_suback(framed_read, framed_write, &waiting, &mut inbound, &mut ping, deadline) => result?,
            };
            let filters = waiting
                .remove(&ack.packet_id)
                .expect("read_suback returns a waiting id");
            inflight.release_subscribe(ack.packet_id);
            if let Err(outcome) = validate_resubscribe_ack(&ack, filters.len()) {
                return Err(
                    refuse_packet(framed_write, DisconnectReasonCode::ProtocolError, outcome)
                        .await
                        .into(),
                );
            }
            registry
                .write()
                .map_err(|_| {
                    ConnectionOutcome::Application(AppError::Internal("subscription registry lock poisoned".into()))
                })?
                .apply_restore_ack(&filters, &ack.status, ack.reason_string.as_ref(), false);
        }
    }
    .await;
    for packet_id in waiting.into_keys() {
        inflight.release_subscribe(packet_id);
    }
    result
}

/// Why [`resubscribe_pending`] ended the connection.
#[derive(Debug)]
pub(crate) struct ResubscribeFailure {
    pub(crate) outcome: ConnectionOutcome,
    /// The broker ended it with a DISCONNECT, which may point at another server (§4.11).
    pub(crate) redirect: Option<super::redirect::ServerRedirect>,
}

impl From<ConnectionOutcome> for ResubscribeFailure {
    fn from(outcome: ConnectionOutcome) -> Self {
        Self {
            outcome,
            redirect: None,
        }
    }
}

/// Where PUBLISHes that arrive during the resubscribe wait go: the application sink, after
/// resolving Topic Aliases with the connection's alias state.
pub(crate) struct ResubscribeInbound<'a, H> {
    pub(crate) handoff: &'a H,
    /// Counters behind [`crate::MqttClient::stats`].
    pub(crate) stats: &'a crate::stats::Stats,
    pub(crate) topic_aliases: &'a mut super::topic_alias::InboundTopicAliases,
    /// CONNACK Subscription Identifiers Available.
    pub(crate) subscription_identifiers_available: bool,
    /// CONNACK Wildcard and Shared Subscription Available.
    pub(crate) filter_support: FilterSupport,
    /// Request/response routing (responses bypass the inbound sink).
    pub(crate) response_router: &'a crate::request::ResponseRouter,
    /// The connection's Keep Alive (zero: off); see [`RestorePing`].
    pub(crate) keep_alive: Duration,
}

/// Whether prior filters must be re-issued on a fresh session.
///
/// Clean Start discards any broker-side session ([MQTT-3.1.2-4] N/A applies), and a broker
/// answering `session_present = false` to a resume attempt proves it has no stored
/// subscriptions — in both cases the app-visible subscriptions only exist again after
/// re-SUBSCRIBE.
pub(crate) fn needs_resubscribe(clean_start: bool, session_present: bool) -> bool {
    clean_start || !session_present
}

/// Whether the broker's Session Present flag is consistent with local session state.
///
/// - [MQTT-3.2.2-2]: Clean Start = 1 requires Session Present = 0. A `1` is a broker bug;
///   reconnecting with Clean Start again will not help, so the driver must stop.
/// - [MQTT-3.2.2-4]: a client with no Session State must close when Session Present = 1.
///   A client that connects with Clean Start = 0 always holds Session State: whatever it has
///   in memory, which after a process restart is empty. A QoS 0/1 client's state is only its
///   unacknowledged outbound publishes, so an empty one is valid, and resuming the broker's
///   session (its subscriptions and queued messages) is what Clean Start = 0 asks for.
pub(crate) fn session_resume_consistent(clean_start: bool, session_present: bool) -> bool {
    !(clean_start && session_present)
}

/// Rejects an auto-resubscribe SUBACK that does not answer every filter.
///
/// [MQTT-3.8.4-6]: the SUBACK must carry one reason code per sent filter; an empty or
/// short status list is a protocol violation, not an implicit success. A refusal is an
/// answer: [`SubscriptionRegistry::apply_restore_ack`] keeps the filter for a retry.
fn validate_resubscribe_ack(ack: &SubscribeAck, expected_filters: usize) -> Result<(), ConnectionOutcome> {
    if ack.status.len() == expected_filters {
        Ok(())
    } else {
        Err(ConnectionOutcome::Protocol(ProtocolError::Violation(
            "auto-resubscribe SUBACK reason count did not match filters".into(),
        )))
    }
}

/// Reads until a SUBACK for one of the `waiting` SUBSCRIBEs arrives, within `deadline`. A
/// packet that is broken or has no place here ends the connection with the matching
/// DISCONNECT reason (§4.13); a broker DISCONNECT ends it as it would a running session.
///
/// Time spent waiting for room in a full inbound sink does not count against `deadline`: that
/// is the application's backpressure, not a broker that does not answer, and the read task
/// exempts it from its watchdog for the same reason.
async fn read_suback<H: InboundSink, R, W, V>(
    framed_read: &mut FramedRead<R, V5Codec>,
    framed_write: &mut FramedWrite<W, V5Codec>,
    waiting: &HashMap<NonZeroU16, V>,
    inbound: &mut ResubscribeInbound<'_, H>,
    ping: &mut RestorePing,
    deadline: Duration,
) -> Result<SubscribeAck, ResubscribeFailure>
where
    R: AsyncRead + Unpin + Send + 'static,
    W: AsyncWrite + Unpin + Send + 'static,
{
    let timer = tokio::time::sleep_until(crate::util::deadline_after(deadline));
    tokio::pin!(timer);
    loop {
        // `FramedRead::next` is cancel-safe: a frame half read stays buffered.
        let frame = tokio::select! {
            frame = framed_read.next() => frame,
            () = timer.as_mut() => {
                return Err(ConnectionOutcome::Protocol(ProtocolError::Violation(
                    "resubscribe SUBACK timeout".into(),
                ))
                .into());
            }
            () = tokio::time::sleep_until(ping.due), if ping.enabled() => {
                ping.send(framed_write).await?;
                continue;
            }
        };
        let (reason, outcome) = match frame {
            Some(Ok((DecodedFrame::Control(Packet::SubscribeAck(ack)), _))) if waiting.contains_key(&ack.packet_id) => {
                return Ok(ack);
            }
            Some(Ok((DecodedFrame::Control(Packet::SubscribeAck(_)), _))) => continue,
            // The answer to a PINGREQ sent while a full sink held the restore.
            Some(Ok((DecodedFrame::Control(Packet::PingResponse), _))) => continue,
            Some(Ok((DecodedFrame::Publish(packet), _))) => {
                let started = tokio::time::Instant::now();
                deliver_publish_during_resubscribe(framed_write, inbound, ping, deadline, packet).await?;
                let extended = crate::util::extend_deadline(timer.deadline(), started.elapsed());
                timer.as_mut().reset(extended);
                continue;
            }
            // The broker ends the connection: no DISCONNECT back ([MQTT-3.14.4-1] binds the
            // sender), and its reason decides the reconnect as in a running session (a session
            // taken over waits longer, a refusal is an auth failure, a redirect is followed).
            Some(Ok((DecodedFrame::Control(Packet::Disconnect(disconnect)), _))) => {
                return Err(ResubscribeFailure {
                    redirect: super::redirect::ServerRedirect::from_disconnect(&disconnect),
                    outcome: super::map_broker_disconnect_outcome(&disconnect),
                });
            }
            Some(Ok((DecodedFrame::Control(other), _))) => (
                DisconnectReasonCode::ProtocolError,
                ConnectionOutcome::Protocol(ProtocolError::Violation(format!(
                    "expected SUBACK during resubscribe, got {:?}",
                    other.packet_type()
                ))),
            ),
            Some(Err(crate::codec::DecodeError::Io(message))) => {
                return Err(ConnectionOutcome::Transport(TransportError::Connection(message.to_string())).into());
            }
            Some(Err(error)) => (
                error.to_reason_code(),
                ConnectionOutcome::Protocol(ProtocolError::Decode(error.to_string())),
            ),
            None => {
                return Err(ConnectionOutcome::Transport(TransportError::Connection(
                    "connection closed before resubscribe SUBACK".into(),
                ))
                .into());
            }
        };
        return Err(refuse_packet(framed_write, reason, outcome).await.into());
    }
}

/// Tells the broker why a packet it sent before the session runs ends the connection (§4.13:
/// the client SHOULD send DISCONNECT with the reason), then hands back `outcome`.
pub(crate) async fn refuse_packet<W>(
    framed_write: &mut FramedWrite<W, V5Codec>,
    reason: DisconnectReasonCode,
    outcome: ConnectionOutcome,
) -> ConnectionOutcome
where
    W: AsyncWrite + Unpin,
{
    let disconnect = framed_write.send(Packet::Disconnect(Disconnect::new(reason)));
    let _ = timeout(REFUSE_DISCONNECT_BUDGET, disconnect).await;
    outcome
}

/// Time a [`refuse_packet`] DISCONNECT may take; the connection is being dropped anyway.
const REFUSE_DISCONNECT_BUDGET: Duration = Duration::from_secs(1);

/// Delivers an inbound PUBLISH that arrives while waiting for auto-resubscribe SUBACK.
///
/// Shares [`inbound_publish_policy`] with the read task (alias / QoS 2 rejection). PUBACK is
/// written inline on the wire because `resubscribe_pending` runs before read/write tasks
/// start — there is no write task to consume `AckInboundPublish`.
async fn deliver_publish_during_resubscribe<H: InboundSink, W>(
    framed_write: &mut FramedWrite<W, V5Codec>,
    inbound: &mut ResubscribeInbound<'_, H>,
    ping: &mut RestorePing,
    write_budget: Duration,
    mut packet: crate::codec::PublishPacket,
) -> Result<(), ConnectionOutcome>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    if let Err(error) = inbound.topic_aliases.resolve(&mut packet) {
        let reason = super::topic_alias::disconnect_reason(&error);
        let outcome = ConnectionOutcome::Protocol(error);
        return Err(refuse_packet(framed_write, reason, outcome).await);
    }
    let puback_id = match inbound_publish_policy(&packet) {
        Ok(puback_id) => puback_id,
        Err(error) => {
            let outcome = ConnectionOutcome::Protocol(error);
            return Err(refuse_packet(framed_write, DisconnectReasonCode::ProtocolError, outcome).await);
        }
    };
    inbound.stats.publish_received(packet.meta.qos, packet.meta.dup);
    if let Some(message) = inbound
        .response_router
        .route(crate::codec::InboundMessage::from(packet))
    {
        let handed_off = inbound.handoff.send(message);
        tokio::pin!(handed_off);
        loop {
            tokio::select! {
                sent = &mut handed_off => {
                    if sent.is_err() {
                        return Err(ConnectionOutcome::Application(AppError::InboundSinkClosed));
                    }
                    break;
                }
                () = tokio::time::sleep_until(ping.due), if ping.enabled() => {
                    ping.send(framed_write).await?;
                }
            }
        }
    }
    // PUBACK only after successful handoff accept (enqueue-before-ack).
    if let Some(packet_id) = puback_id {
        let max_out = framed_write.encoder().max_outbound_size();
        encode_publish_ack(packet_id, max_out, framed_write.write_buffer_mut()).map_err(map_resubscribe_send_error)?;
        bounded_write(write_budget, "PUBACK", framed_write.flush()).await?;
        ping.wrote();
    }
    Ok(())
}

/// Keep Alive while subscriptions are restored, before the write task runs: one PINGREQ
/// when nothing was written for `keep_alive` ([MQTT-3.1.2-22]), across the whole restore. A
/// timer per delivered message would never fire while a slow sink takes QoS 0 messages
/// just under `keep_alive` apart, and the broker would close the silent client.
struct RestorePing {
    keep_alive: Duration,
    due: tokio::time::Instant,
}

impl RestorePing {
    fn new(keep_alive: Duration) -> Self {
        Self {
            keep_alive,
            due: crate::util::deadline_after(keep_alive),
        }
    }

    /// Zero Keep Alive turns the mechanism off.
    fn enabled(&self) -> bool {
        !self.keep_alive.is_zero()
    }

    /// Something went out: the next PINGREQ is due a Keep Alive from now.
    fn wrote(&mut self) {
        self.due = crate::util::deadline_after(self.keep_alive);
    }

    async fn send<W>(&mut self, framed_write: &mut FramedWrite<W, V5Codec>) -> Result<(), ConnectionOutcome>
    where
        W: AsyncWrite + Unpin,
    {
        bounded_write(self.keep_alive, "PINGREQ", framed_write.send(Packet::PingRequest)).await?;
        self.wrote();
        Ok(())
    }
}

/// A write while subscriptions are restored, bounded by `budget`: a broker that stops reading
/// must not hold the connect for good.
async fn bounded_write(
    budget: Duration,
    what: &str,
    write: impl Future<Output = Result<(), crate::codec::EncodeError>>,
) -> Result<(), ConnectionOutcome> {
    timeout(budget, write)
        .await
        .map_err(|_elapsed| {
            ConnectionOutcome::Transport(TransportError::Connection(format!(
                "resubscribe {what} not written within {budget:?}"
            )))
        })?
        .map_err(map_resubscribe_send_error)
}

fn map_resubscribe_send_error(error: crate::codec::EncodeError) -> ConnectionOutcome {
    match error {
        crate::codec::EncodeError::Io(message) => {
            ConnectionOutcome::Transport(TransportError::Connection(message.to_string()))
        }
        other => ConnectionOutcome::Protocol(ProtocolError::Violation(other.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use rstest::rstest;

    use super::*;
    use crate::codec::QoS;

    #[test]
    fn subscribe_ack_registry_only_records_granted_filters() {
        let mut registry = SubscriptionRegistry::default();
        let opts = SubscriptionOptions::default();
        apply_subscribe_ack_to_registry(
            &mut registry,
            &[
                (ByteString::from_static("ok"), opts),
                (ByteString::from_static("denied"), opts),
            ],
            None,
            &[SubscribeAckReason::GrantedQos1, SubscribeAckReason::NotAuthorized],
        );
        let snap = registry.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(&*snap[0].0, "ok");
    }

    /// Only a filter the broker still holds survives an UNSUBACK: one it had no subscription
    /// for is gone too, or the next reconnect would subscribe to it again.
    #[test]
    fn unsubscribe_ack_keeps_only_filters_the_broker_still_holds() {
        let mut registry = SubscriptionRegistry::default();
        let filters = ["gone", "never", "refused"].map(ByteString::from_static);
        registry.upsert(filters.clone().map(|filter| (filter, SubscriptionOptions::default())));
        apply_unsubscribe_ack_to_registry(
            &mut registry,
            &filters,
            &[
                UnsubscribeAckReason::Success,
                UnsubscribeAckReason::NoSubscriptionExisted,
                UnsubscribeAckReason::NotAuthorized,
            ],
        );
        let snap = registry.snapshot();
        assert_eq!(snap.len(), 1);
        assert_eq!(&*snap[0].0, "refused");
    }

    /// A refused restore keeps the filter (it is retried) and lists it; a later grant clears it.
    #[test]
    fn restore_refusal_is_kept_listed_and_cleared_by_a_grant() {
        let (tx, rx) = watch::channel(Vec::new());
        let mut registry = SubscriptionRegistry::new(tx);
        let opts = SubscriptionOptions::default();
        let filters = [
            (ByteString::from_static("ok"), opts),
            (ByteString::from_static("denied"), opts),
        ];
        registry.upsert(filters.clone());

        let reason_string = ByteString::from_static("ACL");
        registry.apply_restore_ack(
            &filters,
            &[SubscribeAckReason::GrantedQos0, SubscribeAckReason::NotAuthorized],
            Some(&reason_string),
            false,
        );
        assert_eq!(registry.snapshot().len(), 2, "a refused filter stays registered");
        assert_eq!(
            *rx.borrow(),
            vec![RefusedSubscription {
                filter: "denied".into(),
                reason: SubscribeAckReason::NotAuthorized,
                reason_string: Some(reason_string),
            }]
        );
        let retry = registry.refused_grouped();
        assert_eq!(retry.len(), 1);
        assert_eq!(&*retry[0].1[0].0, "denied", "only the refused filter is retried");

        registry.apply_restore_ack(&filters[1..], &[SubscribeAckReason::GrantedQos0], None, true);
        assert!(rx.borrow().is_empty());
        assert!(!registry.has_refused());
    }

    /// A retry answer must not undo what the application did meanwhile: an unsubscribed
    /// filter stays gone, a re-subscribed (granted) one stays active.
    #[test]
    fn restore_retry_ack_leaves_filters_the_application_changed() {
        let (tx, rx) = watch::channel(Vec::new());
        let mut registry = SubscriptionRegistry::new(tx);
        let opts = SubscriptionOptions::default();
        let filters = [
            (ByteString::from_static("gone"), opts),
            (ByteString::from_static("again"), opts),
        ];
        registry.upsert(filters.clone());
        let refused = [SubscribeAckReason::NotAuthorized, SubscribeAckReason::NotAuthorized];
        registry.apply_restore_ack(&filters, &refused, None, false);
        assert_eq!(rx.borrow().len(), 2);

        registry.remove([ByteString::from_static("gone")]);
        registry.upsert([(ByteString::from_static("again"), opts)]);
        assert!(
            rx.borrow().is_empty(),
            "unsubscribe and a granted subscribe clear the list"
        );

        registry.apply_restore_ack(&filters, &refused, None, true);
        assert!(rx.borrow().is_empty(), "the late retry answer changes nothing");
        assert_eq!(registry.snapshot().len(), 1, "the unsubscribed filter is not re-added");
    }

    /// Wildcards count in the filter of a shared subscription, not in its share name.
    #[test]
    fn filter_support_names_the_refusal_the_broker_would_give() {
        let none = FilterSupport {
            wildcard: false,
            shared: false,
        };
        let no_wildcards = FilterSupport {
            wildcard: false,
            shared: true,
        };
        assert_eq!(FilterSupport::default().refusal("a/#"), None);
        assert_eq!(none.refusal("a/b"), None);
        assert_eq!(
            none.refusal("a/+/c"),
            Some(SubscribeAckReason::WildcardSubscriptionsNotSupported)
        );
        assert_eq!(
            none.refusal("$share/g/a/b"),
            Some(SubscribeAckReason::SharedSubscriptionNotSupported)
        );
        assert_eq!(no_wildcards.refusal("$share/g/a/b"), None);
        assert_eq!(
            no_wildcards.refusal("$share/g/a/#"),
            Some(SubscribeAckReason::WildcardSubscriptionsNotSupported)
        );
    }

    /// Doubling from the first delay up to the cap, each wait between half and all of it.
    #[test]
    fn restore_retry_delay_doubles_up_to_the_cap() {
        for attempt in 0..40 {
            let full = RESTORE_RETRY_FIRST
                .saturating_mul(1 << attempt.min(16))
                .min(RESTORE_RETRY_MAX);
            let delay = restore_retry_delay(attempt);
            assert!(
                delay >= full / 2 && delay <= full,
                "attempt {attempt}: {delay:?} of {full:?}"
            );
        }
        assert!(restore_retry_delay(40) >= RESTORE_RETRY_MAX / 2);
    }

    /// Connection does not support QoS 2 — GrantedQos2 must not count as granted.
    #[test]
    fn subscribe_reason_granted_rejects_qos2() {
        assert!(
            subscribe_reason_granted(SubscribeAckReason::GrantedQos0),
            "GrantedQos0 must count as granted"
        );
        assert!(
            subscribe_reason_granted(SubscribeAckReason::GrantedQos1),
            "GrantedQos1 must count as granted"
        );
        assert!(
            !subscribe_reason_granted(SubscribeAckReason::GrantedQos2),
            "GrantedQos2 must not count as granted (no QoS2 Connection)"
        );
        assert!(!subscribe_reason_granted(SubscribeAckReason::NotAuthorized));
    }

    /// [MQTT-4.1.0-1] The subscriptions of the Session State survive everything else the open
    /// connection does to them: other SUBSCRIBEs and UNSUBSCRIBEs, a refused re-SUBSCRIBE, a
    /// refused UNSUBSCRIBE and a refused restore all leave the granted filter, with its options
    /// and Subscription Identifier, in place for the next resubscribe. Only the broker
    /// confirming its UNSUBSCRIBE removes it.
    #[test]
    fn session_subscription_state_retained_until_explicit_remove() {
        let mut registry = SubscriptionRegistry::default();
        let keep = ByteString::from_static("active/topic");
        let other = ByteString::from_static("other/topic");
        let opts = SubscriptionOptions {
            qos: QoS::AtLeastOnce,
            no_local: true,
            ..SubscriptionOptions::default()
        };
        let id = NonZeroU32::new(7);
        let kept = || vec![(id, vec![(keep.clone(), opts)])];

        apply_subscribe_ack_to_registry(
            &mut registry,
            &[(keep.clone(), opts)],
            id,
            &[SubscribeAckReason::GrantedQos1],
        );
        assert_eq!(registry.snapshot_grouped(), kept());

        apply_subscribe_ack_to_registry(
            &mut registry,
            &[(other.clone(), SubscriptionOptions::default())],
            None,
            &[SubscribeAckReason::GrantedQos0],
        );
        apply_subscribe_ack_to_registry(
            &mut registry,
            &[(keep.clone(), SubscriptionOptions::default())],
            None,
            &[SubscribeAckReason::NotAuthorized],
        );
        apply_unsubscribe_ack_to_registry(
            &mut registry,
            &[keep.clone(), other.clone()],
            &[UnsubscribeAckReason::NotAuthorized, UnsubscribeAckReason::Success],
        );
        assert_eq!(
            registry.snapshot_grouped(),
            kept(),
            "other subscribes and unsubscribes, and refused ones, must not discard the subscription"
        );

        registry.apply_restore_ack(
            &[(keep.clone(), opts)],
            &[SubscribeAckReason::NotAuthorized],
            None,
            false,
        );
        assert_eq!(
            registry.snapshot_grouped(),
            kept(),
            "a refused restore keeps the subscription for the retry"
        );

        apply_unsubscribe_ack_to_registry(
            &mut registry,
            std::slice::from_ref(&keep),
            &[UnsubscribeAckReason::Success],
        );
        assert!(registry.snapshot_grouped().is_empty());
    }

    /// Auto-resubscribe SUBACK must carry one granted reason per sent filter
    /// ([MQTT-3.8.4-6]); empty or short status lists are protocol violations.
    #[rstest]
    #[case::all_granted(vec![SubscribeAckReason::GrantedQos1], 1, true)]
    #[case::empty_status(vec![], 1, false)]
    #[case::short_status(vec![SubscribeAckReason::GrantedQos0], 2, false)]
    #[case::extra_reasons(vec![SubscribeAckReason::GrantedQos0, SubscribeAckReason::GrantedQos1], 1, false)]
    #[case::not_authorized(vec![SubscribeAckReason::NotAuthorized], 1, true)]
    fn resubscribe_ack_validation(
        #[case] status: Vec<SubscribeAckReason>,
        #[case] expected_filters: usize,
        #[case] expect_ok: bool,
    ) {
        use crate::codec::SubscribeAck;
        use std::num::NonZeroU16;

        let ack = SubscribeAck {
            packet_id: NonZeroU16::new(1).unwrap(),
            properties: Vec::new(),
            reason_string: None,
            status,
        };
        assert_eq!(validate_resubscribe_ack(&ack, expected_filters).is_ok(), expect_ok);
    }

    /// `clean_start = false` with `session_present = false` must resubscribe — the broker
    /// proved it holds no session, so skipping the re-SUBSCRIBE would silently lose the
    /// app-visible subscriptions.
    #[rstest]
    #[case::clean_start_discards(true, false, true)]
    #[case::clean_start_even_if_present(true, true, true)]
    #[case::resumed_session_kept(false, true, false)]
    #[case::lost_session_rebuilt(false, false, true)]
    fn resubscribe_decision(#[case] clean_start: bool, #[case] session_present: bool, #[case] expected: bool) {
        assert_eq!(needs_resubscribe(clean_start, session_present), expected);
    }

    /// Session Present consistency: Clean Start forbids Present=1; Clean Start 0 accepts both.
    #[rstest]
    #[case::clean_start_rejects_present(true, true, false)]
    #[case::clean_start_ok(true, false, true)]
    #[case::resume(false, true, true)]
    #[case::no_session_on_broker(false, false, true)]
    fn session_resume_consistency(#[case] clean_start: bool, #[case] session_present: bool, #[case] expected: bool) {
        assert_eq!(session_resume_consistent(clean_start, session_present), expected);
    }

    /// registry poison must not silently become "no subscriptions".
    #[test]
    fn registry_poison_does_not_yield_empty_snapshot() {
        let registry = RwLock::new(SubscriptionRegistry::default());
        {
            let mut guard = registry.write().expect("write");
            guard.upsert([(
                ByteString::from_static("poison/topic"),
                SubscriptionOptions {
                    qos: QoS::AtLeastOnce,
                    ..SubscriptionOptions::default()
                },
            )]);
        }
        let _ = catch_unwind(AssertUnwindSafe(|| {
            let _guard = registry.write().expect("write for poison");
            panic!("poison registry");
        }));
        assert!(registry.read().is_err(), "precondition: registry lock is poisoned");

        let result = snapshot_for_resubscribe(&registry);
        assert!(
            matches!(
                result,
                Err(ConnectionOutcome::Application(AppError::Internal(ref message)))
                    if message.contains("poisoned")
            ),
            "poisoned registry must surface as AppError::Internal, not TaskJoin/empty; got {result:?}"
        );
    }

    /// Restoring many subscriptions keeps at most [`RESUBSCRIBE_WINDOW`] SUBSCRIBEs waiting
    /// for their SUBACK; the rest wait for an answer.
    #[tokio::test]
    async fn resubscribe_keeps_at_most_a_window_of_subscribes_unanswered() {
        let (client_end, broker_end) = tokio::io::duplex(64 * 1024);
        let (read_half, write_half) = tokio::io::split(client_end);
        let mut framed_read = FramedRead::new(read_half, V5Codec::with_max_packet_size(0));
        let mut framed_write = FramedWrite::new(write_half, V5Codec::with_max_packet_size(0));
        let mut inflight = InflightPots::new(NonZeroU16::new(8).expect("nz"));
        let registry = RwLock::new(SubscriptionRegistry::default());
        let groups: Vec<ResubscribeGroup> = (0..RESUBSCRIBE_WINDOW + 2)
            .map(|i| {
                (
                    None,
                    vec![(ByteString::from(format!("f/{i}")), SubscriptionOptions::default())],
                )
            })
            .collect();
        let (handoff, _handoff_rx) = flume::bounded::<crate::codec::InboundMessage>(1);
        let stats = crate::stats::Stats::default();
        let mut topic_aliases = super::super::topic_alias::InboundTopicAliases::new(0);
        let response_router = crate::request::ResponseRouter::default();

        // The broker never answers, so the wait times out once the window is full.
        let result = resubscribe_pending(
            &mut framed_read,
            &mut framed_write,
            &mut inflight,
            &registry,
            groups,
            Duration::from_millis(50),
            &CancellationToken::new(),
            ResubscribeInbound {
                handoff: &handoff,
                stats: &stats,
                topic_aliases: &mut topic_aliases,
                subscription_identifiers_available: false,
                filter_support: FilterSupport::default(),
                response_router: &response_router,
                keep_alive: Duration::ZERO,
            },
        )
        .await;
        assert!(
            matches!(
                result,
                Err(ResubscribeFailure {
                    outcome: ConnectionOutcome::Protocol(_),
                    ..
                })
            ),
            "{result:?}"
        );
        drop((framed_read, framed_write));

        let mut broker = FramedRead::new(broker_end, V5Codec::with_max_packet_size(0));
        let mut subscribes = 0;
        while let Some(Ok((frame, _))) = broker.next().await {
            if matches!(frame, DecodedFrame::Control(Packet::Subscribe(_))) {
                subscribes += 1;
            }
        }
        assert_eq!(subscribes, RESUBSCRIBE_WINDOW);
    }

    fn filter(name: &str) -> (ByteString, SubscriptionOptions) {
        (ByteString::from(name), SubscriptionOptions::default())
    }

    /// A restore SUBSCRIBE over the broker's (now smaller) Maximum Packet Size is split, in
    /// order and with its Subscription Identifier; a filter that cannot fit alone is left out
    /// and listed as refused instead of failing every restore ([MQTT-3.2.2-15]), and kept for
    /// a connection that takes it.
    #[test]
    fn restore_subscribes_are_split_to_the_packet_size() {
        let long = "l".repeat(100);
        let filters = vec![
            filter("f/aaaaaaaaaaaaaa"),
            filter("f/bbbbbbbbbbbbbb"),
            filter(&long),
            filter("f/cccccccccccccc"),
        ];
        let registry = RwLock::new(SubscriptionRegistry::default());
        registry.write().unwrap().upsert(filters.clone());
        // One filter of 16 bytes makes a 24-byte SUBSCRIBE; two make 43.
        let codec = V5Codec::new(0, 30);
        let id = NonZeroU32::new(7);

        let fitted = fit_to_packet_size(vec![(id, filters.clone())], &codec, false, &registry);
        assert_eq!(
            fitted,
            vec![
                (id, vec![filters[0].clone()]),
                (id, vec![filters[1].clone()]),
                (id, vec![filters[3].clone()]),
            ]
        );
        let kept: Vec<_> = registry
            .read()
            .unwrap()
            .snapshot()
            .into_iter()
            .map(|(f, _)| f)
            .collect();
        assert_eq!(kept.len(), 4, "the long filter is kept for a later connection");
        let refused = registry.read().unwrap().refused_grouped();
        assert_eq!(refused.len(), 1);
        assert_eq!(&*refused[0].1[0].0, long.as_str(), "and listed as refused");

        let roomy = V5Codec::new(0, 0);
        let whole = vec![(id, filters[..2].to_vec())];
        assert_eq!(fit_to_packet_size(whole.clone(), &roomy, true, &registry), whole);
    }

    /// End to end: the split SUBSCRIBEs each fit, and the restore succeeds.
    #[tokio::test]
    async fn resubscribe_sends_split_subscribes_that_fit() {
        let (client_end, broker_end) = tokio::io::duplex(64 * 1024);
        let (read_half, write_half) = tokio::io::split(client_end);
        let mut framed_read = FramedRead::new(read_half, V5Codec::with_max_packet_size(0));
        let mut framed_write = FramedWrite::new(write_half, V5Codec::new(0, 30));
        let mut inflight = InflightPots::new(NonZeroU16::new(8).expect("nz"));
        let filters = vec![filter("f/aaaaaaaaaaaaaa"), filter("f/bbbbbbbbbbbbbb")];
        let registry = RwLock::new(SubscriptionRegistry::default());
        registry.write().unwrap().upsert(filters.clone());

        let broker = tokio::spawn(async move {
            let (read_half, write_half) = tokio::io::split(broker_end);
            let mut broker_read = FramedRead::new(read_half, V5Codec::with_max_packet_size(0));
            let mut broker_write = FramedWrite::new(write_half, V5Codec::with_max_packet_size(0));
            let mut sizes = Vec::new();
            while sizes.len() < 2 {
                let Some(Ok((DecodedFrame::Control(Packet::Subscribe(sub)), remaining_length))) =
                    broker_read.next().await
                else {
                    continue;
                };
                // Type byte and a one-byte Remaining Length in front of the body.
                sizes.push(2 + remaining_length);
                let ack = SubscribeAck {
                    packet_id: sub.packet_id,
                    properties: Vec::new(),
                    reason_string: None,
                    status: vec![SubscribeAckReason::GrantedQos1; sub.topic_filters.len()],
                };
                broker_write.send(Packet::SubscribeAck(ack)).await.expect("suback");
            }
            sizes
        });

        let (handoff, _handoff_rx) = flume::bounded::<crate::codec::InboundMessage>(1);
        let stats = crate::stats::Stats::default();
        let mut topic_aliases = super::super::topic_alias::InboundTopicAliases::new(0);
        let response_router = crate::request::ResponseRouter::default();
        resubscribe_pending(
            &mut framed_read,
            &mut framed_write,
            &mut inflight,
            &registry,
            vec![(None, filters)],
            Duration::from_secs(5),
            &CancellationToken::new(),
            ResubscribeInbound {
                handoff: &handoff,
                stats: &stats,
                topic_aliases: &mut topic_aliases,
                subscription_identifiers_available: false,
                filter_support: FilterSupport::default(),
                response_router: &response_router,
                keep_alive: Duration::ZERO,
            },
        )
        .await
        .expect("restored");
        let sizes = broker.await.expect("broker");
        assert!(sizes.iter().all(|&size| size <= 30), "{sizes:?}");
    }
}
