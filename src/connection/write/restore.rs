//! Asking the broker for remembered subscriptions on a live connection: all of them when it
//! holds none (Clean Start, or a session it no longer has), and again, with backoff, the ones
//! it refused.
//!
//! The driver reports `Connected` once every remembered subscription was answered by this
//! connection's broker, granted or refused ([`Restore::new`]'s `ready`); publishes and the
//! application's requests flow meanwhile. A refusal (an ACL revoked meanwhile, a quota) is an answer, so the connection stays up and
//! the write task asks again on it, until the broker grants the filter or the application
//! unsubscribes. The driver's SUBSCRIBEs go out at most [`RESUBSCRIBE_WINDOW`] at a time, and
//! never for a filter that an application SUBSCRIBE or UNSUBSCRIBE still in flight names:
//! sent behind it, the old state would undo the application's. A SUBSCRIBE the broker does
//! not answer within the ack timeout, not counting time in which the client held the answer
//! up, ends the connection like any missing acknowledgement.

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::AtomicU32;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use bytestring::ByteString;
use tokio::io::AsyncWrite;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio_util::codec::FramedWrite;

use crate::codec::{Packet, Subscribe, V5Codec};
use crate::connection::packet_id::InflightPots;
use crate::connection::read::HandoffStall;
use crate::connection::subscriptions::{
    FilterSupport, ResubscribeGroup, SubscriptionRegistry, fit_to_packet_size, restore_retry_delay, without_unsupported,
};

use super::ack_watch::HoldUp;
use super::io::{FlushAbort, feed_packet, flush_before_feed, flush_writes};
use super::{PendingSubscribe, SubUnsubWaiters, WriteOutcome};

/// The driver's SUBSCRIBEs waiting for their SUBACK at once.
pub(super) const RESUBSCRIBE_WINDOW: usize = 10;

/// How soon a restore held back by taken Packet Identifiers looks again.
const IDS_RECHECK: Duration = Duration::from_millis(100);

/// What [`Restore`] works with, lent by the write task.
pub(super) struct RestoreIo<'a, W> {
    pub(super) framed: &'a mut FramedWrite<W, V5Codec>,
    pub(super) inflight: &'a mut InflightPots,
    pub(super) waiters: &'a mut SubUnsubWaiters,
    pub(super) registry: &'a Arc<RwLock<SubscriptionRegistry>>,
    pub(super) flush_abort: FlushAbort<'a>,
    pub(super) handoff: &'a HandoffStall,
    pub(super) blocked_progress: &'a AtomicU32,
}

/// The driver's own SUBSCRIBEs on one connection.
pub(super) struct Restore {
    /// Fired once nothing remembered waits for this broker's answer; `None` once fired, or
    /// when the driver did not wait.
    ready: Option<oneshot::Sender<()>>,
    /// The subscriptions this broker has not answered are queued at the first look.
    started: bool,
    /// SUBSCRIBEs to send, already fitted to what this connection's broker takes.
    queue: VecDeque<ResubscribeGroup>,
    /// Filters held back while an application request in flight names them.
    deferred: Vec<ResubscribeGroup>,
    /// The driver's SUBSCRIBEs in flight at the last count.
    in_flight: usize,
    /// Retry cycles so far (drives the backoff).
    attempt: u32,
    /// When to ask again for the refused filters; armed once nothing else is under way.
    next_at: Option<Instant>,
    /// The last retry cycle found nothing this connection can send (only filters it rules
    /// out): not armed again on this connection, which refuses nothing new after the restore.
    retry_exhausted: bool,
    /// Every Packet Identifier was taken when a SUBSCRIBE was due: when to look again, as a
    /// PUBACK that frees one does not tell the restore.
    ids_free_at: Option<Instant>,
    /// When the broker must have answered (or the driver must have got on); `None` while
    /// nothing waits.
    deadline: Option<Instant>,
    hold_up: HoldUp,
    ack_timeout: Duration,
    /// What this connection's broker accepts: the rest waits for another connection.
    filter_support: FilterSupport,
    subscription_identifiers_available: bool,
}

impl Restore {
    pub(super) fn new(
        ready: Option<oneshot::Sender<()>>,
        ack_timeout: Duration,
        filter_support: FilterSupport,
        subscription_identifiers_available: bool,
    ) -> Self {
        Self {
            ready,
            started: false,
            queue: VecDeque::new(),
            deferred: Vec::new(),
            in_flight: 0,
            attempt: 0,
            next_at: None,
            retry_exhausted: false,
            ids_free_at: None,
            deadline: None,
            hold_up: HoldUp::default(),
            ack_timeout,
            filter_support,
            subscription_identifiers_available,
        }
    }

    /// When the write task must call [`Self::on_wake`] next.
    pub(super) fn wake_at(&self) -> Option<Instant> {
        self.next_at
            .into_iter()
            .chain(self.deadline)
            .chain(self.ids_free_at)
            .min()
    }

    /// After a request left the waiters (answered, or failed to send): sends what it held
    /// back, arms the retry of refused filters, and starts the wait for an answer over.
    pub(super) async fn on_change<W>(&mut self, mut io: RestoreIo<'_, W>) -> Result<(), WriteOutcome>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let now = Instant::now();
        if !self.started {
            self.started = true;
            let groups = io
                .registry
                .read()
                .map(|registry| registry.unanswered_grouped())
                .unwrap_or_default();
            self.queue = self.fit(groups, &mut io, true).into();
        }
        // Only an answer to the driver's own SUBSCRIBE (or a new one sent) starts the wait
        // over: an application's request leaving must not keep a lost SUBSCRIBE alive.
        let answered = driver_in_flight(io.waiters) < self.in_flight;
        while let Some(group) = self.deferred.pop() {
            self.queue.push_front(group);
        }
        let sent = self.send_window(&mut io).await?;
        self.arm_retry(io.registry, now);
        if !self.waiting() {
            self.deadline = None;
        } else if answered || sent || self.deadline.is_none() {
            self.restart_wait(&io);
        }
        self.report_ready();
        Ok(())
    }

    /// Fires `ready` once nothing is queued, held back or in flight.
    fn report_ready(&mut self) {
        if self.busy() {
            return;
        }
        if let Some(ready) = self.ready.take() {
            let _ = ready.send(());
        }
    }

    /// At [`Self::wake_at`]: ends the connection over an answer that did not come, or starts
    /// the next retry cycle.
    pub(super) async fn on_wake<W>(&mut self, mut io: RestoreIo<'_, W>) -> Result<(), WriteOutcome>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let now = Instant::now();
        if self.deadline.is_some_and(|deadline| now >= deadline) {
            if !self.hold_up.since_last_look(io.handoff, io.blocked_progress) {
                // As any request the broker leaves unanswered (see `ack_watch`).
                return Err(WriteOutcome::Transport(crate::error::TransportError::Unresponsive {
                    awaited: crate::error::Awaited::SubAck,
                    after: self.ack_timeout,
                }));
            }
            // The client held the answer up: the broker gets the time again.
            self.deadline = Some(crate::util::extend_deadline(now, self.ack_timeout));
        }
        if self.ids_free_at.is_some_and(|at| now >= at) {
            self.ids_free_at = None;
            if self.send_window(&mut io).await? {
                self.restart_wait(&io);
            }
        }
        if self.next_at.is_none_or(|next| now < next) {
            return Ok(());
        }
        self.next_at = None;
        let groups = io
            .registry
            .read()
            .map(|registry| registry.refused_grouped())
            .unwrap_or_default();
        let groups = self.fit(groups, &mut io, false);
        if groups.is_empty() {
            self.retry_exhausted = true;
            return Ok(());
        }
        self.attempt += 1;
        self.queue.extend(groups);
        if self.send_window(&mut io).await? {
            self.restart_wait(&io);
        }
        Ok(())
    }

    /// Leaves out what this connection's broker cannot take; `refuse` records those refusals
    /// (a retry leaves the broker's own refusal standing).
    fn fit<W>(&self, groups: Vec<ResubscribeGroup>, io: &mut RestoreIo<'_, W>, refuse: bool) -> Vec<ResubscribeGroup>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let groups = without_unsupported(groups, self.filter_support, io.registry, refuse);
        fit_to_packet_size(
            groups,
            io.framed.encoder(),
            self.subscription_identifiers_available,
            io.registry,
        )
    }

    /// Starts the wait for the broker's answer over. From now, when the SUBSCRIBEs left: a slow
    /// flush is no broker that does not answer.
    fn restart_wait<W>(&mut self, io: &RestoreIo<'_, W>)
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        self.hold_up.since_last_look(io.handoff, io.blocked_progress);
        self.deadline = Some(crate::util::extend_deadline(Instant::now(), self.ack_timeout));
    }

    /// Whether something the driver started is still under way.
    fn busy(&self) -> bool {
        self.in_flight > 0 || !self.queue.is_empty() || !self.deferred.is_empty()
    }

    /// Whether the broker's answer is awaited: a SUBSCRIBE of the driver is in flight, or,
    /// before `ready`, anything holds the restore back (a filter behind an application
    /// request, Packet Identifiers all taken). After it, a retry held back just waits.
    fn waiting(&self) -> bool {
        self.in_flight > 0 || (self.ready.is_some() && self.busy())
    }

    /// Arms the next retry cycle once nothing else is under way and a filter is refused.
    fn arm_retry(&mut self, registry: &RwLock<SubscriptionRegistry>, now: Instant) {
        if self.next_at.is_some() || self.retry_exhausted || self.busy() {
            return;
        }
        if registry.read().is_ok_and(|registry| registry.has_refused()) {
            self.next_at = Some(now + restore_retry_delay(self.attempt));
        } else {
            self.attempt = 0;
        }
    }

    /// Sends queued SUBSCRIBEs while fewer than [`RESUBSCRIBE_WINDOW`] are in flight; filters an
    /// application request in flight names wait in `deferred`. `true` when it sent any.
    async fn send_window<W>(&mut self, io: &mut RestoreIo<'_, W>) -> Result<bool, WriteOutcome>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let mut in_flight = driver_in_flight(io.waiters);
        let application = if self.queue.is_empty() {
            None
        } else {
            application_filters(io.waiters)
        };
        let mut sent = 0;
        while in_flight < RESUBSCRIBE_WINDOW {
            let Some((id, filters)) = self.queue.pop_front() else {
                break;
            };
            let (send, defer): (Vec<_>, Vec<_>) = {
                let Ok(registry) = io.registry.read() else {
                    continue;
                };
                filters
                    .into_iter()
                    .filter(|(filter, _)| registry.needs_asking(filter))
                    .partition(|(filter, _)| application.as_ref().is_none_or(|names| !names.contains(filter)))
            };
            if !defer.is_empty() {
                self.deferred.push((id, defer));
            }
            if send.is_empty() {
                continue;
            }
            let Ok(packet_id) = io.inflight.alloc_subscribe() else {
                // Every Packet Identifier taken: on again when a request leaves, or a PUBACK
                // freed one.
                self.queue.push_front((id, send));
                self.ids_free_at = Some(Instant::now() + IDS_RECHECK);
                break;
            };
            // As on reconnect: the subscription matters more than the routing hint.
            let id = id.filter(|_| self.subscription_identifiers_available);
            io.waiters
                .subscribe
                .insert(packet_id, PendingSubscribe::new(None, send.clone(), id));
            // Before every feed: a feed into a buffer past `FramedWrite`'s backpressure
            // boundary (8 KiB) flushes inside it, where neither a cancel, a shutdown nor the
            // stall limit can stop a socket that does not drain.
            flush_before_feed(io.framed, io.flush_abort).await?;
            let packet = Packet::Subscribe(Subscribe {
                packet_id,
                id,
                user_properties: Vec::new(),
                topic_filters: send,
            });
            feed_packet(io.framed, packet).await?;
            sent += 1;
            in_flight += 1;
        }
        self.in_flight = in_flight;
        if sent == 0 {
            return Ok(false);
        }
        tracing::debug!(subscribes = sent, "asking again for remembered subscriptions");
        flush_writes(io.framed, io.flush_abort).await?;
        Ok(true)
    }
}

/// The driver's SUBSCRIBEs waiting for their SUBACK.
fn driver_in_flight(waiters: &SubUnsubWaiters) -> usize {
    waiters
        .subscribe
        .values()
        .filter(|pending| pending.reply.is_none())
        .count()
}

/// Filters named by application requests in flight; `None` when there are none.
fn application_filters(waiters: &SubUnsubWaiters) -> Option<HashSet<ByteString>> {
    let subscribes = waiters
        .subscribe
        .values()
        .filter(|pending| pending.reply.is_some())
        .flat_map(|pending| pending.filters.iter().map(|(filter, _)| filter));
    let unsubscribes = waiters.unsubscribe.values().flat_map(|pending| pending.filters.iter());
    let filters: HashSet<_> = subscribes.chain(unsubscribes).cloned().collect();
    (!filters.is_empty()).then_some(filters)
}

#[cfg(test)]
mod tests {
    use bytestring::ByteString;
    use nonzero_ext::nonzero;

    use super::*;
    use crate::codec::{SubscribeAckReason, SubscriptionOptions};

    fn filters(names: &[&str]) -> Vec<(ByteString, SubscriptionOptions)> {
        names
            .iter()
            .map(|name| (ByteString::from(*name), SubscriptionOptions::default()))
            .collect()
    }

    /// A registry whose filters, each granted by its own SUBSCRIBE, the broker refused to
    /// restore.
    fn refused_registry(names: &[&str]) -> Arc<RwLock<SubscriptionRegistry>> {
        let mut registry = SubscriptionRegistry::default();
        for filter in filters(names) {
            registry.upsert(vec![filter]);
        }
        registry.forget_answers();
        let all = filters(names);
        registry.apply_restore_ack(&all, &vec![SubscribeAckReason::NotAuthorized; all.len()], None);
        Arc::new(RwLock::new(registry))
    }

    struct Harness {
        framed: FramedWrite<tokio::io::DuplexStream, V5Codec>,
        _peer: tokio::io::DuplexStream,
        inflight: InflightPots,
        waiters: SubUnsubWaiters,
        registry: Arc<RwLock<SubscriptionRegistry>>,
        handoff: Arc<HandoffStall>,
        blocked_progress: AtomicU32,
        restore: Restore,
    }

    impl Harness {
        fn new(names: &[&str], ack_timeout: Duration) -> Self {
            Self::with_support(names, ack_timeout, FilterSupport::default())
        }

        fn with_support(names: &[&str], ack_timeout: Duration, support: FilterSupport) -> Self {
            let (task_end, peer) = tokio::io::duplex(1 << 16);
            let handoff = Arc::new(HandoffStall::default());
            handoff.socket_drained();
            Self {
                framed: FramedWrite::new(task_end, V5Codec::with_max_packet_size(0)),
                _peer: peer,
                inflight: InflightPots::new(nonzero!(64u16)),
                waiters: SubUnsubWaiters::new(),
                registry: refused_registry(names),
                handoff,
                blocked_progress: AtomicU32::new(0),
                restore: Restore::new(None, ack_timeout, support, true),
            }
        }

        fn parts(&mut self) -> (&mut Restore, RestoreIo<'_, tokio::io::DuplexStream>) {
            (
                &mut self.restore,
                RestoreIo {
                    framed: &mut self.framed,
                    inflight: &mut self.inflight,
                    waiters: &mut self.waiters,
                    registry: &self.registry,
                    flush_abort: FlushAbort::Graceful,
                    handoff: &self.handoff,
                    blocked_progress: &self.blocked_progress,
                },
            )
        }

        /// What the write task does at the top of its loop.
        async fn change(&mut self) -> Result<(), WriteOutcome> {
            if !self.waiters.take_changed() {
                return Ok(());
            }
            let (restore, io) = self.parts();
            restore.on_change(io).await
        }

        /// Sleeps until the restore asks to be woken, then wakes it.
        async fn wake(&mut self) -> Result<(), WriteOutcome> {
            tokio::time::sleep_until(self.restore.wake_at().expect("restore armed")).await;
            let (restore, io) = self.parts();
            restore.on_wake(io).await
        }

        /// Filters of the driver's SUBSCRIBEs in flight.
        fn sent(&self) -> Vec<ByteString> {
            let mut sent: Vec<_> = self
                .waiters
                .subscribe
                .values()
                .filter(|pending| pending.reply.is_none())
                .flat_map(|pending| pending.filters.iter().map(|(filter, _)| filter.clone()))
                .collect();
            sent.sort();
            sent
        }

        /// The broker answers the driver's SUBSCRIBEs in flight with `reason`.
        fn answer_all(&mut self, reason: SubscribeAckReason) {
            let ids: Vec<_> = self
                .waiters
                .subscribe
                .iter()
                .filter(|(_, pending)| pending.reply.is_none())
                .map(|(id, _)| *id)
                .collect();
            for packet_id in ids {
                let pending = self.waiters.remove_subscribe(packet_id).expect("waiter");
                self.inflight.release_subscribe(packet_id);
                let reasons = vec![reason; pending.filters.len()];
                self.registry
                    .write()
                    .unwrap()
                    .apply_restore_ack(&pending.filters, &reasons, None);
            }
        }

        /// An application UNSUBSCRIBE of `filter` on the wire; returns its Packet Identifier.
        fn unsubscribe(&mut self, filter: &str) -> std::num::NonZeroU16 {
            let packet_id = self.inflight.alloc_subscribe().expect("id");
            let (reply, _) = oneshot::channel();
            self.waiters.unsubscribe.insert(
                packet_id,
                super::super::PendingUnsubscribe::new(reply, vec![ByteString::from(filter)]),
            );
            packet_id
        }
    }

    /// Every Packet Identifier is taken when the retry is due: once a PUBACK frees one, the
    /// retry goes out without another request having to leave first.
    #[tokio::test(start_paused = true)]
    async fn a_retry_held_back_by_taken_packet_identifiers_goes_out_once_one_is_free() {
        let mut harness = Harness::new(&["restore/acl"], Duration::from_secs(30));
        harness.change().await.expect("start");
        let mut taken = Vec::new();
        while let Ok(id) = harness.inflight.alloc_subscribe() {
            taken.push(id);
        }
        harness.wake().await.expect("retry due");
        assert!(harness.sent().is_empty(), "no Packet Identifier free");

        harness.inflight.release_subscribe(taken[0]);
        harness.wake().await.expect("looks again");
        assert_eq!(harness.sent(), ["restore/acl"]);
    }

    /// The first retry waits for the backoff; one in flight is not asked for a second time
    /// before its ack timeout.
    #[tokio::test(start_paused = true)]
    async fn retry_in_flight_keeps_until_its_ack_timeout() {
        let mut harness = Harness::new(&["restore/acl"], Duration::from_secs(30));
        harness.change().await.expect("start");
        assert!(harness.sent().is_empty(), "nothing before the backoff");

        harness.wake().await.expect("first retry");
        assert_eq!(harness.sent(), ["restore/acl"]);
        assert_eq!(harness.restore.next_at, None, "no next attempt while one is in flight");
        assert!(harness.restore.deadline.is_some());
    }

    /// The next attempt is armed when the broker refused the last one, after the backoff.
    #[tokio::test(start_paused = true)]
    async fn answered_retry_waits_for_the_backoff() {
        let mut harness = Harness::new(&["restore/acl"], Duration::from_millis(1));
        harness.change().await.expect("start");
        harness.restore.attempt = 3;
        harness.wake().await.expect("retry");
        assert_eq!(harness.sent(), ["restore/acl"]);

        harness.answer_all(SubscribeAckReason::NotAuthorized);
        harness.change().await.expect("refused again");
        assert!(harness.sent().is_empty());
        assert_eq!(harness.restore.deadline, None, "nothing waits for an answer");
        let due = harness.restore.next_at.expect("next attempt armed");
        assert!(
            due >= Instant::now() + Duration::from_millis(150),
            "with the backoff of attempt 4"
        );

        harness.wake().await.expect("next attempt");
        assert_eq!(harness.sent(), ["restore/acl"], "asked again once the backoff passed");
    }

    /// A refused filter this connection's broker does not accept at all (a wildcard filter, no
    /// Wildcard Subscription Available) is not asked for again on it: the broker would end the
    /// connection over it. The retries stop until the next connection.
    #[tokio::test(start_paused = true)]
    async fn filter_the_broker_does_not_accept_is_not_retried() {
        let support = FilterSupport {
            wildcard: false,
            shared: true,
        };
        let mut harness = Harness::with_support(&["restore/acl", "restore/#"], Duration::from_secs(30), support);
        harness.change().await.expect("start");
        harness.wake().await.expect("retry");
        assert_eq!(harness.sent(), ["restore/acl"], "only the filter the broker accepts");

        harness.answer_all(SubscribeAckReason::GrantedQos0);
        harness.change().await.expect("granted");
        harness.wake().await.expect("next cycle");
        assert!(harness.sent().is_empty());
        assert_eq!(
            harness.restore.wake_at(),
            None,
            "nothing left this connection can ask for"
        );
    }

    /// `Duration::MAX` as `ack_timeout` (no timeout) does not panic when a refused
    /// subscription is asked for again.
    #[tokio::test(start_paused = true)]
    async fn unbounded_ack_timeout_does_not_panic_on_retry() {
        let mut harness = Harness::new(&["restore/acl"], Duration::MAX);
        harness.change().await.expect("start");
        harness.wake().await.expect("first retry");
    }

    /// Many refused SUBSCRIBEs go out a window at a time, the next ones as answers come.
    #[tokio::test(start_paused = true)]
    async fn retries_go_out_a_window_at_a_time() {
        let names: Vec<String> = (0..25).map(|n| format!("restore/{n}")).collect();
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut harness = Harness::new(&names, Duration::from_secs(30));
        harness.change().await.expect("start");
        harness.wake().await.expect("retry");
        assert_eq!(harness.sent().len(), RESUBSCRIBE_WINDOW);

        harness.answer_all(SubscribeAckReason::GrantedQos0);
        harness.change().await.expect("first window answered");
        assert_eq!(harness.sent().len(), RESUBSCRIBE_WINDOW);
        harness.answer_all(SubscribeAckReason::GrantedQos0);
        harness.change().await.expect("second window answered");
        assert_eq!(harness.sent().len(), 5);
    }

    /// A refused filter the application is unsubscribing is not asked for behind its
    /// UNSUBSCRIBE: the broker would end up subscribed. If the UNSUBSCRIBE is refused, the
    /// filter is asked for once it is answered.
    #[tokio::test(start_paused = true)]
    async fn no_retry_behind_an_unsubscribe_of_the_filter() {
        let mut harness = Harness::new(&["restore/acl", "restore/other"], Duration::from_secs(30));
        harness.change().await.expect("start");
        let unsubscribe = harness.unsubscribe("restore/acl");
        harness.wake().await.expect("retry");
        assert_eq!(harness.sent(), ["restore/other"]);

        harness.answer_all(SubscribeAckReason::NotAuthorized);
        harness.change().await.expect("answered");
        assert!(harness.sent().is_empty(), "still behind the UNSUBSCRIBE");

        // Refused: the filter stays, and nothing else wakes the restore.
        harness
            .waiters
            .remove_unsubscribe(unsubscribe)
            .expect("unsubscribe waiter");
        harness.inflight.release_subscribe(unsubscribe);
        harness.change().await.expect("unsubscribe answered");
        assert_eq!(harness.sent(), ["restore/acl"]);
    }

    /// An application SUBSCRIBE of the same filter in flight holds the retry back too: sent
    /// behind it, the old options would replace the application's.
    #[tokio::test(start_paused = true)]
    async fn no_retry_behind_an_application_subscribe_of_the_filter() {
        let mut harness = Harness::new(&["restore/acl"], Duration::from_secs(30));
        harness.change().await.expect("start");
        let packet_id = harness.inflight.alloc_subscribe().expect("id");
        let (reply, _) = oneshot::channel();
        harness.waiters.subscribe.insert(
            packet_id,
            PendingSubscribe::new(Some(reply), filters(&["restore/acl"]), None),
        );
        harness.wake().await.expect("retry due");
        assert!(harness.sent().is_empty());

        // Granted: the application's SUBSCRIBE answered the filter.
        harness.waiters.remove_subscribe(packet_id).expect("waiter");
        harness.inflight.release_subscribe(packet_id);
        harness.registry.write().unwrap().upsert(filters(&["restore/acl"]));
        harness.change().await.expect("answered");
        assert!(harness.sent().is_empty());
        assert_eq!(harness.restore.wake_at(), None);
    }

    /// The broker gets the ack timeout again when the client held its answer up meanwhile
    /// (a full inbound handoff), and the connection ends when it did not.
    #[tokio::test(start_paused = true)]
    async fn an_answer_the_client_held_up_gets_the_time_again() {
        let mut harness = Harness::new(&["restore/acl"], Duration::from_millis(50));
        harness.change().await.expect("start");
        harness.wake().await.expect("retry");
        assert_eq!(harness.sent(), ["restore/acl"]);

        let handoff = Arc::clone(&harness.handoff);
        let stall = handoff.begin();
        harness.wake().await.expect("held up: no verdict");
        drop(stall);
        harness
            .wake()
            .await
            .expect("the stall ended in this interval: no verdict");
        let outcome = harness.wake().await.expect_err("no answer");
        assert!(
            matches!(
                outcome,
                WriteOutcome::Transport(crate::error::TransportError::Unresponsive {
                    awaited: crate::error::Awaited::SubAck,
                    ..
                })
            ),
            "{outcome:?}"
        );
    }

    /// An application request answered meanwhile does not give a lost restore SUBSCRIBE more
    /// time: with the ack watchdog off, regular application traffic would keep it waiting forever.
    #[tokio::test(start_paused = true)]
    async fn an_application_answer_does_not_restart_the_restore_wait() {
        let mut harness = Harness::new(&["restore/acl"], Duration::from_millis(200));
        harness.change().await.expect("start");
        harness.wake().await.expect("retry");
        assert_eq!(harness.sent(), ["restore/acl"]);
        let deadline = harness.restore.wake_at();

        tokio::time::sleep(Duration::from_millis(20)).await;
        let packet_id = harness.inflight.alloc_subscribe().expect("id");
        let (reply, _) = oneshot::channel();
        harness.waiters.subscribe.insert(
            packet_id,
            PendingSubscribe::new(Some(reply), filters(&["other/topic"]), None),
        );
        harness.waiters.remove_subscribe(packet_id).expect("waiter");
        harness.inflight.release_subscribe(packet_id);
        harness.change().await.expect("application answered");

        assert_eq!(harness.restore.wake_at(), deadline);
    }

    /// The last restore SUBACK refusing a filter arms the retry, though the restore itself is
    /// done; `ready` fires when everything was answered, refused or not.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_in_the_restore_arms_the_retry() {
        let mut harness = Harness::new(&[], Duration::from_secs(30));
        {
            let mut registry = harness.registry.write().unwrap();
            registry.upsert(filters(&["restore/a"]));
            registry.upsert(filters(&["restore/b"]));
            registry.forget_answers();
        }
        let (ready_tx, mut ready_rx) = oneshot::channel();
        harness.restore = Restore::new(Some(ready_tx), Duration::from_secs(30), FilterSupport::default(), true);
        harness.change().await.expect("start");
        assert_eq!(harness.sent(), ["restore/a", "restore/b"]);
        assert!(ready_rx.try_recv().is_err(), "not ready before the answers");

        harness.answer_all(SubscribeAckReason::NotAuthorized);
        harness.change().await.expect("answered");
        assert!(ready_rx.try_recv().is_ok(), "ready once all were answered");
        assert!(harness.restore.next_at.is_some(), "the refusal arms the retry");
        harness.wake().await.expect("retry");
        assert_eq!(harness.sent(), ["restore/a", "restore/b"]);
    }

    /// A filter held back behind an application UNSUBSCRIBE holds `ready` back too; the UNSUBACK
    /// takes it out of the registry, and the restore ends without asking for it.
    #[tokio::test(start_paused = true)]
    async fn a_filter_held_behind_an_unsubscribe_holds_ready_back_until_the_unsuback() {
        let mut harness = Harness::new(&[], Duration::from_secs(30));
        {
            let mut registry = harness.registry.write().unwrap();
            registry.upsert(filters(&["restore/a"]));
            registry.upsert(filters(&["restore/b"]));
            registry.forget_answers();
        }
        let unsubscribe = harness.unsubscribe("restore/b");
        let (ready_tx, mut ready_rx) = oneshot::channel();
        harness.restore = Restore::new(Some(ready_tx), Duration::from_secs(30), FilterSupport::default(), true);
        harness.change().await.expect("start");
        assert_eq!(harness.sent(), ["restore/a"]);

        harness.answer_all(SubscribeAckReason::GrantedQos1);
        harness.change().await.expect("answered");
        assert!(
            ready_rx.try_recv().is_err(),
            "restore/b still waits behind the UNSUBSCRIBE"
        );

        harness.waiters.remove_unsubscribe(unsubscribe).expect("waiter");
        harness.inflight.release_subscribe(unsubscribe);
        harness
            .registry
            .write()
            .unwrap()
            .remove(vec![ByteString::from("restore/b")]);
        harness.change().await.expect("unsubscribed");
        assert!(harness.sent().is_empty(), "the unsubscribed filter is not asked for");
        assert!(ready_rx.try_recv().is_ok(), "ready once nothing is held back");
    }
}
