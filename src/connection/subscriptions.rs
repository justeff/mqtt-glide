//! Per-connection subscription registry and Clean Start resubscribe.

use std::collections::HashMap;
use std::num::{NonZeroU16, NonZeroU32};
use std::sync::RwLock;
use std::time::Duration;

use bytestring::ByteString;
use futures_util::SinkExt;
use tokio::io::AsyncWrite;
use tokio::sync::watch;
use tokio::time::timeout;
use tokio_util::codec::FramedWrite;

use crate::ack::RefusedSubscription;
use crate::codec::{
    Disconnect, DisconnectReason, Packet, Subscribe, SubscribeAckReason, SubscriptionOptions, UnsubscribeAckReason,
    V5Codec,
};
use crate::error::ConnectionOutcome;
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
    /// Entries with `refused` set.
    refused: usize,
}

#[derive(Debug)]
struct Entry {
    options: SubscriptionOptions,
    id: Option<NonZeroU32>,
    /// The SUBSCRIBE that granted it: restored together with the filters it came with.
    batch: u64,
    /// Last refusal while restoring it; retried until granted or unsubscribed.
    refused: Option<(SubscribeAckReason, Option<ByteString>)>,
    /// The broker of the current session has not answered it yet: set for every entry when a
    /// session starts without the broker's state, cleared by its answer (a grant, a refusal,
    /// one ruled locally, or the application's own SUBSCRIBE or UNSUBSCRIBE). Kept apart from
    /// `refused` so a refusal stays listed until the new broker answers.
    unanswered: bool,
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
            refused: 0,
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
        let mut changed = false;
        for (filter, options) in filters {
            let replaced = self.entries.insert(
                filter,
                Entry {
                    options,
                    id,
                    batch,
                    refused: None,
                    unanswered: false,
                },
            );
            changed |= self.forget(replaced);
        }
        if changed {
            self.publish_refused();
        }
    }

    /// Removes filters after a successful UNSUBSCRIBE.
    pub(crate) fn remove(&mut self, filters: impl IntoIterator<Item = ByteString>) {
        let mut changed = false;
        for filter in filters {
            let removed = self.entries.remove(&filter);
            changed |= self.forget(removed);
        }
        if changed {
            self.publish_refused();
        }
    }

    /// Takes an entry that left the registry out of the counts; `true` if it was refused.
    fn forget(&mut self, entry: Option<Entry>) -> bool {
        let Some(entry) = entry else {
            return false;
        };
        self.refused -= usize::from(entry.refused.is_some());
        entry.refused.is_some()
    }

    /// A new session's broker: without its state (`fresh`), every entry waits for its answer
    /// again. A resumed session keeps what the broker's session never answered: a connection
    /// lost while restoring left those filters out of the session it resumes. Returns whether
    /// any entry waits for an answer.
    pub(crate) fn begin_session(&mut self, fresh: bool) -> bool {
        if fresh {
            for entry in self.entries.values_mut() {
                entry.unanswered = true;
            }
        }
        self.has_unanswered()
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
    #[cfg(test)]
    pub(crate) fn snapshot_grouped(&self) -> Vec<ResubscribeGroup> {
        self.grouped(|_| true)
    }

    /// Like [`Self::snapshot_grouped`], only the filters the broker refused to restore and
    /// that wait for no other answer.
    pub(crate) fn refused_grouped(&self) -> Vec<ResubscribeGroup> {
        self.grouped(|entry| entry.refused.is_some() && !entry.unanswered)
    }

    /// Like [`Self::snapshot_grouped`], only the filters this session's broker has not
    /// answered.
    pub(crate) fn unanswered_grouped(&self) -> Vec<ResubscribeGroup> {
        self.grouped(|entry| entry.unanswered)
    }

    fn has_unanswered(&self) -> bool {
        self.entries.values().any(|entry| entry.unanswered)
    }

    pub(crate) fn has_refused(&self) -> bool {
        self.refused > 0
    }

    /// Whether the driver must still ask the broker for `filter`: remembered, and refused or
    /// not answered by this session's broker.
    pub(crate) fn needs_asking(&self, filter: &str) -> bool {
        self.entries
            .get(filter)
            .is_some_and(|entry| entry.unanswered || entry.refused.is_some())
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
    /// Only filters the driver still had to ask for are touched: one the application
    /// unsubscribed, or subscribed again with its own answer, is left as the application made
    /// it.
    pub(crate) fn apply_restore_ack(
        &mut self,
        filters: &[(ByteString, SubscriptionOptions)],
        reasons: &[SubscribeAckReason],
        reason_string: Option<&ByteString>,
    ) {
        let mut changed = false;
        for ((filter, _), reason) in filters.iter().zip(reasons) {
            let Some(entry) = self.entries.get_mut(filter) else {
                continue;
            };
            if !entry.unanswered && entry.refused.is_none() {
                continue;
            }
            entry.unanswered = false;
            let refused = if subscribe_reason_granted(*reason) {
                if entry.refused.is_some() {
                    tracing::info!(filter = %filter, "broker granted the refused subscription");
                }
                None
            } else {
                tracing::warn!(
                    filter = %filter,
                    reason = ?reason,
                    reason_string = reason_string.map(|text| &**text),
                    "broker refused to restore a subscription; retrying on this connection"
                );
                // A copy: the decoded text shares the whole read buffer's allocation, which a
                // refusal kept for as long as it stands would pin.
                Some((*reason, reason_string.map(|text| ByteString::from(&**text))))
            };
            changed |= set_refused(&mut self.refused, entry, refused);
        }
        if changed {
            self.publish_refused();
        }
    }

    /// Marks `filters` refused without asking the broker, with the reason it would give and
    /// `why` as the reason string; `false` when each was refused that way already.
    fn refuse_locally(&mut self, filters: &[(ByteString, SubscribeAckReason)], why: &'static str) -> bool {
        let mut changed = false;
        for (filter, reason) in filters {
            if let Some(entry) = self.entries.get_mut(filter) {
                // Ruled out by this connection: that is this broker's answer for now.
                entry.unanswered = false;
                let refused = Some((*reason, Some(ByteString::from_static(why))));
                changed |= set_refused(&mut self.refused, entry, refused);
            }
        }
        if changed {
            self.publish_refused();
        }
        changed
    }

    /// Republishes the refused list; called only when an entry's refusal changed.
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
        self.refused_tx.send_replace(refused);
    }
}

/// Sets `entry.refused`, keeping `count` (entries refused) in step; `true` if it changed.
fn set_refused(
    count: &mut usize,
    entry: &mut Entry,
    refused: Option<(SubscribeAckReason, Option<ByteString>)>,
) -> bool {
    if entry.refused == refused {
        return false;
    }
    *count = *count + usize::from(refused.is_some()) - usize::from(entry.refused.is_some());
    entry.refused = refused;
    true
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
fn subscribe_reason_granted(reason: SubscribeAckReason) -> bool {
    matches!(
        reason,
        SubscribeAckReason::GrantedQos0 | SubscribeAckReason::GrantedQos1
    )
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
const NOT_OFFERED: &str = "not offered by the broker on this connection (CONNACK)";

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

/// Splits restore SUBSCRIBEs so each fits the broker's Maximum Packet Size ([MQTT-3.2.2-15]),
/// which may be smaller than on the connection that granted them. A filter too long to fit
/// even alone cannot be restored on this connection: it is listed as refused with a warning,
/// so the restore does not fail (and reconnect) over it again and again.
pub(crate) fn fit_to_packet_size(
    groups: Vec<ResubscribeGroup>,
    codec: &V5Codec,
    subscription_identifiers_available: bool,
    registry: &RwLock<SubscriptionRegistry>,
) -> Vec<ResubscribeGroup> {
    // Body size of a SUBSCRIBE without filters; each filter adds its length prefix, its bytes
    // and its options byte. Summed as the split goes, not re-encoded per filter.
    let empty_len = |id: Option<NonZeroU32>| {
        Packet::Subscribe(Subscribe {
            packet_id: NonZeroU16::MAX,
            id: id.filter(|_| subscription_identifiers_available),
            user_properties: Vec::new(),
            topic_filters: Vec::new(),
        })
        .encoded_body_len(0)
        .unwrap_or(usize::MAX)
    };
    let filter_len = |(filter, _): &(ByteString, SubscriptionOptions)| filter.len().saturating_add(3);
    let mut fitted = Vec::with_capacity(groups.len());
    let mut unsendable = Vec::new();
    for (id, filters) in groups {
        let empty = empty_len(id);
        let whole = filters
            .iter()
            .fold(empty, |len, filter| len.saturating_add(filter_len(filter)));
        if codec.fits_outbound_body(whole) {
            fitted.push((id, filters));
            continue;
        }
        let mut part = Vec::new();
        let mut part_len = empty;
        for filter in filters {
            let len = filter_len(&filter);
            if !codec.fits_outbound_body(empty.saturating_add(len)) {
                unsendable.push(filter.0);
                continue;
            }
            if !codec.fits_outbound_body(part_len + len) {
                fitted.push((id, std::mem::take(&mut part)));
                part_len = empty;
            }
            part_len += len;
            part.push(filter);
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

/// Tells the broker why a packet it sent before the session runs ends the connection (§4.13:
/// the client SHOULD send DISCONNECT with the reason), then hands back `outcome`.
pub(crate) async fn refuse_packet<W>(
    framed_write: &mut FramedWrite<W, V5Codec>,
    reason: DisconnectReason,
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

#[cfg(test)]
mod tests {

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
        registry.begin_session(true);

        let reason_string = ByteString::from_static("ACL");
        registry.apply_restore_ack(
            &filters,
            &[SubscribeAckReason::GrantedQos0, SubscribeAckReason::NotAuthorized],
            Some(&reason_string),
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

        registry.apply_restore_ack(&filters[1..], &[SubscribeAckReason::GrantedQos0], None);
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
        registry.begin_session(true);
        let refused = [SubscribeAckReason::NotAuthorized, SubscribeAckReason::NotAuthorized];
        registry.apply_restore_ack(&filters, &refused, None);
        assert_eq!(rx.borrow().len(), 2);

        registry.remove([ByteString::from_static("gone")]);
        registry.upsert([(ByteString::from_static("again"), opts)]);
        assert!(
            rx.borrow().is_empty(),
            "unsubscribe and a granted subscribe clear the list"
        );

        registry.apply_restore_ack(&filters, &refused, None);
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

        registry.begin_session(true);
        registry.apply_restore_ack(&[(keep.clone(), opts)], &[SubscribeAckReason::NotAuthorized], None);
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

    fn filter(name: &str) -> (ByteString, SubscriptionOptions) {
        (ByteString::from(name), SubscriptionOptions::default())
    }

    /// A remembered refusal keeps its own copy of the Reason String, not a slice of the buffer
    /// the SUBACK was decoded from.
    #[test]
    fn a_remembered_refusal_does_not_pin_the_read_buffer() {
        let (refused_tx, refused_rx) = watch::channel(Vec::new());
        let mut registry = SubscriptionRegistry::new(refused_tx);
        let refused = vec![filter("refused")];
        registry.upsert(refused.clone());
        registry.begin_session(true);

        let buffer = bytes::Bytes::from(vec![b'x'; 4096]);
        let reason_string = ByteString::try_from(buffer.slice(100..103)).expect("utf-8");
        registry.apply_restore_ack(&refused, &[SubscribeAckReason::NotAuthorized], Some(&reason_string));

        let kept = refused_rx.borrow()[0].reason_string.clone().expect("text");
        assert_eq!(kept, reason_string);
        let range = buffer.as_ptr_range();
        assert!(
            !range.contains(&kept.as_bytes().as_ptr()),
            "a copy, not a slice of the buffer"
        );
    }

    /// A session without the broker's state marks every entry unanswered; any answer clears
    /// it: a grant, a refusal (which stays listed meanwhile), a local refusal, the application's
    /// SUBSCRIBE or UNSUBSCRIBE. A resumed session marks nothing.
    #[test]
    fn every_answer_clears_an_unanswered_entry() {
        let (refused_tx, refused_rx) = watch::channel(Vec::new());
        let mut registry = SubscriptionRegistry::new(refused_tx);
        let all = vec![
            filter("grant"),
            filter("refuse"),
            filter("local"),
            filter("again"),
            filter("gone"),
        ];
        registry.upsert(all.clone());
        registry.begin_session(true);
        registry.apply_restore_ack(&all[1..2], &[SubscribeAckReason::NotAuthorized], None);
        assert_eq!(refused_rx.borrow().len(), 1);

        assert!(registry.begin_session(true), "a fresh session waits for every entry");
        assert_eq!(registry.unanswered_grouped().len(), 1, "one SUBSCRIBE granted them");
        assert!(registry.refused_grouped().is_empty(), "the restore asks, not the retry");
        assert_eq!(refused_rx.borrow().len(), 1, "the refusal stays listed until answered");
        assert!(all.iter().all(|(name, _)| registry.needs_asking(name)));

        registry.apply_restore_ack(&all[..1], &[SubscribeAckReason::GrantedQos0], None);
        registry.apply_restore_ack(&all[1..2], &[SubscribeAckReason::NotAuthorized], None);
        registry.refuse_locally(
            &[(all[2].0.clone(), SubscribeAckReason::WildcardSubscriptionsNotSupported)],
            NOT_OFFERED,
        );
        registry.upsert(vec![all[3].clone()]);
        registry.remove(vec![all[4].0.clone()]);
        assert!(!registry.has_unanswered());
        assert!(!registry.needs_asking("grant"));
        assert!(registry.needs_asking("refuse"), "refused: the retry asks");
        assert_eq!(registry.refused_grouped().len(), 1, "one SUBSCRIBE granted them");

        assert!(!registry.begin_session(false), "a resumed session waits for none");
        registry.begin_session(true);
        assert!(
            registry.begin_session(false),
            "a resumed session waits for what the last one left unanswered"
        );
        assert_eq!(registry.unanswered_grouped().len(), 2, "two SUBSCRIBEs granted them");
    }

    /// The refused count follows every way an entry gains or loses its refusal, and the refused
    /// list is republished only when it changed.
    #[test]
    fn the_refused_count_and_list_follow_the_entries() {
        let (refused_tx, mut refused_rx) = watch::channel(Vec::new());
        let mut registry = SubscriptionRegistry::new(refused_tx);
        let filters = vec![filter("a"), filter("b"), filter("c")];
        registry.upsert(filters.clone());
        registry.begin_session(true);
        let granted = [SubscribeAckReason::GrantedQos0; 3];
        registry.apply_restore_ack(&filters, &granted, None);
        assert!(!registry.has_refused());
        registry.begin_session(true);
        assert!(!refused_rx.has_changed().unwrap(), "nothing refused: not republished");

        let refused = [SubscribeAckReason::NotAuthorized; 3];
        registry.apply_restore_ack(&filters, &refused, None);
        assert_eq!(registry.refused, 3);
        assert_eq!(refused_rx.borrow_and_update().len(), 3);
        registry.apply_restore_ack(&filters, &refused, None);
        assert!(
            !refused_rx.has_changed().unwrap(),
            "the same refusal again: not republished"
        );

        registry.upsert(vec![filters[0].clone()]);
        registry.remove(vec![filters[1].0.clone()]);
        registry.apply_restore_ack(&filters[2..], &granted[..1], None);
        assert_eq!(registry.refused, 0);
        assert!(!registry.has_refused());
        assert!(refused_rx.borrow_and_update().is_empty());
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

    /// The running size of the split agrees with encoding each SUBSCRIBE: every part fits, and
    /// the next filter of the same group would not have, for limits around the filter sizes.
    #[test]
    fn the_split_agrees_with_the_encoded_size() {
        let filters: Vec<_> = (1..40).map(|n| filter(&"x".repeat(n * 7 % 23 + 1))).collect();
        let registry = RwLock::new(SubscriptionRegistry::default());
        registry.write().unwrap().upsert(filters.clone());
        for (id, ids_available) in [(None, false), (NonZeroU32::new(300), true)] {
            for limit in 20..140 {
                let codec = V5Codec::new(0, limit);
                let fitted = fit_to_packet_size(vec![(id, filters.clone())], &codec, ids_available, &registry);
                let subscribe = |part: &[(ByteString, SubscriptionOptions)]| {
                    Packet::Subscribe(Subscribe {
                        packet_id: NonZeroU16::MAX,
                        id: id.filter(|_| ids_available),
                        user_properties: Vec::new(),
                        topic_filters: part.to_vec(),
                    })
                };
                for (n, (_, part)) in fitted.iter().enumerate() {
                    assert!(
                        codec.fits_outbound(&subscribe(part)),
                        "limit {limit}: part {n} too large"
                    );
                    if let Some((_, next)) = fitted.get(n + 1) {
                        let mut grown = part.clone();
                        grown.push(next[0].clone());
                        assert!(
                            !codec.fits_outbound(&subscribe(&grown)),
                            "limit {limit}: part {n} split early"
                        );
                    }
                }
                let sent = fitted.iter().map(|(_, part)| part.len()).sum::<usize>();
                let alone = filters
                    .iter()
                    .filter(|f| codec.fits_outbound(&subscribe(std::slice::from_ref(f))));
                assert_eq!(
                    sent,
                    alone.count(),
                    "limit {limit}: every filter that fits alone is sent"
                );
            }
        }
    }
}
