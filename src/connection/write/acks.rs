//! ACK completion, generation filtering, and waiter failure helpers.

use std::sync::{Arc, RwLock};

use crate::codec::{PublishAck, SubscribeAck, UnsubscribeAck};
use crate::connection::Generation;
use crate::connection::packet_id::InflightPots;
use crate::connection::subscriptions::{
    SubscriptionRegistry, apply_subscribe_ack_to_registry, apply_unsubscribe_ack_to_registry,
};
use crate::error::{AppError, ProtocolError};

use super::{CarriedPublish, PublishWaiters, SubUnsubWaiters, WriteOutcome};

/// Returns whether an ACK bound to `ack_generation` should complete waiters for `current`.
///
/// Shared by PUBACK, SUBACK, and UNSUBACK. Late ACKs from a prior connection generation are
/// discarded.
pub(crate) fn ack_generation_applies(current: Generation, ack_generation: Generation) -> bool {
    current.accepts(ack_generation)
}

/// Completes an outbound publish waiter when `ack_generation` matches the write task generation.
///
/// Stale-generation ACKs are ignored (waiter left pending; packet id not released).
/// Unknown / duplicate packet ids (no waiter) are ignored.
/// A closed oneshot (caller cancelled) still consumes the PUBACK and frees the packet id.
pub(crate) fn complete_publish_ack(
    waiters: &mut PublishWaiters,
    inflight: &mut InflightPots,
    write_generation: Generation,
    ack_generation: Generation,
    ack: PublishAck,
) {
    if !ack_generation_applies(write_generation, ack_generation) {
        return;
    }
    let Some(entry) = waiters.by_id.remove(&ack.packet_id) else {
        return;
    };
    inflight.release_publish(ack.packet_id);
    waiters.stats.publish_ack(ack.reason_code);
    if entry.reply.is_closed() {
        waiters.stats.late_ack();
    }
    entry.reply.send(publish_ack_to_result(ack, entry.resent));
}

/// Success codes (0x00, 0x10) complete with the whole PUBACK; 0x80 and above reject.
pub(super) fn publish_ack_to_result(ack: PublishAck, resent: bool) -> Result<crate::ack::PublishResponse, AppError> {
    match ack.reason_code {
        reason if reason.is_success() => Ok(crate::ack::PublishResponse::acked(
            reason,
            ack.reason_string,
            ack.properties,
            resent,
        )),
        reason => Err(AppError::PublishRejected(Box::new(crate::ack::PublishRejection {
            reason,
            reason_string: ack.reason_string,
            user_properties: ack.properties,
            resent,
        }))),
    }
}

/// A SUBACK or UNSUBACK must answer every topic filter of its request ([MQTT-3.9.3-2],
/// [MQTT-3.11.3-2]); one that does not leaves the client unable to tell which ones the
/// broker holds, so the connection ends with DISCONNECT 0x82.
fn reason_count_violation(packet: &str, filters: usize, reasons: usize) -> WriteOutcome {
    WriteOutcome::BrokerViolation(ProtocolError::Violation(detail!(
        "{packet} carries {reasons} reason codes for {filters} topic filters"
    )))
}

/// Completes an outbound subscribe waiter when `ack_generation` matches the write task generation.
///
/// Stale-generation SUBACKs are ignored (waiter left pending; packet id not released; registry untouched).
/// Unknown / duplicate packet ids (no waiter) are ignored.
/// A closed oneshot (app ACK timeout / cancel) still applies the registry update and frees the id.
/// A SUBACK with the wrong number of reason codes ends the connection.
pub(super) fn complete_subscribe_ack(
    waiters: &mut SubUnsubWaiters,
    inflight: &mut InflightPots,
    subscription_registry: &Arc<RwLock<SubscriptionRegistry>>,
    write_generation: Generation,
    ack_generation: Generation,
    ack: SubscribeAck,
) -> Result<(), WriteOutcome> {
    if !ack_generation_applies(write_generation, ack_generation) {
        return Ok(());
    }
    let packet_id = ack.packet_id;
    let Some(pending) = waiters.remove_subscribe(packet_id) else {
        // Unknown / duplicate SUBACK (wrong pot or already completed) — ignore.
        return Ok(());
    };
    inflight.release_subscribe(packet_id);
    if ack.status.len() != pending.filters.len() {
        if let Some(reply) = pending.reply {
            let _ = reply.send(Err(AppError::ConnectionLost));
        }
        return Err(reason_count_violation(
            "SUBACK",
            pending.filters.len(),
            ack.status.len(),
        ));
    }
    let Some(reply) = pending.reply else {
        // The driver's retry of a refused restore: no caller, only the registry to update.
        if let Ok(mut registry) = subscription_registry.write() {
            registry.apply_restore_ack(&pending.filters, &ack.status, ack.reason_string.as_ref());
        }
        return Ok(());
    };
    if let Ok(mut registry) = subscription_registry.write() {
        apply_subscribe_ack_to_registry(&mut registry, &pending.filters, pending.id, &ack.status);
    }
    let reasons = merge_local_refusals(ack.status, pending.local);
    let _ = reply.send(Ok(crate::ack::SubscribeResponse {
        reasons,
        reason_string: ack.reason_string,
        user_properties: ack.properties,
    }));
    Ok(())
}

/// Puts the filters answered without the broker back where the caller listed them, in one pass.
fn merge_local_refusals(
    broker: Vec<crate::codec::SubscribeAckReason>,
    local: Vec<(usize, crate::codec::SubscribeAckReason)>,
) -> Vec<crate::codec::SubscribeAckReason> {
    if local.is_empty() {
        return broker;
    }
    let mut merged = Vec::with_capacity(broker.len() + local.len());
    let mut broker = broker.into_iter();
    let mut local = local.into_iter().peekable();
    while let Some(next) = match local.next_if(|(index, _)| *index == merged.len()) {
        Some((_, reason)) => Some(reason),
        None => broker.next().or_else(|| local.next().map(|(_, reason)| reason)),
    } {
        merged.push(next);
    }
    merged
}

/// Completes an outbound unsubscribe waiter when `ack_generation` matches the write task generation.
///
/// Stale-generation UNSUBACKs are ignored (waiter left pending; packet id not released; registry untouched).
/// Unknown / duplicate packet ids (no waiter) are ignored.
/// A closed oneshot (app timeout / cancel) still applies the registry update and frees the id.
/// An UNSUBACK with the wrong number of reason codes ends the connection.
pub(super) fn complete_unsubscribe_ack(
    waiters: &mut SubUnsubWaiters,
    inflight: &mut InflightPots,
    subscription_registry: &Arc<RwLock<SubscriptionRegistry>>,
    write_generation: Generation,
    ack_generation: Generation,
    ack: UnsubscribeAck,
) -> Result<(), WriteOutcome> {
    if !ack_generation_applies(write_generation, ack_generation) {
        return Ok(());
    }
    let packet_id = ack.packet_id;
    let Some(pending) = waiters.remove_unsubscribe(packet_id) else {
        // Unknown / duplicate UNSUBACK (wrong pot or already completed) — ignore.
        return Ok(());
    };
    inflight.release_subscribe(packet_id);
    if ack.status.len() != pending.filters.len() {
        let _ = pending.reply.send(Err(AppError::ConnectionLost));
        return Err(reason_count_violation(
            "UNSUBACK",
            pending.filters.len(),
            ack.status.len(),
        ));
    }
    if let Ok(mut registry) = subscription_registry.write() {
        apply_unsubscribe_ack_to_registry(&mut registry, &pending.filters, &ack.status);
    }
    let _ = pending.reply.send(Ok(crate::ack::UnsubscribeResponse {
        reasons: ack.status,
        reason_string: ack.reason_string,
        user_properties: ack.properties,
    }));
    Ok(())
}

pub(super) fn fail_all_waiters(
    waiters: &mut SubUnsubWaiters,
    publish_waiters: &mut PublishWaiters,
    inflight: &mut InflightPots,
    error: &AppError,
) {
    for (id, pending) in waiters.subscribe.drain() {
        inflight.release_subscribe(id);
        if let Some(reply) = pending.reply {
            let _ = reply.send(Err(error.clone()));
        }
    }
    for (id, pending) in waiters.unsubscribe.drain() {
        inflight.release_subscribe(id);
        let _ = pending.reply.send(Err(error.clone()));
    }
    for (id, entry) in publish_waiters.by_id.drain() {
        inflight.release_publish(id);
        entry.reply.send(Err(error.clone()));
    }
    for parked in publish_waiters.parked.drain(..) {
        parked.reply.send(Err(error.clone()));
    }
    for carried in publish_waiters.resend_parked.drain(..) {
        carried.reply.send(Err(error.clone()));
    }
}

/// Fail outstanding waiters with the [`AppError`] class that matches `outcome`.
pub(super) fn fail_waiters_for_outcome(
    waiters: &mut SubUnsubWaiters,
    publish_waiters: &mut PublishWaiters,
    inflight: &mut InflightPots,
    outcome: &WriteOutcome,
) {
    // Connection loss: hand over what is still owed to the next connection. Unacknowledged
    // QoS-1 publishes are session state only when the session is resumable ([MQTT-4.1]);
    // never-sent publishes always go (like ones issued during the reconnect backoff).
    if matches!(
        outcome,
        WriteOutcome::Transport(_)
            | WriteOutcome::Protocol(_)
            | WriteOutcome::BrokerViolation(_)
            | WriteOutcome::Cancelled
    ) && let Some(carry) = publish_waiters.carry.clone()
    {
        let mut slot = carry.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let ids: Vec<_> = publish_waiters
            .by_id
            .iter()
            .filter(|(_, entry)| entry.resend.is_some())
            .map(|(id, _)| *id)
            .collect();
        slot.oldest_on_wire = ids
            .iter()
            .min_by_key(|id| publish_waiters.by_id.get(id).map(|entry| entry.seq))
            .copied();
        for id in ids {
            let Some(entry) = publish_waiters.by_id.remove(&id) else {
                continue;
            };
            inflight.release_publish(id);
            #[allow(clippy::expect_used, reason = "the ids were filtered on a resend")]
            let (message, retain) = entry.resend.expect("filtered on resend");
            slot.unacked.push(CarriedPublish {
                packet_id: id,
                message,
                retain,
                reply: entry.reply,
                expiry: entry.expiry,
                seq: entry.seq,
                refusals: entry.refusals,
            });
        }
        // Resends waiting for a free slot are session state too: kept only by a session that
        // keeps messages (the broker may have answered Session Expiry 0 to a resume).
        if publish_waiters.keep_messages {
            slot.unacked.extend(publish_waiters.resend_parked.drain(..));
        }
        slot.unsent.extend(publish_waiters.parked.drain(..));
    }
    let error = waiter_error_for_outcome(outcome);
    fail_all_waiters(waiters, publish_waiters, inflight, &error);
}

/// Error for requests that were *waiting* (in flight, parked) when the session ended.
///
/// Whether the read or the write side noticed a dying connection first is timing, so a
/// transport or protocol loss is always [`AppError::ConnectionLost`] here: the request may
/// or may not have reached the broker. [`app_error_from_write_outcome`] stays for the one
/// command whose own write failed.
pub(super) fn waiter_error_for_outcome(outcome: &WriteOutcome) -> AppError {
    match outcome {
        WriteOutcome::CommandChannelClosed | WriteOutcome::ControlChannelClosed => AppError::CommandChannelClosed,
        WriteOutcome::Transport(_)
        | WriteOutcome::Protocol(_)
        | WriteOutcome::BrokerViolation(_)
        | WriteOutcome::Cancelled
        | WriteOutcome::Shutdown => AppError::ConnectionLost,
        #[cfg(test)]
        WriteOutcome::StubExit => AppError::CommandChannelClosed,
    }
}

pub(super) fn app_error_from_write_outcome(outcome: &WriteOutcome) -> AppError {
    match outcome {
        WriteOutcome::Transport(error) => AppError::SendFailed(error.to_string()),
        WriteOutcome::Protocol(error) | WriteOutcome::BrokerViolation(error) => AppError::SendFailed(error.to_string()),
        WriteOutcome::CommandChannelClosed | WriteOutcome::ControlChannelClosed => AppError::CommandChannelClosed,
        // Peer loss / graceful protocol close: waiters must not see "channel closed".
        WriteOutcome::Cancelled | WriteOutcome::Shutdown => AppError::ConnectionLost,
        #[cfg(test)]
        WriteOutcome::StubExit => AppError::CommandChannelClosed,
    }
}

#[cfg(test)]
mod tests {
    use super::merge_local_refusals;
    use crate::codec::SubscribeAckReason::{
        GrantedQos0 as G0, GrantedQos1 as G1, SharedSubscriptionNotSupported as Shared,
        WildcardSubscriptionsNotSupported as Wild,
    };

    /// Local refusals land at the positions the caller listed them, before, between and after
    /// the broker's answers.
    #[test]
    fn local_refusals_keep_the_callers_order() {
        assert_eq!(merge_local_refusals(vec![G0, G1], Vec::new()), [G0, G1]);
        assert_eq!(
            merge_local_refusals(vec![G1], vec![(0, Wild), (2, Shared)]),
            [Wild, G1, Shared]
        );
        assert_eq!(
            merge_local_refusals(vec![G0, G1], vec![(1, Wild), (2, Wild)]),
            [G0, Wild, Wild, G1]
        );
        assert_eq!(merge_local_refusals(vec![G0], vec![(1, Shared)]), [G0, Shared]);
    }

    /// A connection whose broker answered Session Expiry 0 keeps no messages: when it is lost,
    /// the resends still waiting for a slot fail at once instead of waiting in the carry for the
    /// next connection.
    #[test]
    fn a_session_that_keeps_no_messages_carries_no_parked_resend() {
        use std::num::NonZeroU16;
        use std::sync::{Arc, Mutex};

        use bytestring::ByteString;

        use super::super::{CarriedPublish, Carry, PublishWaiters, SubUnsubWaiters, WriteOutcome};
        use crate::codec::PublishMessage;
        use crate::connection::packet_id::InflightPots;
        use crate::error::TransportError;

        let carry = Arc::new(Mutex::new(Carry::default()));
        let mut publish_waiters = PublishWaiters::with_carry(Some(Arc::clone(&carry)), false);
        let (reply, ticket) = crate::connection::channels::publish_reply(true);
        publish_waiters.resend_parked.push_back(CarriedPublish {
            packet_id: NonZeroU16::MIN,
            message: PublishMessage {
                topic: ByteString::from_static("t"),
                payload: bytes::Bytes::from_static(b"x"),
                properties: Default::default(),
            },
            retain: false,
            reply,
            expiry: None,
            seq: 0,
            refusals: 0,
        });
        let mut inflight = InflightPots::new(NonZeroU16::MIN);
        super::fail_waiters_for_outcome(
            &mut SubUnsubWaiters::new(),
            &mut publish_waiters,
            &mut inflight,
            &WriteOutcome::Transport(TransportError::Connection("reset".into())),
        );
        assert!(carry.lock().expect("carry").unacked.is_empty());
        let mut rx = ticket.rx;
        assert!(matches!(rx.try_recv(), Ok(Err(_))), "the resend failed at once");
    }
}
