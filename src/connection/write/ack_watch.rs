//! The ack watchdog: ends a connection whose broker stopped answering the client's requests.
//!
//! Pings keep such a connection looking healthy, while each QoS 1 publish the broker drops
//! keeps its Packet Identifier, and so a slot of the broker's Receive Maximum, until the
//! connection ends; the client slowly stops. MQTT has no resend on a live connection
//! ([MQTT-4.4.0-1]), so ending it is the only way to get the slots back.
//!
//! The watchdog looks every half timeout while anything is outstanding. It fires when the
//! oldest in-flight publish stayed the oldest for two looks in a row, or a SUBSCRIBE or
//! UNSUBSCRIBE stayed unanswered for two looks after the first one that saw it: between one
//! and one and a half timeouts. A broker that keeps acknowledging moves the oldest publish
//! along and is never blamed, however long its window takes; one dropped publish stays the
//! oldest and is caught. A look after an interval in which the client itself was the
//! bottleneck (the read task waited on a full inbound handoff, or a flush waited on a full
//! socket and then moved) is not counted, and the watch starts over.

use std::sync::atomic::AtomicU32;
use std::time::Duration;

use crate::connection::read::HandoffStall;
use crate::error::Awaited;

pub(super) struct AckWatch {
    /// How long a request may stay unanswered.
    limit: Duration,
    /// Looks counted so far.
    counted: u32,
    /// Send order of the oldest in-flight publish, and the counted look that first saw it.
    head: Option<(u64, u32)>,
    hold_up: HoldUp,
}

/// Tells whether the client itself was the bottleneck between two looks, so that a request
/// it kept from being answered (an answer unread in the socket) is not blamed on the broker.
#[derive(Default)]
pub(super) struct HoldUp {
    /// [`HandoffStall::events`] at the previous look.
    seen_handoff: u32,
    /// The write task's blocked-flush progress counter at the previous look.
    seen_progress: u32,
    /// [`HandoffStall::reading_state`]'s drain count at the previous look.
    seen_drained: u32,
}

impl HoldUp {
    /// Whether the client was the bottleneck since the previous look: the read task waited on
    /// a full inbound handoff, a flush waited on a full socket and then moved, or the read task
    /// was busy without once reading the socket dry.
    pub(super) fn since_last_look(&mut self, handoff: &HandoffStall, blocked_progress: &AtomicU32) -> bool {
        // The flag before the count: a wait that ends between the two loads is then either still
        // set or already counted (see `HandoffStall::end`).
        let stalled = handoff.is_stalled();
        let events = handoff.events();
        let handoff_waited = std::mem::replace(&mut self.seen_handoff, events) != events;
        // A flush found the socket full and got bytes out since the last look: the broker's TCP
        // acknowledged data, so the broker is alive.
        let progress = blocked_progress.load(std::sync::atomic::Ordering::Relaxed);
        let flush_waited = std::mem::replace(&mut self.seen_progress, progress) != progress;
        // Busy the whole interval without once reading the socket dry (an inline handler that
        // blocks, a long backlog): an answer may sit unread in it.
        let (reading_idle, drained) = handoff.reading_state();
        let read_busy = std::mem::replace(&mut self.seen_drained, drained) == drained && !reading_idle;
        stalled || handoff_waited || flush_waited || read_busy
    }
}

impl AckWatch {
    /// `None` when the watchdog is off.
    pub(super) fn new(limit: Option<Duration>) -> Option<Self> {
        limit.filter(|limit| !limit.is_zero()).map(|limit| Self {
            limit,
            counted: 0,
            head: None,
            hold_up: HoldUp::default(),
        })
    }

    pub(super) fn limit(&self) -> Duration {
        self.limit
    }

    /// Time between two looks.
    pub(super) fn interval(&self) -> Duration {
        self.limit / 2
    }

    /// Whether the client was the bottleneck since the previous look.
    pub(super) fn client_held_up(&mut self, handoff: &HandoffStall, blocked_progress: &AtomicU32) -> bool {
        self.hold_up.since_last_look(handoff, blocked_progress)
    }

    /// One look. `head` is the send order of the oldest in-flight publish; `requests` the
    /// outstanding SUBSCRIBEs and UNSUBSCRIBEs with the counted look that first saw each.
    /// Returns what the broker failed to answer, if it did.
    pub(super) fn look<'a>(
        &mut self,
        held_up: bool,
        head: Option<u64>,
        requests: impl Iterator<Item = (&'a mut Option<u32>, Awaited)>,
    ) -> Option<Awaited> {
        if held_up {
            self.head = None;
            for (seen, _) in requests {
                *seen = None;
            }
            return None;
        }
        self.counted = self.counted.wrapping_add(1);
        let now = self.counted;
        let mut verdict = None;
        match (head, self.head) {
            (Some(seq), Some((watched, since))) if seq == watched => {
                if now.wrapping_sub(since) >= 2 {
                    verdict = Some(Awaited::PubAck);
                }
            }
            (head, _) => self.head = head.map(|seq| (seq, now)),
        }
        for (seen, awaited) in requests {
            match *seen {
                Some(since) if now.wrapping_sub(since) >= 2 => {
                    verdict = verdict.or(Some(awaited));
                }
                Some(_) => {}
                None => *seen = Some(now),
            }
        }
        verdict
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use super::*;

    fn watch() -> AckWatch {
        AckWatch::new(Some(Duration::from_secs(30))).expect("on")
    }

    fn no_requests<'a>() -> std::iter::Empty<(&'a mut Option<u32>, Awaited)> {
        std::iter::empty()
    }

    #[test]
    fn off_without_a_limit() {
        assert!(AckWatch::new(None).is_none());
        assert!(AckWatch::new(Some(Duration::ZERO)).is_none());
        assert_eq!(watch().interval(), Duration::from_secs(15));
    }

    /// The oldest publish fires on the second look after the one that first saw it.
    #[test]
    fn a_publish_that_stays_the_oldest_fires_on_the_third_look() {
        let mut watch = watch();
        assert_eq!(watch.look(false, Some(7), no_requests()), None);
        assert_eq!(watch.look(false, Some(7), no_requests()), None);
        assert_eq!(watch.look(false, Some(7), no_requests()), Some(Awaited::PubAck));
    }

    /// A broker that keeps acknowledging moves the oldest publish on and is never blamed.
    #[test]
    fn a_moving_head_never_fires() {
        let mut watch = watch();
        for seq in 0..100 {
            assert_eq!(watch.look(false, Some(seq), no_requests()), None);
        }
        assert_eq!(watch.look(false, None, no_requests()), None);
        assert_eq!(watch.look(false, Some(100), no_requests()), None);
    }

    /// A look after the client held things up is not counted and starts the watch over.
    #[test]
    fn a_held_up_interval_starts_over() {
        let mut watch = watch();
        let mut subscribe = None;
        let mut look = |watch: &mut AckWatch, held_up| {
            watch.look(held_up, Some(1), std::iter::once((&mut subscribe, Awaited::SubAck)))
        };
        assert_eq!(look(&mut watch, false), None);
        assert_eq!(look(&mut watch, false), None);
        assert_eq!(look(&mut watch, true), None);
        assert_eq!(look(&mut watch, false), None);
        assert_eq!(look(&mut watch, false), None);
        assert_eq!(look(&mut watch, false), Some(Awaited::PubAck));
    }

    fn both<'a>(
        subscribe: &'a mut Option<u32>,
        unsubscribe: &'a mut Option<u32>,
    ) -> impl Iterator<Item = (&'a mut Option<u32>, Awaited)> {
        [(subscribe, Awaited::SubAck), (unsubscribe, Awaited::UnsubAck)].into_iter()
    }

    #[test]
    fn an_unanswered_request_fires_two_looks_after_the_first_that_saw_it() {
        let mut watch = watch();
        let mut subscribe = None;
        let mut unsubscribe = None;
        assert_eq!(
            watch.look(false, None, std::iter::once((&mut subscribe, Awaited::SubAck))),
            None
        );
        assert_eq!(watch.look(false, None, both(&mut subscribe, &mut unsubscribe)), None);
        assert_eq!(
            watch.look(false, None, both(&mut subscribe, &mut unsubscribe)),
            Some(Awaited::SubAck)
        );
        assert_eq!(
            watch.look(false, None, std::iter::once((&mut unsubscribe, Awaited::UnsubAck))),
            Some(Awaited::UnsubAck)
        );
    }

    #[test]
    fn the_client_held_up_when_the_handoff_or_a_blocked_flush_moved() {
        let mut watch = watch();
        let handoff = HandoffStall::default();
        handoff.socket_drained();
        let progress = AtomicU32::new(0);
        assert!(!watch.client_held_up(&handoff, &progress));
        progress.fetch_add(1, Ordering::Relaxed);
        assert!(watch.client_held_up(&handoff, &progress));
        assert!(!watch.client_held_up(&handoff, &progress));
        let wait = handoff.begin();
        assert!(watch.client_held_up(&handoff, &progress));
        assert!(watch.client_held_up(&handoff, &progress), "still waiting");
        drop(wait);
        assert!(watch.client_held_up(&handoff, &progress), "the wait ended since");
        assert!(!watch.client_held_up(&handoff, &progress));
    }

    /// A read task busy the whole interval without reading the socket dry (an inline handler
    /// that blocks) holds the client up; one that drained it once, or waits for it, does not.
    #[test]
    fn a_read_task_busy_the_whole_interval_holds_the_client_up() {
        let mut watch = watch();
        let handoff = HandoffStall::default();
        let progress = AtomicU32::new(0);
        handoff.socket_drained();
        assert!(!watch.client_held_up(&handoff, &progress), "waits for the socket");
        handoff.reading();
        assert!(watch.client_held_up(&handoff, &progress), "busy since the last look");
        handoff.socket_drained();
        handoff.reading();
        assert!(
            !watch.client_held_up(&handoff, &progress),
            "drained the socket meanwhile"
        );
        assert!(
            watch.client_held_up(&handoff, &progress),
            "busy again the whole interval"
        );
    }
}
