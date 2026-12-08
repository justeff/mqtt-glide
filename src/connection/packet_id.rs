//! Packet-identifier allocation with separate publish vs subscribe/unsubscribe pots.
//!
//! Outbound PUBLISH waiters and SUBSCRIBE/UNSUBSCRIBE waiters use
//! **separate inflight pots** (distinct waiter maps). MQTT still requires every
//! outstanding Packet Identifier to be unique across all packet types
//! ([MQTT-2.2.1-3]), so allocation draws from one shared unused-ID space while
//! recording ownership in the matching pot.
//!
//! Publish IDs are allocated in `1..=publish_capacity` via a dense [`Vec`] slot table
//! (ID = index). Subscribe/unsubscribe take IDs above that window when one is free, so they
//! do not shrink it; one that still lands inside counts against the publish capacity. IDs
//! with value ≥ `slots.len()` live in a small [`HashSet`]. Growing the table migrates any
//! overlapping `subscribe_high` entries into slots so that invariant stays exact.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};
use std::num::NonZeroU16;

use crate::BackpressureKind;
use crate::error::ClientError;

/// Map keyed by Packet Identifier, for the per-packet waiter tables on the write path.
pub(crate) type PacketIdMap<V> = HashMap<NonZeroU16, V, BuildHasherDefault<PacketIdHasher>>;

/// Hasher for Packet Identifier keys: small integers this client allocates itself, so the
/// default SipHash's flooding resistance buys nothing and costs a lookup per PUBACK. A
/// Fibonacci multiply is a bijection on the low bits (bucket index) and spreads the ids over
/// the high bits the table's probe tags use.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct PacketIdHasher(u64);

impl Hasher for PacketIdHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write_u16(&mut self, id: u16) {
        self.0 = u64::from(id).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    }

    /// Only reached if a key type hashes as bytes; never for `NonZeroU16`.
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0.rotate_left(8) ^ u64::from(byte)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
        }
    }
}

/// Occupancy of one packet-id slot in `1..=publish_capacity` (and retained larger tables).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Slot {
    #[default]
    Free,
    Publish,
    Subscribe,
    /// An unacknowledged publish of the resumed session waits for window room to be resent
    /// under this id ([`InflightPots::hold_publish`]): taken, but not counted in the window.
    Held,
}

/// Separate publish and subscribe/unsubscribe inflight pots over a shared ID space.
///
/// Publish allocation uses a dense slot `Vec` sized to the Receive Maximum window.
#[derive(Debug)]
pub(crate) struct InflightPots {
    /// Index = packet id; index 0 unused. Length is at least `publish_capacity + 1`.
    slots: Vec<Slot>,
    /// Subscribe/unsubscribe IDs with value ≥ `slots.len()` (outside the dense table).
    subscribe_high: HashSet<NonZeroU16>,
    /// Outstanding publish IDs (soft-capped by [`Self::publish_capacity`]).
    publish_count: u16,
    /// Subscribe/unsubscribe IDs inside `1..=publish_capacity`: they take publish slots.
    subscribe_in_window: u16,
    /// Next publish candidate in `1..=publish_capacity`.
    next_publish: u16,
    /// Next subscribe/unsubscribe candidate in `1..=u16::MAX`.
    next_control: u16,
    /// Soft cap on concurrent publish IDs (CONNACK `server_receive_maximum` / CONNECT window).
    publish_capacity: u16,
}

impl InflightPots {
    /// Creates empty pots with a publish capacity (typically `server_receive_maximum`).
    pub(crate) fn new(publish_capacity: NonZeroU16) -> Self {
        let cap = publish_capacity.get();
        Self {
            slots: vec![Slot::Free; usize::from(cap) + 1],
            subscribe_high: HashSet::new(),
            publish_count: 0,
            subscribe_in_window: 0,
            next_publish: 1,
            next_control: 1,
            publish_capacity: cap,
        }
    }

    /// Allocates a Packet Identifier for an outbound QoS > 0 PUBLISH.
    ///
    /// IDs are chosen from `1..=publish_capacity` only (dense slot table).
    #[allow(clippy::expect_used, reason = "the publish window starts at 1")]
    pub(crate) fn alloc_publish(&mut self) -> Result<NonZeroU16, ClientError> {
        if !self.has_publish_capacity() {
            return Err(ClientError::Backpressure(BackpressureKind::PacketIdentifiers));
        }
        self.ensure_slot_len(usize::from(self.publish_capacity) + 1);

        let mut candidate = Self::normalize_publish_id(self.next_publish, self.publish_capacity);
        for _ in 0..self.publish_capacity {
            let index = usize::from(candidate);
            // Invariant: IDs in `1..slots.len()` are never also in `subscribe_high`.
            if self.slots[index] == Slot::Free {
                self.slots[index] = Slot::Publish;
                self.publish_count += 1;
                self.next_publish = Self::next_publish_after(candidate, self.publish_capacity);
                return Ok(NonZeroU16::new(candidate).expect("publish window starts at 1"));
            }
            candidate = Self::next_publish_after(candidate, self.publish_capacity);
        }
        Err(ClientError::Backpressure(BackpressureKind::PacketIdentifiers))
    }

    /// Claims a specific publish ID carried over from the previous connection of a resumed
    /// session ([MQTT-4.4.0-1]: resend with the original Packet Identifier).
    ///
    /// The ID may lie above the current window when the broker lowered its Receive
    /// Maximum; it still counts towards [`Self::has_publish_capacity`]. Returns `false`
    /// when the ID is already in use.
    pub(crate) fn reserve_publish(&mut self, id: NonZeroU16) -> bool {
        if self.in_use(id) && !self.is_held(id) {
            return false;
        }
        self.ensure_slot_len(usize::from(id.get()) + 1);
        self.slots[usize::from(id.get())] = Slot::Publish;
        self.publish_count += 1;
        true
    }

    /// Keeps `id` from every other packet while the unacknowledged publish carried under it
    /// waits for window room, without counting it against the window: the session still owns
    /// the id ([MQTT-2.2.1-3]), and a SUBSCRIBE that took it in the meantime left the publish
    /// nothing to be resent under. [`Self::reserve_publish`] takes it over.
    pub(crate) fn hold_publish(&mut self, id: NonZeroU16) -> bool {
        if self.in_use(id) {
            return false;
        }
        self.ensure_slot_len(usize::from(id.get()) + 1);
        self.slots[usize::from(id.get())] = Slot::Held;
        true
    }

    fn is_held(&self, id: NonZeroU16) -> bool {
        self.slots.get(usize::from(id.get())) == Some(&Slot::Held)
    }

    /// Whether [`Self::alloc_publish`] can hand out another publish ID right now.
    #[inline]
    pub(crate) fn has_publish_capacity(&self) -> bool {
        u32::from(self.publish_count) + u32::from(self.subscribe_in_window) < u32::from(self.publish_capacity)
    }

    /// Allocates a Packet Identifier for SUBSCRIBE or UNSUBSCRIBE: above the publish window
    /// when one is free there, inside it only when the space above is exhausted.
    #[allow(clippy::expect_used, reason = "the window and the ids above it start at 1")]
    pub(crate) fn alloc_subscribe(&mut self) -> Result<NonZeroU16, ClientError> {
        let above = self.publish_capacity.saturating_add(1);
        if above > self.publish_capacity {
            let span = u16::MAX - above + 1;
            for _ in 0..span {
                let candidate = if self.next_control < above {
                    above
                } else {
                    self.next_control
                };
                self.next_control = if candidate == u16::MAX { above } else { candidate + 1 };
                let id = NonZeroU16::new(candidate).expect("above the window is non-zero");
                if !self.in_use(id) {
                    self.mark_subscribe(id);
                    return Ok(id);
                }
            }
        }
        for candidate in 1..=self.publish_capacity {
            let id = NonZeroU16::new(candidate).expect("window starts at 1");
            if !self.in_use(id) {
                self.mark_subscribe(id);
                return Ok(id);
            }
        }
        Err(ClientError::Backpressure(BackpressureKind::PacketIdentifiers))
    }

    /// Releases a publish-owned Packet Identifier after PUBACK, encode failure, or session teardown.
    pub(crate) fn release_publish(&mut self, id: NonZeroU16) {
        let index = usize::from(id.get());
        if index < self.slots.len() && self.slots[index] == Slot::Publish {
            self.slots[index] = Slot::Free;
            self.publish_count = self.publish_count.saturating_sub(1);
        }
    }

    /// Resizes the publish inflight soft cap (CONNACK `server_receive_maximum`).
    ///
    /// Does not evict outstanding IDs; only affects subsequent [`Self::alloc_publish`] calls.
    /// Growing extends the slot table and migrates overlapping [`Self::subscribe_high`]
    /// entries into slots; shrinking leaves existing slots in place.
    #[allow(clippy::expect_used, reason = "the window holds at most u16::MAX slots")]
    pub(crate) fn set_publish_capacity(&mut self, publish_capacity: NonZeroU16) {
        let cap = publish_capacity.get();
        self.publish_capacity = cap;
        self.ensure_slot_len(usize::from(cap) + 1);
        if self.next_publish == 0 || self.next_publish > cap {
            self.next_publish = 1;
        }
        let in_window = self.slots[1..=usize::from(cap)]
            .iter()
            .filter(|slot| **slot == Slot::Subscribe)
            .count();
        self.subscribe_in_window = u16::try_from(in_window).expect("window holds at most u16::MAX slots");
    }

    /// Current publish soft-cap.
    #[cfg(test)]
    pub(crate) fn publish_capacity(&self) -> u16 {
        self.publish_capacity
    }

    /// Releases a subscribe-owned Packet Identifier after SUBACK/UNSUBACK, send failure, or session teardown.
    pub(crate) fn release_subscribe(&mut self, id: NonZeroU16) {
        let index = usize::from(id.get());
        if index < self.slots.len() && self.slots[index] == Slot::Subscribe {
            self.slots[index] = Slot::Free;
            if id.get() <= self.publish_capacity {
                self.subscribe_in_window -= 1;
            }
            return;
        }
        self.subscribe_high.remove(&id);
    }

    /// Returns whether `id` is currently held in the publish pot.
    #[cfg(test)]
    pub(crate) fn publish_contains(&self, id: NonZeroU16) -> bool {
        let index = usize::from(id.get());
        index < self.slots.len() && self.slots[index] == Slot::Publish
    }

    /// Returns whether `id` is currently held in the subscribe pot.
    #[cfg(test)]
    pub(crate) fn subscribe_contains(&self, id: NonZeroU16) -> bool {
        let index = usize::from(id.get());
        if index < self.slots.len() && self.slots[index] == Slot::Subscribe {
            return true;
        }
        self.subscribe_high.contains(&id)
    }

    fn in_use(&self, id: NonZeroU16) -> bool {
        let index = usize::from(id.get());
        if index < self.slots.len() && self.slots[index] != Slot::Free {
            return true;
        }
        self.subscribe_high.contains(&id)
    }

    fn mark_subscribe(&mut self, id: NonZeroU16) {
        let index = usize::from(id.get());
        if index < self.slots.len() {
            debug_assert_eq!(self.slots[index], Slot::Free);
            self.slots[index] = Slot::Subscribe;
            if id.get() <= self.publish_capacity {
                self.subscribe_in_window += 1;
            }
        } else {
            self.subscribe_high.insert(id);
        }
    }

    fn ensure_slot_len(&mut self, len: usize) {
        if self.slots.len() >= len {
            return;
        }
        self.slots.resize(len, Slot::Free);
        self.migrate_subscribe_high_into_slots();
    }

    /// Moves `subscribe_high` IDs that now fall inside `slots` into the dense table.
    ///
    /// Keeps the invariant: every ID in `subscribe_high` has `id.get() as usize >= slots.len()`.
    fn migrate_subscribe_high_into_slots(&mut self) {
        if self.subscribe_high.is_empty() {
            return;
        }
        let limit = self.slots.len();
        let mut still_high = HashSet::new();
        for id in self.subscribe_high.drain() {
            let index = usize::from(id.get());
            if index < limit {
                debug_assert_eq!(self.slots[index], Slot::Free);
                self.slots[index] = Slot::Subscribe;
            } else {
                still_high.insert(id);
            }
        }
        self.subscribe_high = still_high;
    }

    const fn normalize_publish_id(id: u16, capacity: u16) -> u16 {
        if id == 0 || id > capacity { 1 } else { id }
    }

    const fn next_publish_after(id: u16, capacity: u16) -> u16 {
        if id >= capacity { 1 } else { id + 1 }
    }
}

#[cfg(test)]
mod tests {
    use std::hash::BuildHasher;

    use super::*;
    use nonzero_ext::nonzero;

    #[test]
    fn subscribe_packet_ids_do_not_collide_with_publish_inflight() {
        let mut pots = InflightPots::new(nonzero!(2u16));
        let publish_a = pots.alloc_publish().expect("publish a");
        let publish_b = pots.alloc_publish().expect("publish b");
        assert!(matches!(pots.alloc_publish(), Err(ClientError::Backpressure(_))));
        let subscribe = pots.alloc_subscribe().expect("subscribe must still allocate");

        assert_ne!(subscribe, publish_a);
        assert_ne!(subscribe, publish_b);
        assert!(pots.publish_contains(publish_a));
        assert!(pots.publish_contains(publish_b));
        assert!(!pots.publish_contains(subscribe));
        assert!(pots.subscribe_contains(subscribe));
        assert!(!pots.subscribe_contains(publish_a));
    }

    /// A SUBSCRIBE waiting for its SUBACK must not take one of the broker's Receive Maximum
    /// slots: its id comes from above the publish window.
    #[test]
    fn subscribe_ids_stay_out_of_the_publish_window() {
        let mut pots = InflightPots::new(nonzero!(2u16));
        let subscribe = pots.alloc_subscribe().expect("subscribe");
        assert!(
            subscribe.get() > 2,
            "subscribe id {subscribe} inside the publish window"
        );
        pots.alloc_publish().expect("first publish");
        pots.alloc_publish()
            .expect("second publish: the full window is still free for publishes");
        assert!(!pots.has_publish_capacity());
    }

    /// Without room above the window a subscribe id lands inside it and then counts against
    /// the publish capacity, so a publish parks instead of failing on a missing id.
    #[test]
    fn subscribe_id_inside_the_window_counts_against_publish_capacity() {
        let mut pots = InflightPots::new(nonzero!(65535u16));
        pots.set_publish_capacity(nonzero!(65535u16));
        let subscribe = pots.alloc_subscribe().expect("subscribe");
        assert!(pots.subscribe_contains(subscribe));
        for _ in 0..65534 {
            pots.alloc_publish().expect("publish");
        }
        assert!(!pots.has_publish_capacity(), "the subscribe holds the last slot");
        assert!(matches!(pots.alloc_publish(), Err(ClientError::Backpressure(_))));
        pots.release_subscribe(subscribe);
        assert!(pots.has_publish_capacity());
        pots.alloc_publish().expect("slot freed by the SUBACK");
    }

    #[test]
    fn releasing_publish_id_does_not_clear_subscribe_waiter() {
        let mut pots = InflightPots::new(nonzero!(4u16));
        let publish = pots.alloc_publish().expect("publish");
        let subscribe = pots.alloc_subscribe().expect("subscribe");
        pots.release_publish(publish);
        assert!(!pots.publish_contains(publish));
        assert!(pots.subscribe_contains(subscribe));
    }

    /// An identifier in use is not assigned again until its PUBLISH completes ([MQTT-4.3.2-1]).
    #[test]
    fn publish_packet_id_remains_allocated_until_explicit_release() {
        let mut pots = InflightPots::new(nonzero!(1u16));
        let id = pots.alloc_publish().expect("publish");
        assert!(pots.publish_contains(id));
        assert!(
            matches!(pots.alloc_publish(), Err(ClientError::Backpressure(_))),
            "ID must stay held until definitive completion (PUBACK / encode error / session teardown)"
        );
        pots.release_publish(id);
        assert!(!pots.publish_contains(id));
        let _reused = pots
            .alloc_publish()
            .expect("capacity must free for a new alloc after definitive release");
    }

    #[test]
    fn set_publish_capacity_applies_connack_server_receive_maximum() {
        let mut pots = InflightPots::new(nonzero!(1024u16));
        assert_eq!(pots.publish_capacity(), 1024);
        pots.set_publish_capacity(nonzero!(1u16));
        assert_eq!(pots.publish_capacity(), 1);
        let _first = pots.alloc_publish().expect("first");
        assert!(
            matches!(pots.alloc_publish(), Err(ClientError::Backpressure(_))),
            "after CONNACK reseed, outbound QoS1 inflight must respect server_receive_maximum"
        );
    }

    #[test]
    fn publish_ids_stay_within_receive_maximum_window() {
        let mut pots = InflightPots::new(nonzero!(4u16));
        for _ in 0..4 {
            let id = pots.alloc_publish().expect("publish");
            assert!(id.get() <= 4, "publish id {} outside 1..=4", id.get());
        }
        assert!(matches!(pots.alloc_publish(), Err(ClientError::Backpressure(_))));
    }

    #[test]
    fn growing_capacity_extends_publish_window() {
        let mut pots = InflightPots::new(nonzero!(1u16));
        let first = pots.alloc_publish().expect("first");
        assert_eq!(first.get(), 1);
        pots.set_publish_capacity(nonzero!(2u16));
        let second = pots.alloc_publish().expect("second after grow");
        assert_eq!(second.get(), 2);
    }

    #[test]
    fn growing_capacity_migrates_subscribe_high_into_slots() {
        let mut pots = InflightPots::new(nonzero!(1u16));
        let _publish = pots.alloc_publish().expect("fill publish window");
        // With capacity 1, subscribe must take id ≥ 2 → `subscribe_high`.
        let subscribe = pots.alloc_subscribe().expect("subscribe outside window");
        assert!(subscribe.get() >= 2);
        assert!(pots.subscribe_high.contains(&subscribe));

        pots.set_publish_capacity(nonzero!(8u16));
        assert!(
            !pots.subscribe_high.contains(&subscribe),
            "grow must migrate overlapping subscribe ids out of subscribe_high"
        );
        assert!(pots.subscribe_contains(subscribe));
        assert_eq!(pots.slots[usize::from(subscribe.get())], Slot::Subscribe);

        // Migrated occupancy must still block publish reuse of that id.
        pots.release_publish(NonZeroU16::new(1).expect("nz"));
        let mut allocated = 0u16;
        loop {
            match pots.alloc_publish() {
                Ok(id) => {
                    assert_ne!(id, subscribe);
                    allocated += 1;
                }
                Err(ClientError::Backpressure(_)) => break,
                Err(other) => panic!("unexpected error: {other:?}"),
            }
        }
        assert_eq!(
            allocated, 7,
            "8-slot window with one migrated subscribe leaves 7 publish ids"
        );
    }

    /// Ids rotate through the window: the one freed last is the last to be handed out again.
    #[test]
    fn publish_ids_rotate_through_the_window() {
        let mut pots = InflightPots::new(nonzero!(4u16));
        let first = pots.alloc_publish().expect("1");
        pots.alloc_publish().expect("2");
        pots.release_publish(first);
        let order: Vec<u16> = (0..3).map(|_| pots.alloc_publish().expect("free id").get()).collect();
        assert_eq!(order, [3, 4, 1]);
    }

    /// A resumed session resends with the original identifier even when the broker lowered its
    /// Receive Maximum below it ([MQTT-4.4.0-1]); the id still counts against the window.
    #[test]
    fn reserved_publish_id_above_the_window_is_held() {
        let mut pots = InflightPots::new(nonzero!(2u16));
        let reserved = nonzero!(5u16);
        assert!(pots.reserve_publish(reserved));
        assert!(pots.publish_contains(reserved));
        assert!(!pots.reserve_publish(reserved), "already in use");
        pots.alloc_publish().expect("one slot left");
        assert!(!pots.has_publish_capacity(), "the reserved id takes the other slot");
        pots.release_publish(reserved);
        assert!(!pots.publish_contains(reserved));
        assert!(pots.has_publish_capacity());
    }

    /// An id held for a parked resend is out of reach of SUBSCRIBE and new publishes but does
    /// not count against the window until the resend takes it over.
    #[test]
    fn held_publish_id_is_kept_from_other_packets() {
        let mut pots = InflightPots::new(nonzero!(2u16));
        let held = nonzero!(3u16);
        assert!(pots.hold_publish(held));
        assert!(pots.has_publish_capacity(), "not counted against the window");
        assert_ne!(pots.alloc_subscribe().expect("subscribe id"), held);
        assert!(!pots.hold_publish(held), "already held");
        assert!(pots.reserve_publish(held), "the resend takes it over");
        assert!(pots.publish_contains(held));
        assert!(!pots.reserve_publish(held), "now in use");
    }

    /// A subscribe id goes inside the publish window only once every id above it is taken.
    #[test]
    fn subscribe_searches_every_id_above_the_window() {
        let mut pots = InflightPots::new(nonzero!(1u16));
        let above: Vec<NonZeroU16> = (2..=u16::MAX).map(|_| pots.alloc_subscribe().expect("above")).collect();
        assert!(above.iter().all(|id| id.get() > 1));
        let top = nonzero!(65535u16);
        pots.release_subscribe(top);
        assert_eq!(pots.alloc_subscribe().expect("the freed top id"), top);
        assert_eq!(pots.alloc_subscribe().expect("only the window is left").get(), 1);
        assert!(!pots.has_publish_capacity());
    }

    #[test]
    fn growing_capacity_keeps_subscribe_ids_beyond_the_table_high() {
        let mut pots = InflightPots::new(nonzero!(1u16));
        let inside = pots.alloc_subscribe().expect("2");
        let beyond = pots.alloc_subscribe().expect("3");
        pots.set_publish_capacity(nonzero!(2u16));
        assert_eq!(pots.slots[usize::from(inside.get())], Slot::Subscribe);
        assert!(pots.subscribe_high.contains(&beyond));
        assert!(pots.subscribe_contains(inside) && pots.subscribe_contains(beyond));
        assert_eq!(pots.alloc_publish().expect("one slot left").get(), 1);
        assert!(
            !pots.has_publish_capacity(),
            "the migrated subscribe takes the other slot"
        );
    }

    #[test]
    fn releasing_an_id_outside_the_table_is_a_no_op() {
        let mut pots = InflightPots::new(nonzero!(4u16));
        let outside = NonZeroU16::new(u16::try_from(pots.slots.len()).expect("small")).expect("nz");
        pots.release_publish(outside);
        pots.release_subscribe(outside);
        assert!(pots.has_publish_capacity());
    }

    /// Consecutive ids land in distinct buckets of every power-of-two table that fits them.
    #[test]
    fn packet_id_hasher_is_a_bijection_on_the_low_bits() {
        let build = BuildHasherDefault::<PacketIdHasher>::default();
        for bits in [4u32, 10, 15] {
            let mask = (1u64 << bits) - 1;
            let buckets: HashSet<u64> = (1..=1u16 << bits)
                .map(|id| build.hash_one(NonZeroU16::new(id).expect("nz")) & mask)
                .collect();
            assert_eq!(buckets.len(), 1 << bits, "{bits} bits");
        }
    }

    /// With a window of several, only the identifier that was released is handed out again, and
    /// never one that is still outstanding ([MQTT-2.2.1-3], [MQTT-4.3.2-1]).
    #[test]
    fn released_publish_id_is_reused_while_the_others_stay_reserved() {
        let mut pots = InflightPots::new(nonzero!(4u16));
        let mut outstanding: Vec<NonZeroU16> = (0..4).map(|_| pots.alloc_publish().expect("alloc")).collect();
        let distinct: HashSet<_> = outstanding.iter().collect();
        assert_eq!(distinct.len(), 4, "four outstanding ids must differ: {outstanding:?}");
        assert!(matches!(pots.alloc_publish(), Err(ClientError::Backpressure(_))));

        // Release in a scrambled order, every time with the counter somewhere else.
        for round in 0..12 {
            let released = outstanding.remove((round * 3) % outstanding.len());
            pots.release_publish(released);
            let again = pots.alloc_publish().expect("a slot was released");
            assert_eq!(again, released, "round {round}: only the released id is free");
            outstanding.push(again);
            let distinct: HashSet<_> = outstanding.iter().collect();
            assert_eq!(distinct.len(), 4, "round {round}: duplicate in {outstanding:?}");
        }
    }
}
