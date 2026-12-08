//! Per-connection Topic Alias state (§3.3.2.3.4).
//!
//! Aliases only live as long as one network connection; both maps are created fresh for
//! every connection, so nothing here survives a reconnect ([MQTT-3.3.2-7]).

use std::collections::HashMap;
use std::num::NonZeroU16;

use bytestring::ByteString;

use crate::codec::{OutboundTopicAlias, PublishPacket};
use crate::error::ProtocolError;

/// Resolves Topic Aliases the broker uses towards us (bounded by the Topic Alias Maximum we
/// advertised in CONNECT).
#[derive(Debug, Clone)]
pub(crate) struct InboundTopicAliases {
    /// Index = alias; index 0 unused.
    topics: Vec<Option<ByteString>>,
}

impl InboundTopicAliases {
    pub(crate) fn new(maximum: u16) -> Self {
        Self {
            topics: vec![None; usize::from(maximum) + 1],
        }
    }

    fn maximum(&self) -> usize {
        self.topics.len() - 1
    }

    /// Replaces an aliased PUBLISH's topic with the bound one (or records a new binding) and
    /// clears the wire alias. Alias 0, an alias above our maximum, or an unbound alias with
    /// an empty topic are protocol errors ([MQTT-3.3.2-7], [MQTT-3.3.2-10], §3.3.2.3.4).
    pub(crate) fn resolve(&mut self, packet: &mut PublishPacket) -> Result<(), ProtocolError> {
        let Some(alias) = packet.wire_topic_alias.take() else {
            return Ok(());
        };
        let index = usize::from(alias.get());
        if index > self.maximum() {
            return Err(ProtocolError::TopicAliasNotSupported);
        }
        if packet.message.topic.is_empty() {
            let topic = self.topics[index]
                .as_ref()
                .ok_or_else(|| ProtocolError::Violation(format!("PUBLISH used unbound Topic Alias {alias}")))?;
            packet.message.topic = topic.clone();
        } else {
            // A copy, not the frame's slice: the binding lives as long as the connection, and a
            // slice would keep the whole PUBLISH it arrived in (payload included) in memory.
            self.topics[index] = Some(ByteString::from(&*packet.message.topic));
        }
        Ok(())
    }
}

/// The DISCONNECT reason for a [`InboundTopicAliases::resolve`] error: 0x94 Topic Alias
/// invalid for an alias above the maximum ([MQTT-3.3.2-10]), 0x82 Protocol Error for one that
/// was never bound on this connection (§3.3.4).
pub(crate) fn disconnect_reason(error: &ProtocolError) -> crate::codec::DisconnectReason {
    match error {
        ProtocolError::TopicAliasNotSupported => crate::codec::DisconnectReason::TopicAliasInvalid,
        _ => crate::codec::DisconnectReason::ProtocolError,
    }
}

/// Chooses Topic Aliases for outbound PUBLISHes: at most `capacity` topics are bound, the
/// least recently used one is rebound when all aliases are taken.
///
/// [`Self::choose`] only proposes; [`Self::commit`] records the binding once the PUBLISH is
/// actually encoded, so a rejected publish can never leave an alias the broker has not
/// seen bound locally.
///
/// The bindings form a list from the most to the least recently used, linked through their
/// slots, so finding the one to rebind takes constant time at any capacity (up to 65 535).
#[derive(Debug)]
pub(crate) struct OutboundTopicAliases {
    by_topic: HashMap<ByteString, NonZeroU16>,
    /// Index = alias - 1.
    slots: Vec<AliasSlot>,
    capacity: u16,
    /// Slot of the most recently used binding ([`NONE`] while empty).
    newest: usize,
    /// Slot of the least recently used binding, the next to rebind once all are taken.
    oldest: usize,
}

#[derive(Debug)]
struct AliasSlot {
    topic: ByteString,
    /// The slot used next after this one ([`NONE`] for the newest).
    newer: usize,
    /// The slot used last before this one ([`NONE`] for the oldest).
    older: usize,
}

/// No slot.
const NONE: usize = usize::MAX;

impl Default for OutboundTopicAliases {
    fn default() -> Self {
        Self::new(0)
    }
}

impl OutboundTopicAliases {
    /// `capacity` = min(our configured limit, broker's CONNACK Topic Alias Maximum); 0 disables.
    pub(crate) fn new(capacity: u16) -> Self {
        Self {
            by_topic: HashMap::new(),
            slots: Vec::new(),
            capacity,
            newest: NONE,
            oldest: NONE,
        }
    }

    /// Whether this connection uses outbound aliases at all.
    #[inline]
    pub(crate) fn enabled(&self) -> bool {
        self.capacity != 0
    }

    /// Alias to use for `topic`, if aliasing is enabled.
    #[inline]
    pub(crate) fn choose(&self, topic: &ByteString) -> Option<OutboundTopicAlias> {
        if self.capacity == 0 {
            return None;
        }
        if let Some(alias) = self.by_topic.get(topic) {
            return Some(OutboundTopicAlias::Reuse(*alias));
        }
        let index = if self.slots.len() < usize::from(self.capacity) {
            self.slots.len()
        } else {
            // Least recently used binding gets rebound.
            self.oldest
        };
        #[allow(clippy::expect_used, reason = "the index stays below the u16 capacity")]
        let alias = u16::try_from(index + 1)
            .ok()
            .and_then(NonZeroU16::new)
            .expect("alias within u16");
        Some(OutboundTopicAlias::Assign(alias))
    }

    /// Records the outcome of [`Self::choose`] after a successful encode.
    pub(crate) fn commit(&mut self, topic: &ByteString, alias: OutboundTopicAlias) {
        let index = match alias {
            OutboundTopicAlias::Reuse(alias) | OutboundTopicAlias::Assign(alias) => usize::from(alias.get()) - 1,
        };
        if let OutboundTopicAlias::Assign(alias) = alias {
            // A copy, as on the inbound side: a bridge republishes inbound topics, and a slice
            // would keep the whole frame it arrived in alive for as long as the binding.
            let topic = &ByteString::from(&**topic);
            if index == self.slots.len() {
                self.slots.push(AliasSlot {
                    topic: topic.clone(),
                    newer: NONE,
                    older: NONE,
                });
                self.link_newest(index);
            } else {
                let previous = std::mem::replace(&mut self.slots[index].topic, topic.clone());
                self.by_topic.remove(&previous);
                self.make_newest(index);
            }
            self.by_topic.insert(topic.clone(), alias);
        } else if index < self.slots.len() {
            self.make_newest(index);
        }
    }

    fn make_newest(&mut self, index: usize) {
        if self.newest == index {
            return;
        }
        let AliasSlot { newer, older, .. } = self.slots[index];
        if newer == NONE {
            self.newest = older;
        } else {
            self.slots[newer].older = older;
        }
        if older == NONE {
            self.oldest = newer;
        } else {
            self.slots[older].newer = newer;
        }
        self.link_newest(index);
    }

    fn link_newest(&mut self, index: usize) {
        self.slots[index].newer = NONE;
        self.slots[index].older = self.newest;
        if self.newest == NONE {
            self.oldest = index;
        } else {
            self.slots[self.newest].newer = index;
        }
        self.newest = index;
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::*;
    use crate::codec::{PublishMessage, PublishPacketMeta, QoS};

    fn packet(topic: &'static str, alias: Option<u16>) -> PublishPacket {
        PublishPacket {
            message: PublishMessage::new(topic, Bytes::new()),
            meta: PublishPacketMeta {
                dup: false,
                retain: false,
                qos: QoS::AtMostOnce,
                packet_id: None,
            },
            wire_topic_alias: alias.and_then(NonZeroU16::new),
            subscription_ids: Vec::new(),
        }
    }

    /// Aliases within the advertised maximum are accepted, bound and resolved ([MQTT-3.3.2-10]).
    #[test]
    fn inbound_binds_then_resolves() {
        let mut aliases = InboundTopicAliases::new(4);
        let mut bind = packet("a/b", Some(2));
        aliases.resolve(&mut bind).expect("bind");
        assert_eq!(bind.wire_topic_alias, None);
        let mut reuse = packet("", Some(2));
        aliases.resolve(&mut reuse).expect("reuse");
        assert_eq!(&*reuse.message.topic, "a/b");
        // Rebinding the same alias to another topic replaces the mapping.
        aliases.resolve(&mut packet("c/d", Some(2))).expect("rebind");
        let mut again = packet("", Some(2));
        aliases.resolve(&mut again).expect("reuse rebound");
        assert_eq!(&*again.message.topic, "c/d");
    }

    /// The advertised Topic Alias Maximum is itself a usable alias ([MQTT-3.3.2-10]).
    #[test]
    fn inbound_accepts_the_maximum_alias() {
        let mut aliases = InboundTopicAliases::new(2);
        aliases
            .resolve(&mut packet("a/b", Some(2)))
            .expect("bind the highest alias");
        let mut reuse = packet("", Some(2));
        aliases.resolve(&mut reuse).expect("reuse the highest alias");
        assert_eq!(&*reuse.message.topic, "a/b");
    }

    #[test]
    fn inbound_rejects_unbound_and_out_of_range_aliases() {
        let mut aliases = InboundTopicAliases::new(2);
        assert!(aliases.resolve(&mut packet("", Some(1))).is_err(), "unbound");
        assert!(aliases.resolve(&mut packet("x", Some(3))).is_err(), "above maximum");
        assert!(
            InboundTopicAliases::new(0).resolve(&mut packet("x", Some(1))).is_err(),
            "aliases not accepted"
        );
        assert!(aliases.resolve(&mut packet("x", None)).is_ok(), "no alias is fine");
    }

    /// Outbound aliases start at 1 and never use 0 ([MQTT-3.3.2-8]).
    #[test]
    fn outbound_assigns_reuses_and_evicts_least_recently_used() {
        let mut aliases = OutboundTopicAliases::new(2);
        let (a, b, c) = (ByteString::from("a"), ByteString::from("b"), ByteString::from("c"));
        let nz = |n| NonZeroU16::new(n).expect("nz");

        let first = aliases.choose(&a).expect("enabled");
        assert_eq!(first, OutboundTopicAlias::Assign(nz(1)));
        aliases.commit(&a, first);
        assert_eq!(aliases.choose(&a), Some(OutboundTopicAlias::Reuse(nz(1))));

        let second = aliases.choose(&b).expect("enabled");
        assert_eq!(second, OutboundTopicAlias::Assign(nz(2)));
        aliases.commit(&b, second);
        // Touch `a` so `b` is the least recently used.
        aliases.commit(&a, OutboundTopicAlias::Reuse(nz(1)));

        let third = aliases.choose(&c).expect("enabled");
        assert_eq!(third, OutboundTopicAlias::Assign(nz(2)), "rebinds b's alias");
        aliases.commit(&c, third);
        assert_eq!(aliases.choose(&c), Some(OutboundTopicAlias::Reuse(nz(2))));
        assert_eq!(
            aliases.choose(&b),
            Some(OutboundTopicAlias::Assign(nz(1))),
            "b lost its alias"
        );
    }

    #[test]
    fn outbound_choose_without_commit_binds_nothing() {
        let aliases = OutboundTopicAliases::new(1);
        let topic = ByteString::from("t");
        assert!(matches!(aliases.choose(&topic), Some(OutboundTopicAlias::Assign(_))));
        assert!(
            matches!(aliases.choose(&topic), Some(OutboundTopicAlias::Assign(_))),
            "still unbound"
        );
        assert_eq!(OutboundTopicAliases::new(0).choose(&topic), None);
    }

    /// The linked list picks the same alias as a scan for the least recently used binding,
    /// also when a chosen alias is not committed (a publish the encoder refused).
    mod lru {
        use super::*;
        use proptest::prelude::*;

        /// The plain O(capacity) implementation the list replaced.
        struct Scan {
            by_topic: HashMap<ByteString, NonZeroU16>,
            by_alias: Vec<(ByteString, u64)>,
            capacity: usize,
            clock: u64,
        }

        impl Scan {
            fn choose(&self, topic: &ByteString) -> OutboundTopicAlias {
                if let Some(alias) = self.by_topic.get(topic) {
                    return OutboundTopicAlias::Reuse(*alias);
                }
                let index = if self.by_alias.len() < self.capacity {
                    self.by_alias.len()
                } else {
                    (0..self.by_alias.len())
                        .min_by_key(|&index| self.by_alias[index].1)
                        .unwrap()
                };
                OutboundTopicAlias::Assign(NonZeroU16::new(index as u16 + 1).unwrap())
            }

            fn commit(&mut self, topic: &ByteString, alias: OutboundTopicAlias) {
                self.clock += 1;
                match alias {
                    OutboundTopicAlias::Reuse(alias) => self.by_alias[usize::from(alias.get()) - 1].1 = self.clock,
                    OutboundTopicAlias::Assign(alias) => {
                        let index = usize::from(alias.get()) - 1;
                        if index == self.by_alias.len() {
                            self.by_alias.push((topic.clone(), self.clock));
                        } else {
                            let previous = std::mem::replace(&mut self.by_alias[index], (topic.clone(), self.clock));
                            self.by_topic.remove(&previous.0);
                        }
                        self.by_topic.insert(topic.clone(), alias);
                    }
                }
            }
        }

        proptest! {
            #[test]
            fn picks_what_a_scan_picks(
                capacity in 1usize..6,
                steps in prop::collection::vec((0u8..10, any::<bool>()), 1..200),
            ) {
                let mut list = OutboundTopicAliases::new(capacity as u16);
                let mut scan = Scan { by_topic: HashMap::new(), by_alias: Vec::new(), capacity, clock: 0 };
                for (topic, encoded) in steps {
                    let topic = ByteString::from(format!("t/{topic}"));
                    let chosen = list.choose(&topic).expect("enabled");
                    prop_assert_eq!(chosen, scan.choose(&topic));
                    if encoded {
                        list.commit(&topic, chosen);
                        scan.commit(&topic, chosen);
                    }
                }
            }
        }
    }

    /// An outbound binding owns its topic: a topic sliced out of an inbound frame (a bridge
    /// republishing it) must not keep that frame, payload included, in memory.
    #[test]
    fn outbound_binding_copies_a_topic_sliced_from_a_frame() {
        let frame = Bytes::from(
            b"a/b"
                .iter()
                .copied()
                .chain(std::iter::repeat_n(0, 4096))
                .collect::<Vec<u8>>(),
        );
        let topic = ByteString::try_from(frame.slice(0..3)).expect("utf-8");
        let mut aliases = OutboundTopicAliases::new(1);
        let assign = aliases.choose(&topic).expect("enabled");
        aliases.commit(&topic, assign);
        let in_frame = |text: &ByteString| frame.as_ref().as_ptr_range().contains(&text.as_ptr());
        assert!(!in_frame(&aliases.slots[0].topic), "slot shares the frame");
        assert!(
            aliases.by_topic.keys().all(|key| !in_frame(key)),
            "index shares the frame"
        );
        assert_eq!(aliases.choose(&topic), Some(OutboundTopicAlias::Reuse(NonZeroU16::MIN)));
    }
}
