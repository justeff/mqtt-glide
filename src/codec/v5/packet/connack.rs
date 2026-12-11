//! MQTT CONNACK (§3.2).
//!
//! Variable header and properties per OASIS MQTT Version 5.0.
//!
//! # Errors
//! Decode rejects reserved Acknowledge flags ([MQTT-3.2.2-1]), duplicate property
//! identifiers (§2.2.2.2), and trailing bytes after the properties (§2.1.4).

use std::num::NonZeroU16;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use bytestring::ByteString;

use crate::codec::error::{DecodeError, EncodeError, UnknownCode};
use crate::codec::properties::{
    encode_opt_props, encode_property, encode_property_default, encoded_property_size, encoded_property_size_default,
    encoded_size_opt_props, reduce_limit, var_int_len, var_int_len_from_size,
};
use crate::codec::types::{ConnectAckFlags, QoS};
use crate::codec::utils::{self, Decode, Property};
use crate::codec::v5::RECEIVE_MAX_DEFAULT;
use crate::codec::v5::body_encode::WireBodyEncode;
use crate::codec::v5::{UserProperties, UserProperty, property_type as pt};

/// CONNACK packet body (§3.2).
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct ConnectAck {
    /// Session Present flag (§3.2.2.1.1).
    pub session_present: bool,
    /// Connect Reason Code (§3.2.2.2).
    pub reason_code: ConnectAckReason,

    /// Session Expiry Interval (§3.2.2.3.2).
    pub session_expiry_interval: Option<u32>,
    /// Receive Maximum (§3.2.2.3.3); default 65_535 when omitted.
    pub receive_max: NonZeroU16,
    /// Maximum QoS (§3.2.2.3.4).
    pub max_qos: QoS,
    /// Maximum Packet Size (§3.2.2.3.6).
    pub max_packet_size: Option<u32>,
    /// Assigned Client Identifier (§3.2.2.3.7).
    pub assigned_client_id: Option<ByteString>,
    /// Topic Alias Maximum (§3.2.2.3.8).
    pub topic_alias_max: u16,
    /// Retain Available (§3.2.2.3.5).
    pub retain_available: bool,
    /// Wildcard Subscription Available (§3.2.2.3.11).
    pub wildcard_subscription_available: bool,
    /// Subscription Identifier Available (§3.2.2.3.12).
    pub subscription_identifiers_available: bool,
    /// Shared Subscription Available (§3.2.2.3.13).
    pub shared_subscription_available: bool,
    /// Server Keep Alive (§3.2.2.3.14).
    pub server_keep_alive: Option<u16>,
    /// Response Information (§3.2.2.3.15).
    pub response_info: Option<ByteString>,
    /// Server Reference (§3.2.2.3.16).
    pub server_reference: Option<ByteString>,
    /// Authentication Method (§3.2.2.3.17).
    pub auth_method: Option<ByteString>,
    /// Authentication Data (§3.2.2.3.18).
    pub auth_data: Option<Bytes>,
    /// Reason String (§3.2.2.3.9).
    pub reason_string: Option<ByteString>,
    /// User Property (§3.2.2.3.10).
    pub user_properties: UserProperties,
}

impl Default for ConnectAck {
    fn default() -> ConnectAck {
        ConnectAck {
            session_present: false,
            reason_code: ConnectAckReason::Success,
            session_expiry_interval: None,
            receive_max: RECEIVE_MAX_DEFAULT,
            max_qos: QoS::ExactlyOnce,
            max_packet_size: None,
            assigned_client_id: None,
            topic_alias_max: 0,
            retain_available: true,
            wildcard_subscription_available: true,
            subscription_identifiers_available: true,
            shared_subscription_available: true,
            server_keep_alive: None,
            response_info: None,
            server_reference: None,
            auth_method: None,
            auth_data: None,
            reason_string: None,
            user_properties: Vec::new(),
        }
    }
}

/// CONNACK reason codes (§3.2.2.2). Unlisted wire values decode as [`Unknown`](ConnectAckReason::Unknown).
///
/// Unlike the other reason codes this one has a variant for codes the client does not know: a
/// broker that refuses the connection with a code newer than this client is still reported as
/// a refusal with its code, not as a malformed packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectAckReason {
    /// 0x00: the connection is accepted.
    Success,
    /// 0x80: the broker does not say why it refused.
    UnspecifiedError,
    /// 0x81: the CONNECT could not be parsed.
    MalformedPacket,
    /// 0x82: the CONNECT violated the protocol.
    ProtocolError,
    /// 0x83: valid CONNECT, refused by the broker implementation.
    ImplementationSpecificError,
    /// 0x84: the broker does not support the requested MQTT version.
    UnsupportedProtocolVersion,
    /// 0x85: the Client Identifier is valid UTF-8 but not accepted by the broker.
    ClientIdentifierNotValid,
    /// 0x86: the user name or password is not accepted.
    BadUserNameOrPassword,
    /// 0x87: the client is not authorized to connect.
    NotAuthorized,
    /// 0x88: the MQTT service is not available.
    ServerUnavailable,
    /// 0x89: the broker is busy; try again later.
    ServerBusy,
    /// 0x8A: the client is banned.
    Banned,
    /// 0x8C: the Authentication Method is not supported or does not match the one in use.
    BadAuthenticationMethod,
    /// 0x90: the Will Topic Name is well formed but not accepted.
    TopicNameInvalid,
    /// 0x95: the CONNECT exceeds the broker's maximum packet size.
    PacketTooLarge,
    /// 0x97: an implementation or administrative limit was exceeded.
    QuotaExceeded,
    /// 0x99: the Will payload does not match its Payload Format Indicator.
    PayloadFormatInvalid,
    /// 0x9A: the broker does not support retained messages, but Will Retain was set.
    RetainNotSupported,
    /// 0x9B: the broker does not support the Will QoS.
    QosNotSupported,
    /// 0x9C: connect to another broker (see the Server Reference).
    UseAnotherServer,
    /// 0x9D: the broker has moved for good (see the Server Reference).
    ServerMoved,
    /// 0x9F: the connection rate limit was exceeded.
    ConnectionRateExceeded,
    /// A reason code this client does not know, as received.
    Unknown(u8),
}

impl From<u8> for ConnectAckReason {
    fn from(v: u8) -> Self {
        match v {
            0 => Self::Success,
            128 => Self::UnspecifiedError,
            129 => Self::MalformedPacket,
            130 => Self::ProtocolError,
            131 => Self::ImplementationSpecificError,
            132 => Self::UnsupportedProtocolVersion,
            133 => Self::ClientIdentifierNotValid,
            134 => Self::BadUserNameOrPassword,
            135 => Self::NotAuthorized,
            136 => Self::ServerUnavailable,
            137 => Self::ServerBusy,
            138 => Self::Banned,
            140 => Self::BadAuthenticationMethod,
            144 => Self::TopicNameInvalid,
            149 => Self::PacketTooLarge,
            151 => Self::QuotaExceeded,
            153 => Self::PayloadFormatInvalid,
            154 => Self::RetainNotSupported,
            155 => Self::QosNotSupported,
            156 => Self::UseAnotherServer,
            157 => Self::ServerMoved,
            159 => Self::ConnectionRateExceeded,
            other => Self::Unknown(other),
        }
    }
}

impl From<ConnectAckReason> for u8 {
    fn from(v: ConnectAckReason) -> Self {
        match v {
            ConnectAckReason::Success => 0,
            ConnectAckReason::UnspecifiedError => 128,
            ConnectAckReason::MalformedPacket => 129,
            ConnectAckReason::ProtocolError => 130,
            ConnectAckReason::ImplementationSpecificError => 131,
            ConnectAckReason::UnsupportedProtocolVersion => 132,
            ConnectAckReason::ClientIdentifierNotValid => 133,
            ConnectAckReason::BadUserNameOrPassword => 134,
            ConnectAckReason::NotAuthorized => 135,
            ConnectAckReason::ServerUnavailable => 136,
            ConnectAckReason::ServerBusy => 137,
            ConnectAckReason::Banned => 138,
            ConnectAckReason::BadAuthenticationMethod => 140,
            ConnectAckReason::TopicNameInvalid => 144,
            ConnectAckReason::PacketTooLarge => 149,
            ConnectAckReason::QuotaExceeded => 151,
            ConnectAckReason::PayloadFormatInvalid => 153,
            ConnectAckReason::RetainNotSupported => 154,
            ConnectAckReason::QosNotSupported => 155,
            ConnectAckReason::UseAnotherServer => 156,
            ConnectAckReason::ServerMoved => 157,
            ConnectAckReason::ConnectionRateExceeded => 159,
            ConnectAckReason::Unknown(code) => code,
        }
    }
}

impl ConnectAckReason {
    /// Whether the broker accepted the connection (0x00 Success).
    #[inline]
    pub fn is_success(self) -> bool {
        self == Self::Success
    }

    /// Short English label for logging and diagnostics (not a wire field).
    pub fn reason(self) -> &'static str {
        match self {
            ConnectAckReason::Success => "success",
            ConnectAckReason::UnspecifiedError => "unspecified error",
            ConnectAckReason::MalformedPacket => "malformed packet",
            ConnectAckReason::ProtocolError => "protocol error",
            ConnectAckReason::ImplementationSpecificError => "implementation specific error",
            ConnectAckReason::UnsupportedProtocolVersion => "unsupported protocol version",
            ConnectAckReason::ClientIdentifierNotValid => "client identifier not valid",
            ConnectAckReason::BadUserNameOrPassword => "bad user name or password",
            ConnectAckReason::NotAuthorized => "not authorized",
            ConnectAckReason::ServerUnavailable => "server unavailable",
            ConnectAckReason::ServerBusy => "server busy",
            ConnectAckReason::Banned => "banned",
            ConnectAckReason::BadAuthenticationMethod => "bad authentication method",
            ConnectAckReason::TopicNameInvalid => "topic name invalid",
            ConnectAckReason::PacketTooLarge => "packet too large",
            ConnectAckReason::QuotaExceeded => "quota exceeded",
            ConnectAckReason::PayloadFormatInvalid => "payload format invalid",
            ConnectAckReason::RetainNotSupported => "retain not supported",
            ConnectAckReason::QosNotSupported => "QoS not supported",
            ConnectAckReason::UseAnotherServer => "use another server",
            ConnectAckReason::ServerMoved => "server moved",
            ConnectAckReason::ConnectionRateExceeded => "connection rate exceeded",
            ConnectAckReason::Unknown(_) => "unknown reason code",
        }
    }
}

impl ConnectAck {
    pub(crate) fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        ensure!(src.remaining() >= 2, DecodeError::InvalidLength);
        let flags = ConnectAckFlags::from_bits(src.get_u8()).ok_or(DecodeError::ConnectAckReservedFlagSet)?; // [MQTT-3.2.2-1]

        let reason_code = ConnectAckReason::from(src.get_u8());
        // An undefined code below 0x80 claims success (§2.4), so the packet is malformed; an
        // undefined failure code still refuses the connection.
        if let ConnectAckReason::Unknown(code) = reason_code {
            ensure!(code >= 0x80, DecodeError::from(UnknownCode(code)));
        }
        // [MQTT-3.2.2-6]: a refusing CONNACK has Session Present 0.
        ensure!(
            reason_code == ConnectAckReason::Success || !flags.contains(ConnectAckFlags::SESSION_PRESENT),
            DecodeError::ProtocolViolation("Session Present set on a refusing CONNACK")
        );

        let prop_src = &mut utils::take_properties(src)?;

        let mut session_expiry_interval = None;
        let mut receive_max = None;
        let mut max_qos = None;
        let mut retain_available = None;
        let mut max_packet_size = None;
        let mut assigned_client_id = None;
        let mut topic_alias_max = None;
        let mut reason_string = None;
        let mut user_properties = Vec::new();
        let mut wildcard_sub_avail = None;
        let mut sub_ids_avail = None;
        let mut shared_sub_avail = None;
        let mut server_ka_sec = None;
        let mut response_info = None;
        let mut server_reference = None;
        let mut auth_method = None;
        let mut auth_data = None;
        while prop_src.has_remaining() {
            match prop_src.get_u8() {
                pt::SESS_EXPIRY_INT => session_expiry_interval.read_value(prop_src)?,
                // A Receive Maximum or Maximum Packet Size of 0 (§3.2.2.3.3, §3.2.2.3.6) and a
                // Maximum QoS of 2 (§3.2.2.3.4) are Protocol Errors, on which a client SHOULD
                // close (§4.13.1). A broker sending one means no limit: read as absent below.
                pt::RECEIVE_MAX => receive_max.read_value(prop_src)?,
                pt::MAX_QOS => {
                    // Duplicate property identifier (§2.2.2.2).
                    utils::ensure_unset(&max_qos)?;
                    ensure!(prop_src.has_remaining(), DecodeError::InvalidLength);
                    // 3 to 255 have no meaning to read.
                    let qos = QoS::try_from(prop_src.get_u8())
                        .map_err(|_| DecodeError::ProtocolViolation("CONNACK Maximum QoS must be 0 or 1"))?;
                    max_qos = Some(qos);
                }
                pt::RETAIN_AVAIL => retain_available.read_value(prop_src)?,
                pt::MAX_PACKET_SIZE => max_packet_size.read_value(prop_src)?,
                pt::ASSND_CLIENT_ID => assigned_client_id.read_value(prop_src)?,
                pt::TOPIC_ALIAS_MAX => topic_alias_max.read_value(prop_src)?,
                pt::REASON_STRING => reason_string.read_value(prop_src)?,
                pt::USER => user_properties.push(UserProperty::decode(prop_src)?),
                pt::WILDCARD_SUB_AVAIL => wildcard_sub_avail.read_value(prop_src)?,
                pt::SUB_IDS_AVAIL => sub_ids_avail.read_value(prop_src)?,
                pt::SHARED_SUB_AVAIL => shared_sub_avail.read_value(prop_src)?,
                pt::SERVER_KA => server_ka_sec.read_value(prop_src)?,
                pt::RESP_INFO => response_info.read_value(prop_src)?,
                pt::SERVER_REF => server_reference.read_value(prop_src)?,
                pt::AUTH_METHOD => auth_method.read_value(prop_src)?,
                pt::AUTH_DATA => auth_data.read_value(prop_src)?,
                _ => return Err(DecodeError::MalformedPacket("unknown property or reason code")),
            }
        }
        // §3.2.2.3.18: also in a refusing CONNACK.
        ensure!(
            auth_data.is_none() || auth_method.is_some(),
            DecodeError::ProtocolViolation("Authentication Data without Authentication Method")
        );
        ensure!(!src.has_remaining(), DecodeError::InvalidLength);
        if receive_max == Some(0) || max_packet_size == Some(0) || max_qos == Some(QoS::ExactlyOnce) {
            tracing::debug!(
                ?receive_max,
                ?max_packet_size,
                ?max_qos,
                "reading a CONNACK limit the spec does not allow as absent"
            );
        }

        Ok(ConnectAck {
            session_present: flags.contains(ConnectAckFlags::SESSION_PRESENT),
            reason_code,
            session_expiry_interval,
            receive_max: receive_max.and_then(NonZeroU16::new).unwrap_or(RECEIVE_MAX_DEFAULT),
            max_qos: max_qos.unwrap_or(QoS::ExactlyOnce),
            max_packet_size: max_packet_size.filter(|&size| size != 0),
            assigned_client_id,
            topic_alias_max: topic_alias_max.unwrap_or(0u16),
            retain_available: retain_available.unwrap_or(true),
            wildcard_subscription_available: wildcard_sub_avail.unwrap_or(true),
            subscription_identifiers_available: sub_ids_avail.unwrap_or(true),
            shared_subscription_available: shared_sub_avail.unwrap_or(true),
            server_keep_alive: server_ka_sec,
            response_info,
            server_reference,
            auth_method,
            auth_data,
            reason_string,
            user_properties,
        })
    }
}

impl WireBodyEncode for ConnectAck {
    fn encoded_body_len(&self, max_out: u32) -> Result<usize, EncodeError> {
        // Acknowledge Flags + Reason Code (§3.2.2).
        const HEADER_LEN: usize = 2;

        let mut prop_len = encoded_property_size(&self.session_expiry_interval)
            + encoded_property_size_default(&self.receive_max, RECEIVE_MAX_DEFAULT)
            + if self.max_qos < QoS::ExactlyOnce { 1 + 1 } else { 0 }
            + encoded_property_size(&self.max_packet_size)
            + encoded_property_size(&self.assigned_client_id)
            + encoded_property_size_default(&self.retain_available, true)
            + encoded_property_size_default(&self.wildcard_subscription_available, true)
            + encoded_property_size_default(&self.subscription_identifiers_available, true)
            + encoded_property_size_default(&self.shared_subscription_available, true)
            + encoded_property_size(&self.server_keep_alive)
            + encoded_property_size(&self.response_info)
            + encoded_property_size(&self.server_reference)
            + encoded_property_size(&self.auth_method)
            + encoded_property_size(&self.auth_data)
            + encoded_property_size_default(&self.topic_alias_max, 0);

        // Reason String / User Properties trimmed to fit; reserve ≤4 bytes for Property Length varint.
        let diag_len = encoded_size_opt_props(
            &self.user_properties,
            &self.reason_string,
            reduce_limit(max_out, HEADER_LEN + 4 + prop_len),
        );
        prop_len += diag_len;
        Ok(HEADER_LEN + var_int_len(prop_len) as usize + prop_len)
    }

    fn encode_body(&self, buf: &mut BytesMut, max_out: u32) -> Result<(), EncodeError> {
        let start_len = buf.len();

        buf.put_slice(&[u8::from(self.session_present), self.reason_code.into()]);

        let prop_len = var_int_len_from_size(max_out - 2);
        utils::write_variable_length(prop_len, buf)?;

        encode_property(&self.session_expiry_interval, pt::SESS_EXPIRY_INT, buf)?;
        encode_property_default(&self.receive_max, RECEIVE_MAX_DEFAULT, pt::RECEIVE_MAX, buf)?;
        if self.max_qos < QoS::ExactlyOnce {
            buf.put_slice(&[pt::MAX_QOS, self.max_qos.into()]);
        }
        encode_property_default(&self.retain_available, true, pt::RETAIN_AVAIL, buf)?;
        encode_property(&self.max_packet_size, pt::MAX_PACKET_SIZE, buf)?;
        encode_property(&self.assigned_client_id, pt::ASSND_CLIENT_ID, buf)?;
        encode_property_default(&self.topic_alias_max, 0, pt::TOPIC_ALIAS_MAX, buf)?;
        encode_property_default(&self.wildcard_subscription_available, true, pt::WILDCARD_SUB_AVAIL, buf)?;
        encode_property_default(&self.subscription_identifiers_available, true, pt::SUB_IDS_AVAIL, buf)?;
        encode_property_default(&self.shared_subscription_available, true, pt::SHARED_SUB_AVAIL, buf)?;
        encode_property(&self.server_keep_alive, pt::SERVER_KA, buf)?;
        encode_property(&self.response_info, pt::RESP_INFO, buf)?;
        encode_property(&self.server_reference, pt::SERVER_REF, buf)?;
        encode_property(&self.auth_method, pt::AUTH_METHOD, buf)?;
        encode_property(&self.auth_data, pt::AUTH_DATA, buf)?;

        encode_opt_props(
            &self.user_properties,
            &self.reason_string,
            buf,
            max_out - (buf.len() - start_len) as u32,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::v5::{DisconnectReason, ToReasonCode};

    #[test]
    fn connack_rejects_reserved_ack_flags_bits_7_through_1() {
        // [MQTT-3.2.2-1] CONNACK Connect Acknowledge Flags bits 7-1 must be 0
        let mut src = Bytes::from_static(&[0x02, 0x00, 0x00]);
        assert!(matches!(
            ConnectAck::decode(&mut src),
            Err(DecodeError::ConnectAckReservedFlagSet)
        ));
    }

    #[test]
    fn connack_decodes_unknown_reason_code() {
        // Reason 141 (0x8D) is not assigned in MQTT 5.0 but must parse for client decode.
        let mut src = Bytes::from_static(&[0x00, 0x8D, 0x00]);
        let ack = ConnectAck::decode(&mut src).unwrap();
        assert_eq!(ack.reason_code, ConnectAckReason::Unknown(141));
    }

    /// Well-formed CONNACKs the spec calls a Protocol Error: the client answers them with
    /// DISCONNECT 0x82, not 0x81 Malformed Packet.
    #[rstest::rstest]
    #[case::maximum_qos_three(&[0x00, 0x00, 0x02, 0x24, 0x03])] // §3.2.2.3.4
    #[case::retain_available_two(&[0x00, 0x00, 0x02, 0x25, 0x02])] // §3.2.2.3.5
    #[case::wildcard_available_two(&[0x00, 0x00, 0x02, 0x28, 0x02])] // §3.2.2.3.11
    #[case::shared_available_two(&[0x00, 0x00, 0x02, 0x2A, 0x02])] // §3.2.2.3.13
    #[case::duplicate_property(&[0x00, 0x00, 0x04, 0x25, 0x01, 0x25, 0x01])] // §2.2.2.2
    #[case::duplicate_receive_maximum_zero(&[0x00, 0x00, 0x06, 0x21, 0x00, 0x00, 0x21, 0x00, 0x00])] // §2.2.2.2
    fn connack_protocol_errors_map_to_reason_0x82(#[case] wire: &'static [u8]) {
        let error = ConnectAck::decode(&mut Bytes::from_static(wire)).expect_err("Protocol Error");
        assert!(matches!(error, DecodeError::ProtocolViolation(_)), "{error:?}");
        assert_eq!(error.to_reason_code(), DisconnectReason::ProtocolError);
    }

    /// §3.2.2.3.18: Authentication Data without Authentication Method is a Protocol Error, in a
    /// refusing CONNACK as in a successful one.
    #[test]
    fn connack_rejects_auth_data_without_auth_method() {
        // Reason 0x87 Not authorized, properties: Authentication Data "ab".
        let mut src = Bytes::from_static(&[0x00, 0x87, 0x05, 0x16, 0x00, 0x02, b'a', b'b']);
        let error = ConnectAck::decode(&mut src).expect_err("protocol error");
        assert_eq!(error.to_reason_code(), DisconnectReason::ProtocolError, "{error:?}");
    }

    /// Limits the spec does not allow, which a broker means as no limit, read as absent.
    #[rstest::rstest]
    #[case::receive_maximum_zero(&[0x00, 0x00, 0x03, 0x21, 0x00, 0x00])] // §3.2.2.3.3
    #[case::maximum_qos_two(&[0x00, 0x00, 0x02, 0x24, 0x02])] // §3.2.2.3.4
    #[case::maximum_packet_size_zero(&[0x00, 0x00, 0x05, 0x27, 0x00, 0x00, 0x00, 0x00])] // §3.2.2.3.6
    fn connack_reads_a_limit_meaning_none_as_absent(#[case] wire: &'static [u8]) {
        let ack = ConnectAck::decode(&mut Bytes::from_static(wire)).expect("read as absent");
        let absent = ConnectAck::decode(&mut Bytes::from_static(&[0x00, 0x00, 0x00])).expect("no properties");
        assert_eq!(ack, absent);
    }

    #[test]
    fn connack_reads_max_packet_size() {
        let mut src = Bytes::from_static(&[0x00, 0x00, 0x05, 0x27, 0x00, 0x00, 0x04, 0x00]);
        let ack = ConnectAck::decode(&mut src).unwrap();
        assert_eq!(ack.max_packet_size, Some(1024));
    }

    #[test]
    fn connack_decodes_every_property_from_spec_wire_bytes() {
        // Identifiers spelled out from §3.2.2.3, not taken from `property_type`.
        #[rustfmt::skip]
        let props: &[u8] = &[
            0x11, 0x00, 0x00, 0x0E, 0x10,                  // Session Expiry Interval 3600
            0x21, 0x00, 0x14,                              // Receive Maximum 20
            0x24, 0x01,                                    // Maximum QoS 1
            0x25, 0x00,                                    // Retain Available 0
            0x27, 0x00, 0x00, 0x10, 0x00,                  // Maximum Packet Size 4096
            0x12, 0x00, 0x03, b'c', b'-', b'1',            // Assigned Client Identifier
            0x22, 0x00, 0x0A,                              // Topic Alias Maximum 10
            0x1F, 0x00, 0x02, b'o', b'k',                  // Reason String
            0x26, 0x00, 0x01, b'k', 0x00, 0x01, b'v',      // User Property
            0x28, 0x00,                                    // Wildcard Subscription Available 0
            0x29, 0x00,                                    // Subscription Identifiers Available 0
            0x2A, 0x00,                                    // Shared Subscription Available 0
            0x13, 0x00, 0x1E,                              // Server Keep Alive 30
            0x1A, 0x00, 0x02, b'r', b'/',                  // Response Information
            0x1C, 0x00, 0x03, b'h', b':', b'1',            // Server Reference
            0x15, 0x00, 0x02, b'm', b'1',                  // Authentication Method
            0x16, 0x00, 0x02, 0xAB, 0xCD,                  // Authentication Data
        ];
        let mut wire = vec![0x01, 0x00, props.len() as u8];
        wire.extend_from_slice(props);

        let ack = ConnectAck::decode(&mut Bytes::from(wire)).unwrap();
        assert_eq!(
            ack,
            ConnectAck {
                session_present: true,
                reason_code: ConnectAckReason::Success,
                session_expiry_interval: Some(3600),
                receive_max: NonZeroU16::new(20).unwrap(),
                max_qos: QoS::AtLeastOnce,
                max_packet_size: Some(4096),
                assigned_client_id: Some(ByteString::from_static("c-1")),
                topic_alias_max: 10,
                retain_available: false,
                wildcard_subscription_available: false,
                subscription_identifiers_available: false,
                shared_subscription_available: false,
                server_keep_alive: Some(30),
                response_info: Some(ByteString::from_static("r/")),
                server_reference: Some(ByteString::from_static("h:1")),
                auth_method: Some(ByteString::from_static("m1")),
                auth_data: Some(Bytes::from_static(&[0xAB, 0xCD])),
                reason_string: Some(ByteString::from_static("ok")),
                user_properties: vec![("k", "v").into()],
            }
        );
    }

    /// Every code is labelled with its name from the spec table (§3.2.2.2).
    #[test]
    fn connack_reason_labels_name_the_refusal() {
        for (code, label) in [
            (0x00, "success"),
            (0x86, "bad user name or password"),
            (0x88, "server unavailable"),
            (0x8A, "banned"),
            (0x9B, "QoS not supported"),
            (0x9F, "connection rate exceeded"),
            (0x8D, "unknown reason code"),
        ] {
            assert_eq!(ConnectAckReason::from(code).reason(), label, "{code:#04x}");
        }
    }
}
