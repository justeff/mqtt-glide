//! Codec errors for MQTT encode and decode.
//!
//! - [`DecodeError`]: failures while parsing frames (§2 / §3 wire rules)
//! - [`EncodeError`]: failures while serializing packets to bytes
//! - [`UnknownCode`]: a byte that is no defined QoS, Retain Handling or reason code

use std::io;

use crate::codec::v5::{DisconnectReason, ToReasonCode};

/// Errors while decoding MQTT frames from a byte stream.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum DecodeError {
    #[error("Invalid protocol")]
    InvalidProtocol,
    #[error("Invalid length")]
    InvalidLength,
    /// Packet bytes violate MQTT framing or field rules (`reason` is ops-facing).
    #[error("Malformed packet: {0}")]
    MalformedPacket(&'static str),
    /// Well-formed bytes the spec calls a Protocol Error, such as a property included twice
    /// or a value it forbids (`reason` is ops-facing).
    #[error("Protocol error: {0}")]
    ProtocolViolation(&'static str),
    /// A PUBLISH with Topic Alias 0 (§3.3.2.3.4).
    #[error("Topic Alias 0 is not allowed")]
    TopicAliasInvalid,
    #[error("Unsupported protocol level")]
    UnsupportedProtocolLevel,
    #[error("Connect frame's reserved flag is set")]
    ConnectReservedFlagSet,
    #[error("ConnectAck frame's reserved flag is set")]
    ConnectAckReservedFlagSet,
    #[error("Unsupported packet type")]
    UnsupportedPacketType,
    #[error("Max size exceeded: size={size}, max={max}")]
    MaxSizeExceeded { size: u32, max: u32 },
    #[error("io error, {_0}")]
    Io(crate::error::ErrorDetail),
}

impl From<io::Error> for DecodeError {
    fn from(e: io::Error) -> DecodeError {
        DecodeError::Io(e.into())
    }
}

impl ToReasonCode for DecodeError {
    fn to_reason_code(&self) -> DisconnectReason {
        match self {
            DecodeError::InvalidProtocol => DisconnectReason::ProtocolError,
            DecodeError::InvalidLength => DisconnectReason::MalformedPacket,
            DecodeError::MalformedPacket(_) => DisconnectReason::MalformedPacket,
            DecodeError::ProtocolViolation(_) => DisconnectReason::ProtocolError,
            DecodeError::TopicAliasInvalid => DisconnectReason::TopicAliasInvalid,
            DecodeError::UnsupportedProtocolLevel => DisconnectReason::ImplementationSpecificError,
            // A set reserved bit, and the forbidden packet type 0, make a Malformed Packet
            // (§2.1.2, §2.1.3, [MQTT-3.1.2-3]).
            DecodeError::ConnectReservedFlagSet => DisconnectReason::MalformedPacket,
            DecodeError::ConnectAckReservedFlagSet => DisconnectReason::MalformedPacket,
            DecodeError::UnsupportedPacketType => DisconnectReason::MalformedPacket,
            DecodeError::MaxSizeExceeded { .. } => DisconnectReason::PacketTooLarge,
            DecodeError::Io(_) => DisconnectReason::UnspecifiedError,
        }
    }
}

/// A byte that is not a defined value of the code type it was converted to: [`crate::QoS`],
/// [`crate::RetainHandling`] or one of the reason code enums.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("{0:#04x} is not a defined code")]
pub struct UnknownCode(pub(crate) u8);

impl UnknownCode {
    /// The byte that was refused.
    pub fn code(self) -> u8 {
        self.0
    }
}

/// Inside a packet an undefined code makes it malformed.
impl From<UnknownCode> for DecodeError {
    fn from(_: UnknownCode) -> Self {
        DecodeError::MalformedPacket("unknown property or reason code")
    }
}

/// Errors while encoding MQTT packets to a byte stream.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum EncodeError {
    #[error("Packet is bigger than peer's Maximum Packet Size: size={size}, max={max}")]
    OverMaxPacketSize { size: u32, max: u32 },
    #[error("Invalid length")]
    InvalidLength,
    /// A field breaks an MQTT rule; the packet cannot go out as it is.
    #[error("Malformed packet: {field} {problem}")]
    Malformed { field: &'static str, problem: &'static str },
    #[error("Packet id is required")]
    PacketIdRequired,
    #[error("io error, {_0}")]
    Io(crate::error::ErrorDetail),
}

impl From<io::Error> for EncodeError {
    fn from(e: io::Error) -> EncodeError {
        EncodeError::Io(e.into())
    }
}

impl ToReasonCode for EncodeError {
    fn to_reason_code(&self) -> DisconnectReason {
        match self {
            EncodeError::OverMaxPacketSize { .. } => DisconnectReason::PacketTooLarge,
            EncodeError::InvalidLength => DisconnectReason::MalformedPacket,
            EncodeError::Malformed { .. } => DisconnectReason::MalformedPacket,
            EncodeError::PacketIdRequired => DisconnectReason::ProtocolError,
            EncodeError::Io(_) => DisconnectReason::UnspecifiedError,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::v5::ToReasonCode;

    #[test]
    fn malformed_packet_decode_error_maps_to_malformed_packet_reason() {
        // A malformed packet is answered with DISCONNECT 0x81.
        assert_eq!(
            DecodeError::MalformedPacket("utf-8").to_reason_code(),
            DisconnectReason::MalformedPacket
        );
    }
}
