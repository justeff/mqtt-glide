//! MQTT AUTH (§3.15).
//!
//! Variable header and properties per OASIS MQTT Version 5.0.
//!
//! # Errors
//! Decode rejects unknown Reason Codes, Continue/Re-authenticate without Authentication
//! Method (§3.15.2.2.2), and trailing bytes after the properties (§2.1.4).

use std::convert::TryFrom;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use bytestring::ByteString;

use crate::codec::error::{DecodeError, EncodeError, UnknownCode};
use crate::codec::properties::{
    encode_opt_props, encode_property, encoded_property_size, encoded_size_opt_props, reduce_limit, var_int_len,
    var_int_len_from_size,
};
use crate::codec::utils::{self, Decode, Property};
use crate::codec::v5::body_encode::WireBodyEncode;
use crate::codec::v5::{UserProperties, UserProperty, property_type as pt};

/// AUTH packet body (§3.15).
#[derive(Debug, PartialEq, Eq, Clone)]
pub struct Auth {
    pub reason_code: AuthReasonCode,
    pub auth_method: Option<ByteString>,
    pub auth_data: Option<Bytes>,
    pub reason_string: Option<ByteString>,
    pub user_properties: UserProperties,
}

/// AUTH Reason Codes (§3.15.2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum AuthReasonCode {
    Success = 0,
    ContinueAuth = 24,
    ReAuth = 25,
}

impl TryFrom<u8> for AuthReasonCode {
    type Error = UnknownCode;

    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0 => Ok(Self::Success),
            24 => Ok(Self::ContinueAuth),
            25 => Ok(Self::ReAuth),
            _ => Err(UnknownCode(v)),
        }
    }
}

impl From<AuthReasonCode> for u8 {
    fn from(v: AuthReasonCode) -> Self {
        v as u8
    }
}

impl Auth {
    #[inline]
    pub(crate) fn is_minimal_success(&self) -> bool {
        self.reason_code == AuthReasonCode::Success
            && self.auth_method.is_none()
            && self.auth_data.is_none()
            && self.reason_string.is_none()
            && self.user_properties.is_empty()
    }

    pub(crate) fn decode(src: &mut Bytes) -> Result<Self, DecodeError> {
        if !src.has_remaining() {
            return Ok(Self::default());
        }
        let mut auth = Self {
            reason_code: src.get_u8().try_into()?, // [MQTT-3.15.2-1]
            ..Self::default()
        };
        if src.has_remaining() {
            let prop_src = &mut utils::take_properties(src)?;
            while prop_src.has_remaining() {
                match prop_src.get_u8() {
                    pt::AUTH_METHOD => auth.auth_method.read_value(prop_src)?,
                    pt::AUTH_DATA => auth.auth_data.read_value(prop_src)?,
                    pt::REASON_STRING => auth.reason_string.read_value(prop_src)?,
                    pt::USER => auth.user_properties.push(UserProperty::decode(prop_src)?),
                    _ => return Err(DecodeError::MalformedPacket("unknown property or reason code")),
                }
            }
            ensure!(!src.has_remaining(), DecodeError::InvalidLength);
        }
        // §3.15.2.2.2 / §3.15.2.2.3: Continue Authentication / Re-authenticate, or Authentication
        // Data, without the Authentication Method is a Protocol Error, not a malformed packet.
        // Only Success (0x00) may leave the properties out.
        if auth.auth_method.is_none() && (auth.auth_data.is_some() || auth.reason_code != AuthReasonCode::Success) {
            return Err(DecodeError::ProtocolViolation("AUTH without Authentication Method"));
        }
        Ok(auth)
    }
}

impl Default for Auth {
    fn default() -> Self {
        Self {
            reason_code: AuthReasonCode::Success,
            auth_method: None,
            auth_data: None,
            reason_string: None,
            user_properties: Vec::new(),
        }
    }
}

impl WireBodyEncode for Auth {
    fn encoded_body_len(&self, max_out: u32) -> Result<usize, EncodeError> {
        if self.is_minimal_success() {
            return Ok(0);
        }
        const HEADER_LEN: usize = 1; // Reason Code (§3.15.2.1)

        let mut prop_len = encoded_property_size(&self.auth_method) + encoded_property_size(&self.auth_data);
        // Reason String / User Properties trimmed to fit; reserve ≤4 bytes for Property Length varint.
        let diag_len = encoded_size_opt_props(
            &self.user_properties,
            &self.reason_string,
            reduce_limit(max_out, prop_len + HEADER_LEN + 4),
        );
        prop_len += diag_len;
        Ok(HEADER_LEN + var_int_len(prop_len) as usize + prop_len)
    }

    fn encode_body(&self, buf: &mut BytesMut, max_out: u32) -> Result<(), EncodeError> {
        if self.is_minimal_success() {
            return Ok(());
        }
        let start_len = buf.len();
        buf.put_u8(self.reason_code.into());

        let prop_len = var_int_len_from_size(max_out - 1);
        utils::write_variable_length(prop_len, buf)?;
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
    use rstest::rstest;

    use super::*;

    #[test]
    fn auth_decode_success_reason_only_ok() {
        let mut src = Bytes::from_static(&[0x00]);
        let auth = Auth::decode(&mut src).unwrap();
        assert_eq!(auth.reason_code, AuthReasonCode::Success);
        assert_eq!(src.len(), 0);
    }

    /// A non-Success AUTH must carry an Authentication Method, whether the properties are left
    /// out or empty; so must any AUTH with Authentication Data.
    #[rstest]
    #[case::continue_auth_reason_only(&[0x18])]
    #[case::reauth_reason_only(&[0x19])]
    #[case::continue_auth_empty_properties(&[0x18, 0x00])]
    #[case::success_with_data_only(&[0x00, 0x04, 0x16, 0x00, 0x01, b'x'])]
    fn auth_decode_non_success_without_auth_method_rejected(#[case] wire: &'static [u8]) {
        let result = Auth::decode(&mut Bytes::from_static(wire));
        assert_eq!(
            result.map_err(|e| e.to_string()),
            Err(DecodeError::ProtocolViolation("AUTH without Authentication Method").to_string())
        );
    }

    #[test]
    fn auth_decodes_every_property_from_spec_wire_bytes() {
        // Identifiers spelled out from §3.15.2.2; Success may carry properties too.
        #[rustfmt::skip]
        let props: &[u8] = &[
            0x15, 0x00, 0x02, b'm', b'1',                  // Authentication Method
            0x16, 0x00, 0x02, 0xAB, 0xCD,                  // Authentication Data
            0x1F, 0x00, 0x02, b'o', b'k',                  // Reason String
            0x26, 0x00, 0x01, b'k', 0x00, 0x01, b'v',      // User Property
        ];
        let mut body = vec![0x00, props.len() as u8];
        body.extend_from_slice(props);

        let auth = Auth::decode(&mut Bytes::from(body)).unwrap();
        let expected = Auth {
            reason_code: AuthReasonCode::Success,
            auth_method: Some(ByteString::from_static("m1")),
            auth_data: Some(Bytes::from_static(&[0xAB, 0xCD])),
            reason_string: Some(ByteString::from_static("ok")),
            user_properties: vec![("k", "v").into()],
        };
        assert_eq!(auth, expected);

        // A Success that carries properties is not the empty-body form.
        let mut wire = BytesMut::new();
        let body_len = expected.encoded_body_len(u32::MAX).unwrap() as u32;
        expected.encode_body(&mut wire, body_len).unwrap();
        assert_eq!(Auth::decode(&mut wire.freeze()).unwrap(), expected);
    }

    /// Reason String and User Property are dropped rather than push an AUTH over the
    /// receiver's Maximum Packet Size ([MQTT-3.15.2-2], [MQTT-3.15.2-3]).
    #[test]
    fn auth_encode_omits_reason_string_and_user_property_beyond_max_packet_size() {
        let auth = Auth {
            reason_code: AuthReasonCode::ContinueAuth,
            auth_method: Some(ByteString::from_static("m")),
            auth_data: None,
            reason_string: Some(ByteString::from_static("does not fit")),
            user_properties: vec![("k", "does not fit either").into()],
        };
        // Reason Code, Property Length and the Authentication Method only.
        let budget = 6;
        assert_eq!(auth.encoded_body_len(budget).unwrap(), 6);
        let mut buf = BytesMut::new();
        auth.encode_body(&mut buf, budget).unwrap();
        assert_eq!(buf.as_ref(), &[0x18, 0x04, 0x15, 0x00, 0x01, b'm']);
    }
}
