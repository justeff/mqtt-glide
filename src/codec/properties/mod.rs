//! MQTT v5 property-block helpers (§2.2.2): length budgeting and wire writes shared by the
//! packets; each packet module validates its own properties.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use bytestring::ByteString;

use crate::codec::error::{DecodeError, EncodeError};
use crate::codec::utils::{Decode, Encode, Property, capped_size_sum, take_properties, write_variable_length};
use crate::codec::v5::{UserProperties, UserProperty, property_type as pt};

/// Calculates encoded size of optional user properties and reason string, respecting size limit.
pub(crate) fn encoded_size_opt_props(
    user_props: &[UserProperty],
    reason_str: &Option<ByteString>,
    mut limit: u32,
) -> usize {
    let mut len = 0;
    for up in user_props.iter() {
        let prop_len = 1 + up.encoded_size(); // prop type byte + key.len() + val.len()
        if prop_len > limit as usize {
            return len;
        }
        limit -= prop_len as u32;
        len += prop_len;
    }

    if let Some(reason) = reason_str {
        let reason_len = 1 + reason.encoded_size();
        if reason_len <= limit as usize {
            len += reason_len;
        }
    }

    len
}

/// Body length of a packet with a `header_len` byte header and `prop_len` bytes of properties it
/// cannot leave out, plus as much of the User Properties and Reason String as `max_out` allows.
pub(crate) fn body_len_with_opt_props(
    header_len: usize,
    prop_len: usize,
    user_props: &[UserProperty],
    reason_str: &Option<ByteString>,
    max_out: u32,
) -> usize {
    // 4: the longest Property Length.
    let limit = reduce_limit(max_out, header_len + prop_len + 4);
    let prop_len = prop_len + encoded_size_opt_props(user_props, reason_str, limit);
    header_len + var_int_len(prop_len) as usize + prop_len
}

/// Encodes optional user properties and reason string, respecting size limit.
pub(crate) fn encode_opt_props(
    user_props: &[UserProperty],
    reason_str: &Option<ByteString>,
    buf: &mut BytesMut,
    mut size: u32,
) -> Result<(), EncodeError> {
    for up in user_props.iter() {
        let prop_len = 1 + up.encoded_size(); // prop type byte + key.len() + val.len()
        if prop_len > size as usize {
            return Ok(());
        }
        buf.put_u8(pt::USER);
        up.encode(buf)?;
        size -= prop_len as u32; // safe: checked it's less already
    }

    // Mirror of the size-path check in `encoded_size_opt_props` (full wire size, `<=`).
    if let Some(reason) = reason_str {
        let reason_len = 1 + reason.encoded_size();
        if reason_len <= size as usize {
            buf.put_u8(pt::REASON_STRING);
            reason.encode(buf)?;
        }
    }

    Ok(())
}

pub(crate) fn encoded_property_size<T: Encode>(v: &Option<T>) -> usize {
    v.as_ref().map_or(0, |v| 1 + v.encoded_size()) // 1 - property type byte
}

pub(crate) fn encoded_property_size_default<T: Encode + PartialEq>(v: &T, default: T) -> usize {
    if *v == default {
        0
    } else {
        1 + v.encoded_size() // 1 - property type byte
    }
}

pub(crate) fn encode_property<T: Encode>(v: &Option<T>, prop_type: u8, buf: &mut BytesMut) -> Result<(), EncodeError> {
    if let Some(v) = v {
        buf.put_u8(prop_type);
        v.encode(buf)
    } else {
        Ok(())
    }
}

pub(crate) fn encode_property_default<T: Encode + PartialEq>(
    v: &T,
    default: T,
    prop_type: u8,
    buf: &mut BytesMut,
) -> Result<(), EncodeError> {
    if *v != default {
        buf.put_u8(prop_type);
        v.encode(buf)
    } else {
        Ok(())
    }
}

/// Calculates length of variable length integer based on its value.
pub(crate) fn var_int_len(val: usize) -> u32 {
    #[cfg(target_pointer_width = "16")]
    panic!("16-bit platforms are not supported");
    #[cfg(target_pointer_width = "32")]
    const MAP: [u32; 33] = [
        5, 5, 5, 5, 4, 4, 4, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1,
    ];
    #[cfg(target_pointer_width = "64")]
    const MAP: [u32; 65] = [
        10, 9, 9, 9, 9, 9, 9, 9, 8, 8, 8, 8, 8, 8, 8, 7, 7, 7, 7, 7, 7, 7, 6, 6, 6, 6, 6, 6, 6, 5, 5, 5, 5, 5, 5, 5, 4,
        4, 4, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1,
    ];
    let zeros = val.leading_zeros() as usize;
    MAP[zeros]
}

/// Calculates length of variable length integer based on its value.
pub(crate) fn var_int_len_u32(val: u32) -> u32 {
    const MAP: [u32; 33] = [
        5, 5, 5, 5, 4, 4, 4, 4, 4, 4, 4, 3, 3, 3, 3, 3, 3, 3, 2, 2, 2, 2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1,
    ];
    let zeros = val.leading_zeros() as usize;
    MAP[zeros] // The range of `zeros` is 0..=32, so it will not go out of bounds.
}

/// Calculates `len` from `var_int_len(len) + len` value.
pub(crate) fn var_int_len_from_size(val: u32) -> u32 {
    // Callers pass a non-zero `var_int_len(len) + len` sum (typically an encoded body length).
    debug_assert!(val > 0);
    let over_size = var_int_len_u32(val);
    let res = val - over_size + 1;
    val - var_int_len_u32(res)
}

pub(crate) fn reduce_limit(limit: u32, reduction: usize) -> u32 {
    if reduction > limit as usize {
        return 0;
    }
    limit - (reduction as u32) // safe: by now we're sure `reduction` fits in u32
}

impl Encode for UserProperties {
    fn encoded_size(&self) -> usize {
        self.iter()
            .fold(0, |len, prop| capped_size_sum(len, 1 + prop.encoded_size()))
    }
    fn encode(&self, buf: &mut BytesMut) -> Result<(), EncodeError> {
        for prop in self {
            buf.put_u8(pt::USER);
            prop.encode(buf)?;
        }
        Ok(())
    }
}

/// ACK/SUBACK/UNSUBACK property blocks: user properties + reason string only.
pub(crate) mod ack_props {
    use super::*;

    pub(crate) fn encoded_size(properties: &[UserProperty], reason_string: &Option<ByteString>, limit: u32) -> usize {
        if limit < 4 {
            // Room for the longest Property Length (4 bytes) or only the empty block (one 0x00).
            return 1;
        }

        let len = encoded_size_opt_props(properties, reason_string, limit - 4);
        var_int_len(len) as usize + len
    }

    pub(crate) fn encode(
        properties: &[UserProperty],
        reason_string: &Option<ByteString>,
        buf: &mut BytesMut,
        size: u32,
    ) -> Result<(), EncodeError> {
        // Callers only pass `size` after `encoded_body_len` / the outer max-packet check;
        // ACK paths never invoke this with a zero remaining budget.
        debug_assert!(size > 0);
        if size == 1 {
            // empty properties
            buf.put_u8(0);
            return Ok(());
        }

        let size = var_int_len_from_size(size);
        write_variable_length(size, buf)?;
        encode_opt_props(properties, reason_string, buf, size)
    }

    /// Parses ACK properties (User and Reason String properties) from `src`.
    pub(crate) fn decode(src: &mut Bytes) -> Result<(UserProperties, Option<ByteString>), DecodeError> {
        let prop_src = &mut take_properties(src)?;
        let mut reason_string = None;
        let mut user_props = Vec::new();
        while prop_src.has_remaining() {
            let prop_id = prop_src.get_u8();
            match prop_id {
                pt::REASON_STRING => reason_string.read_value(prop_src)?,
                pt::USER => user_props.push(UserProperty::decode(prop_src)?),
                _ => return Err(DecodeError::MalformedPacket("unknown property or reason code")),
            }
        }

        Ok((user_props, reason_string))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Size path and encode path must agree on Reason String trimming: the property is
    /// written iff its full wire size (type byte + length prefix + content) fits.
    #[test]
    fn opt_props_reason_string_trim_matches_size_path() {
        let reason = Some(ByteString::from_static("abc")); // wire: 1 + 2 + 3 = 6 bytes

        // Fits exactly: both paths include it.
        assert_eq!(encoded_size_opt_props(&[], &reason, 6), 6);
        let mut buf = BytesMut::new();
        encode_opt_props(&[], &reason, &mut buf, 6).expect("encode");
        assert_eq!(&buf[..], &[pt::REASON_STRING, 0x00, 0x03, b'a', b'b', b'c']);

        // One byte short: both paths omit it (encode previously used content length `<`).
        assert_eq!(encoded_size_opt_props(&[], &reason, 5), 0);
        let mut buf = BytesMut::new();
        encode_opt_props(&[], &reason, &mut buf, 5).expect("encode");
        assert!(buf.is_empty(), "reason string that does not fit must be omitted");
    }

    /// User Properties are kept in order while they fit, and the Reason String only after
    /// all of them; the encode path writes exactly what the size path counted.
    #[test]
    fn opt_props_keep_what_fits_in_order() {
        let props: UserProperties = vec![("k", "v").into(), ("k", "v").into()]; // 7 wire bytes each
        let reason = Some(ByteString::from_static("abc")); // 6 wire bytes
        for (limit, expected) in [(20, 20), (19, 14), (14, 14), (13, 7), (7, 7), (6, 0), (0, 0)] {
            assert_eq!(
                encoded_size_opt_props(&props, &reason, limit),
                expected,
                "limit {limit}"
            );
        }
        for limit in 0..=21 {
            let mut buf = BytesMut::new();
            encode_opt_props(&props, &reason, &mut buf, limit).expect("encode");
            assert_eq!(
                buf.len(),
                encoded_size_opt_props(&props, &reason, limit),
                "limit {limit}"
            );
        }
    }

    /// The ACK property block reserves 4 bytes for its Property Length before trimming.
    #[test]
    fn ack_props_size_reserves_the_property_length() {
        let props: UserProperties = vec![("k", "v").into(), ("k", "v").into()];
        let reason = Some(ByteString::from_static("abc"));
        for (limit, expected) in [(3, 1), (10, 1), (11, 8), (17, 8), (18, 15), (24, 21)] {
            assert_eq!(
                ack_props::encoded_size(&props, &reason, limit),
                expected,
                "limit {limit}"
            );
        }
    }

    #[test]
    fn var_int_len_from_size_inverts_the_prefixed_length() {
        for len in (0u32..20_000).chain([2_097_151, 2_097_152, 268_435_455]) {
            assert_eq!(var_int_len_from_size(var_int_len(len as usize) + len), len, "len {len}");
        }
    }
}
