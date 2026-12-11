//! MQTT fixed header and Remaining Length framing (§2.1, §2.1.4; Variable Byte Integer §1.5.5).

use std::io::Cursor;
use std::num::NonZeroU16;

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::codec::error::{DecodeError, EncodeError};

/// Wire length of a packet-id-only control frame: type + Remaining Length `2` + Packet Identifier.
pub(crate) const MINIMAL_PACKET_ID_ACK_WIRE_LEN: usize = 4;

/// Encode a minimal packet-id ack frame (PUBACK/PUBREC/PUBREL/PUBCOMP Success without reason/props).
///
/// Layout: `header`, Remaining Length `0x02`, 16-bit Packet Identifier.
#[inline]
pub(crate) fn encode_minimal_packet_id_ack(buf: &mut BytesMut, header: u8, packet_id: NonZeroU16) {
    let pid = packet_id.get();
    buf.put_slice(&[header, 0x02, (pid >> 8) as u8, (pid & 0xFF) as u8]);
}

/// Reject packets whose Remaining Length payload is non-empty (PINGREQ/PINGRESP).
#[inline]
pub(crate) fn ensure_empty_body(src: &mut Bytes) -> Result<(), DecodeError> {
    ensure!(src.is_empty(), DecodeError::MalformedPacket("invalid encoding"));
    Ok(())
}

/// Decodes MQTT variable-length integer from byte slice
///
/// # Returns
/// (decoded value, bytes consumed) or None if incomplete
pub(crate) fn decode_variable_length(src: &[u8]) -> Result<Option<(u32, usize)>, DecodeError> {
    if src.is_empty() {
        return Ok(None);
    }
    let mut cur = Cursor::new(src);
    match decode_variable_length_cursor(&mut cur) {
        Ok(len) => Ok(Some((len, cur.position() as usize))),
        Err(DecodeError::MalformedPacket(_)) => {
            let consumed = cur.position() as usize;
            // Continuation bit on the last consumed byte means the varint is truncated.
            if consumed > 0 && src[consumed - 1] & 0x80 != 0 {
                Ok(None)
            } else {
                Err(DecodeError::MalformedPacket("invalid variable byte integer"))
            }
        }
        Err(e) => Err(e),
    }
}

/// Decodes variable-length integer from buffer
///
/// # MQTT Spec
/// Variable length integers use up to 4 bytes with continuation bits
/// Max value: 268,435,455 (wire bytes 0xFF 0xFF 0xFF 0x7F)
///
/// Minimality ([MQTT-1.5.5-1]): an encoding is non-minimal iff its final byte
/// contributes no bits — i.e. a multi-byte encoding whose last byte is `0x00`.
#[inline]
pub(crate) fn decode_variable_length_cursor<B: Buf>(src: &mut B) -> Result<u32, DecodeError> {
    let mut shift: u32 = 0;
    let mut len: u32 = 0;
    loop {
        ensure!(
            src.has_remaining(),
            DecodeError::MalformedPacket("truncated variable byte integer")
        );
        let val = src.get_u8();
        len |= ((val & 0b0111_1111) as u32) << shift;
        if val & 0b1000_0000 == 0 {
            ensure!(
                val != 0 || shift == 0,
                DecodeError::MalformedPacket("non-minimal variable byte integer")
            );
            return Ok(len);
        }
        ensure!(shift < 21, DecodeError::InvalidLength);
        shift += 7;
    }
}

/// MQTT maximum encodable remaining length (268,435,455).
pub(crate) const MAX_VARIABLE_LENGTH: u32 = 268_435_455;

/// Adds encoded sizes and stops just past what any packet can hold. Sums over a caller's
/// collections use it: on a 32-bit target, thousands of cheap `Bytes` clones could otherwise
/// wrap `usize` to a small size that passes the Remaining Length and Maximum Packet Size checks.
#[inline]
pub(crate) fn capped_size_sum(a: usize, b: usize) -> usize {
    a.saturating_add(b).min(MAX_VARIABLE_LENGTH as usize + 1)
}

/// Writes MQTT variable-length integer to buffer.
#[inline]
pub(crate) fn write_variable_length(len: u32, dst: &mut BytesMut) -> Result<(), EncodeError> {
    match len {
        0..=127 => dst.put_u8(len as u8),
        128..=16_383 => dst.put_slice(&[((len & 0b0111_1111) | 0b1000_0000) as u8, (len >> 7) as u8]),
        16_384..=2_097_151 => {
            dst.put_slice(&[
                ((len & 0b0111_1111) | 0b1000_0000) as u8,
                (((len >> 7) & 0b0111_1111) | 0b1000_0000) as u8,
                (len >> 14) as u8,
            ]);
        }
        2_097_152..=MAX_VARIABLE_LENGTH => {
            dst.put_slice(&[
                ((len & 0b0111_1111) | 0b1000_0000) as u8,
                (((len >> 7) & 0b0111_1111) | 0b1000_0000) as u8,
                (((len >> 14) & 0b0111_1111) | 0b1000_0000) as u8,
                (len >> 21) as u8,
            ]);
        }
        _ => return Err(EncodeError::InvalidLength),
    }
    Ok(())
}

/// The Remaining Length and the whole wire length of a packet whose body is `body_len` bytes.
/// Refuses a body the Remaining Length cannot carry (§2.1.4) and a packet over the peer's
/// Maximum Packet Size (`0`: none), before a `u32` cast could truncate either.
#[inline]
pub(crate) fn frame_len(body_len: usize, max_packet_size: u32) -> Result<(u32, u32), EncodeError> {
    if body_len > MAX_VARIABLE_LENGTH as usize {
        return Err(EncodeError::InvalidLength);
    }
    let body_len = body_len as u32;
    let wire_len = 1 + crate::codec::properties::var_int_len_u32(body_len) + body_len;
    if max_packet_size != 0 && wire_len > max_packet_size {
        return Err(EncodeError::OverMaxPacketSize {
            size: wire_len,
            max: max_packet_size,
        });
    }
    Ok((body_len, wire_len))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::error::EncodeError;

    #[test]
    fn capped_size_sum_cannot_wrap_below_the_remaining_length_limit() {
        let over = MAX_VARIABLE_LENGTH as usize + 1;
        assert_eq!(capped_size_sum(usize::MAX, 5), over);
        assert_eq!(capped_size_sum(over, over), over);
        assert_eq!(capped_size_sum(3, 4), 7);
    }

    #[test]
    fn variable_length_encoding_keeps_every_bit_at_each_width() {
        // Mixed bit patterns, so a lost or shifted group shows up; one vector per width boundary.
        let cases: &[(u32, &[u8])] = &[
            (0, &[0x00]),
            (127, &[0x7F]),
            (128, &[0x80, 0x01]),
            (321, &[0xC1, 0x02]),
            (16_383, &[0xFF, 0x7F]),
            (16_384, &[0x80, 0x80, 0x01]),
            (1_193_046, &[0xD6, 0xE8, 0x48]),
            (2_097_151, &[0xFF, 0xFF, 0x7F]),
            (2_097_152, &[0x80, 0x80, 0x80, 0x01]),
            (11_259_375, &[0xEF, 0x9B, 0xAF, 0x05]),
            (268_435_455, &[0xFF, 0xFF, 0xFF, 0x7F]),
        ];
        for &(value, wire) in cases {
            let mut buf = BytesMut::new();
            write_variable_length(value, &mut buf).unwrap();
            assert_eq!(buf.as_ref(), wire, "encoding {value}");
            assert_eq!(
                decode_variable_length(wire).unwrap(),
                Some((value, wire.len())),
                "decoding {value}"
            );
        }
    }

    #[test]
    fn variable_length_rejects_oversized_values() {
        let mut buf = BytesMut::new();
        assert!(matches!(
            write_variable_length(268_435_456, &mut buf),
            Err(EncodeError::InvalidLength)
        ));
        // A fifth byte would be needed: more than four bytes is not a Variable Byte Integer.
        assert!(matches!(
            decode_variable_length(&[0xFF, 0xFF, 0xFF, 0xFF]),
            Err(DecodeError::InvalidLength)
        ));
    }

    #[test]
    fn variable_length_rejects_non_minimal_encoding() {
        // 0 must be a single 0x00 byte, not 0x80 0x00. [MQTT-1.5.5-1]
        assert!(matches!(
            decode_variable_length(&[0x80, 0x00]),
            Err(DecodeError::MalformedPacket(_))
        ));
        // 128 must be 0x80 0x01, not 0x80 0x80 0x00.
        assert!(matches!(
            decode_variable_length(&[0x80, 0x80, 0x00]),
            Err(DecodeError::MalformedPacket(_))
        ));
        // Trailing continuation without follow-up stays incomplete.
        assert_eq!(decode_variable_length(&[0x80]).unwrap(), None);
    }

    #[test]
    fn ensure_empty_body_rejects_non_empty() {
        let mut empty = Bytes::new();
        assert!(ensure_empty_body(&mut empty).is_ok());
        let mut non_empty = Bytes::from_static(b"\x00");
        assert!(matches!(
            ensure_empty_body(&mut non_empty),
            Err(DecodeError::MalformedPacket(_))
        ));
    }
}
