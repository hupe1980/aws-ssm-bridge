use bytes::{Buf, Bytes, BytesMut};

pub(super) const VERSION: u8 = 1;
pub(super) const CMD_SYN: u8 = 0;
pub(super) const CMD_FIN: u8 = 1;
pub(super) const CMD_PSH: u8 = 2;
pub(super) const CMD_NOP: u8 = 3;

/// Fixed smux header size.
pub(super) const HEADER_SIZE: usize = 8;

/// Largest payload one smux frame may carry (32 KiB, the xtaci/smux default).
pub(super) const MAX_FRAME_PAYLOAD: usize = 32 * 1024;

/// One decoded frame.
pub(super) struct Frame {
    pub(super) cmd: u8,
    pub(super) stream_id: u32,
    pub(super) payload: Bytes,
}

/// Outcome of trying to decode from the reassembly buffer.
pub(super) enum Decoded {
    /// A complete frame was consumed.
    Frame(Frame),
    /// More bytes are needed.
    Incomplete,
    /// The stream is not smux and cannot be resynchronised.
    Corrupt(&'static str),
}

/// Decode one frame from the front of `buf`, consuming its bytes on success.
///
/// A wrong version byte or an over-long length field means the byte stream is
/// not smux at this offset. smux has no framing marker to resynchronise on, so
/// the only honest response is to fail the multiplexer rather than guess where
/// the next frame starts and hand corrupt bytes to a real TCP connection.
pub(super) fn decode_frame(buf: &mut BytesMut) -> Decoded {
    if buf.len() < HEADER_SIZE {
        return Decoded::Incomplete;
    }
    if buf[0] != VERSION {
        return Decoded::Corrupt("unexpected smux version byte");
    }
    let length = u16::from_le_bytes([buf[2], buf[3]]) as usize;
    if length > MAX_FRAME_PAYLOAD {
        return Decoded::Corrupt("smux frame length exceeds the protocol maximum");
    }
    match buf[1] {
        CMD_PSH => {}
        CMD_SYN | CMD_FIN | CMD_NOP if length == 0 => {}
        CMD_SYN | CMD_FIN | CMD_NOP => return Decoded::Corrupt("control frame carries a payload"),
        _ => return Decoded::Corrupt("unknown smux v1 command"),
    }
    if buf.len() < HEADER_SIZE + length {
        return Decoded::Incomplete;
    }

    buf.advance(1); // version, already validated
    let cmd = buf.get_u8();
    buf.advance(2); // length, already read
    let stream_id = buf.get_u32_le();
    // A small queued frame must not retain an entire large gateway message.
    let payload = Bytes::copy_from_slice(&buf[..length]);
    buf.advance(length);

    Decoded::Frame(Frame {
        cmd,
        stream_id,
        payload,
    })
}
