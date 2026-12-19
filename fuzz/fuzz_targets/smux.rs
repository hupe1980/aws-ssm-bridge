#![no_main]

use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;

// Compile the private decoder directly, without a public fuzz-only API.
#[path = "../../src/mux/frame.rs"]
mod frame;
use frame::{decode_frame, Decoded, HEADER_SIZE};

fuzz_target!(|wire: &[u8]| {
    let split = wire
        .first()
        .map_or(0, |n| usize::from(*n) * wire.len() / 255);
    let mut buf = BytesMut::new();
    let mut consumed = 0;
    for chunk in [&wire[..split], &wire[split..]] {
        buf.extend_from_slice(chunk);
        loop {
            let remaining = &wire[consumed..][..buf.len()];
            match decode_frame(&mut buf) {
                Decoded::Frame(frame) => {
                    assert_eq!(frame.cmd, remaining[1]);
                    assert_eq!(frame.stream_id.to_le_bytes(), remaining[4..8]);
                    let n = HEADER_SIZE + frame.payload.len();
                    assert_eq!(frame.payload, &remaining[HEADER_SIZE..n]);
                    assert_eq!(buf.len(), remaining.len() - n);
                    consumed += n;
                }
                Decoded::Incomplete => {
                    assert_eq!(&buf[..], remaining);
                    break;
                }
                Decoded::Corrupt(reason) => {
                    assert!(!reason.is_empty());
                    assert_eq!(&buf[..], remaining);
                    return;
                }
            }
        }
    }
});
