//! Control-message bodies captured from npm protomux 3.13.0 (compact-encoding 3.5.2). Each must
//! decode to the JS value and encode back to the same bytes.

use compact_encoding::{Bytes, decode, encode};
use protomux::control::{ChannelRef, Open};

#[test]
fn open_matches_js() {
    let id = [
        0x6b, 0x7a, 0xc6, 0x6b, 0x6d, 0xdd, 0xdb, 0x7d, 0xc9, 0x9d, 0xc1, 0x02, 0xd0, 0x55, 0x6d,
        0x45, 0x11, 0x7f, 0x21, 0x16, 0x98, 0x5c, 0x5d, 0x3a, 0x9b, 0xa8, 0x47, 0xd2, 0x85, 0x12,
        0x45, 0x0c,
    ];
    let with_id = [b"\x01\x0fhypercore/alpha\x20", id.as_slice(), b"\x02hs"].concat();
    let cases: [(&[u8], Open); 3] = [
        (
            &with_id,
            Open {
                local_id: 1,
                protocol: "hypercore/alpha".into(),
                id: Some(Bytes::copy_from_slice(&id)),
                handshake: Bytes::from_static(b"\x02hs"),
            },
        ),
        (
            b"\x02\x0cpeartube/rpc\x00",
            Open {
                local_id: 2,
                protocol: "peartube/rpc".into(),
                id: None,
                handshake: Bytes::new(),
            },
        ),
        (
            b"\x03\x01x\x01\x0e\x00",
            Open {
                local_id: 3,
                protocol: "x".into(),
                id: Some(Bytes::from_static(b"\x0e")),
                handshake: Bytes::from_static(b"\x00"),
            },
        ),
    ];
    for (bytes, value) in cases {
        assert_eq!(
            decode::<Open>(Bytes::copy_from_slice(bytes)).unwrap(),
            value
        );
        assert_eq!(encode(&value), bytes);
    }
}

#[test]
fn channel_ref_matches_js() {
    for id in 1u8..=3 {
        let value = ChannelRef { id: id.into() };
        assert_eq!(decode::<ChannelRef>(vec![id]).unwrap(), value);
        assert_eq!(encode(&value), [id].as_slice());
    }
}
