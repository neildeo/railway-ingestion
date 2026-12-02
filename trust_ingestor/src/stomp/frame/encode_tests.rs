use super::*;

#[test]
fn encodes_connect_frame() {
    let frame = Frame {
        command: Command::Connect,
        headers: vec![
            Header::Custom("accept-version".into(), "1.2".into()),
            Header::Custom("host".into(), "localhost".into()),
            Header::HeartBeat(10000, 10000),
        ],
        body: Bytes::new(),
    };

    let actual = encode_frame(&frame).unwrap();

    assert_eq!(
        actual.as_ref(),
        b"CONNECT\n\
          accept-version:1.2\n\
          host:localhost\n\
          heart-beat:10000,10000\n\
          \n\0"
    );
}

#[test]
fn encodes_subscribe_frame() {
    let frame = Frame {
        command: Command::Subscribe,
        headers: vec![
            Header::Custom("id".into(), "trust".into()),
            Header::Custom("destination".into(), "/topic/TRAIN_MVT_ALL_TOC".into()),
            Header::Custom("ack".into(), "client-individual".into()),
        ],
        body: Bytes::new(),
    };

    let actual = encode_frame(&frame).unwrap();

    assert_eq!(
        actual.as_ref(),
        b"SUBSCRIBE\n\
          id:trust\n\
          destination:/topic/TRAIN_MVT_ALL_TOC\n\
          ack:client-individual\n\
          \n\0"
    );
}

#[test]
fn encodes_ack_frame() {
    let frame = Frame {
        command: Command::Ack,
        headers: vec![Header::Custom("id".into(), "ack-123".into())],
        body: Bytes::new(),
    };

    let actual = encode_frame(&frame).unwrap();

    assert_eq!(actual.as_ref(), b"ACK\nid:ack-123\n\n\0");
}

#[test]
fn encodes_disconnect_frame() {
    let frame = Frame {
        command: Command::Disconnect,
        headers: vec![Header::Custom("receipt".into(), "shutdown-1".into())],
        body: Bytes::new(),
    };

    let actual = encode_frame(&frame).unwrap();

    assert_eq!(actual.as_ref(), b"DISCONNECT\nreceipt:shutdown-1\n\n\0");
}

#[test]
fn escapes_header_names_and_values() {
    let frame = Frame {
        command: Command::Subscribe,
        headers: vec![Header::Custom(
            "x:key\\name".into(),
            "first:second\nthird\rfourth\\end".into(),
        )],
        body: Bytes::new(),
    };

    let actual = encode_frame(&frame).unwrap();

    assert_eq!(
        actual.as_ref(),
        b"SUBSCRIBE\nx\\ckey\\\\name:first\\csecond\\nthird\\rfourth\\\\end\n\n\0"
    );
}

#[test]
fn connect_headers_are_not_escaped() {
    let frame = Frame {
        command: Command::Connect,
        headers: vec![
            Header::Custom("login".into(), r"user\name".into()),
            Header::Custom("passcode".into(), r"secret\value".into()),
        ],
        body: Bytes::new(),
    };

    let actual = encode_frame(&frame).unwrap();

    assert_eq!(
        actual.as_ref(),
        b"CONNECT\nlogin:user\\name\npasscode:secret\\value\n\n\0"
    );
}

#[test]
fn preserves_header_order_and_duplicates() {
    let frame = Frame {
        command: Command::Subscribe,
        headers: vec![
            Header::Custom("x-key".into(), "first".into()),
            Header::Custom("x-key".into(), "second".into()),
            Header::Custom("id".into(), "sub-1".into()),
        ],
        body: Bytes::new(),
    };

    let actual = encode_frame(&frame).unwrap();

    assert_eq!(
        actual.as_ref(),
        b"SUBSCRIBE\nx-key:first\nx-key:second\nid:sub-1\n\n\0"
    );
}

#[test]
fn encodes_binary_body_with_content_length() {
    let frame = Frame {
        command: Command::Message,
        headers: vec![Header::ContentLength(5)],
        body: Bytes::from_static(b"ab\0cd"),
    };

    let actual = encode_frame(&frame).unwrap();

    assert_eq!(actual.as_ref(), b"MESSAGE\ncontent-length:5\n\nab\0cd\0");
}

#[test]
fn rejects_incorrect_content_length() {
    let frame = Frame {
        command: Command::Message,
        headers: vec![Header::ContentLength(10)],
        body: Bytes::from_static(b"hello"),
    };

    assert!(encode_frame(&frame).is_err());
}

#[test]
fn rejects_embedded_null_without_content_length() {
    let frame = Frame {
        command: Command::Message,
        headers: vec![],
        body: Bytes::from_static(b"ab\0cd"),
    };

    assert!(encode_frame(&frame).is_err());
}

#[test]
fn round_trips_frame_with_escaped_headers() {
    let original = Frame {
        command: Command::Subscribe,
        headers: vec![
            Header::Custom("id".into(), "sub-1".into()),
            Header::Custom("x:note".into(), "line one\nline two\\end".into()),
        ],
        body: Bytes::new(),
    };

    let encoded = encode_frame(&original).unwrap();
    let mut buffer = BytesMut::from(encoded.as_ref());

    let decoded = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(decoded, original);
    assert!(buffer.is_empty());
}

#[test]
fn round_trips_binary_body() {
    let original = Frame {
        command: Command::Message,
        headers: vec![
            Header::ContentLength(5),
            Header::MessageId("message-123".into()),
        ],
        body: Bytes::from_static(b"ab\0cd"),
    };

    let encoded = encode_frame(&original).unwrap();
    let mut buffer = BytesMut::from(encoded.as_ref());

    let decoded = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(decoded, original);
    assert!(buffer.is_empty());
}

#[test]
fn rejects_unrepresentable_headers() {
    let cases = [
        (
            Command::Connect,
            Header::Custom("login".into(), "alice\nadmin:true".into()),
        ),
        (
            Command::Connect,
            Header::Custom("bad:name".into(), "value".into()),
        ),
        (
            Command::Subscribe,
            Header::Custom("".into(), "value".into()),
        ),
        (
            Command::Subscribe,
            Header::Custom("name".into(), "bad\0value".into()),
        ),
    ];

    for (command, header) in cases {
        let frame = Frame {
            command,
            headers: vec![header],
            body: Bytes::new(),
        };

        assert!(
            encode_frame(&frame).is_err(),
            "Expected invalid header to be rejected: {frame:?}"
        );
    }
}
