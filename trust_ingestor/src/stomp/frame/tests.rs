use super::*;

#[test]
fn parses_complete_frame() {
    let mut buffer = BytesMut::from(&b"MESSAGE\nmessage-id:abc123\n\nhello\0"[..]);

    let actual = parse_frame(&mut buffer).unwrap().unwrap();

    let expected = Frame {
        command: Command::Message,
        headers: vec![Header::MessageId("abc123".to_string())],
        body: Bytes::from_static(b"hello"),
    };

    assert_eq!(actual, expected);
    assert!(buffer.is_empty());
}

#[test]
fn incomplete_frame_does_not_consume_buffer() {
    let mut buffer = BytesMut::from(&b"MESSAGE\nmessage-id:abc123\n\nhel"[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), b"MESSAGE\nmessage-id:abc123\n\nhel");
}

#[test]
fn parses_multiple_frames() {
    let mut buffer = BytesMut::from(&b"MESSAGE\n\nfirst\0MESSAGE\n\nsecond\0"[..]);

    let first = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(first.body, Bytes::from_static(b"first"));
    assert_eq!(buffer.as_ref(), b"MESSAGE\n\nsecond\0");

    let second = parse_frame(&mut buffer).unwrap().unwrap();
    assert_eq!(second.body, Bytes::from_static(b"second"));

    assert!(buffer.is_empty());
}

#[test]
fn parses_typed_content_length() {
    let mut buffer = BytesMut::from(&b"MESSAGE\ncontent-length:5\n\nhello\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert!(matches!(
        frame.headers.as_slice(),
        [Header::ContentLength(5)]
    ));
    assert_eq!(frame.body, Bytes::from_static(b"hello"));
}

#[test]
fn rejects_non_numeric_content_length() {
    let mut buffer = BytesMut::from(&b"MESSAGE\ncontent-length:banana\n\nhello\0"[..]);

    assert!(parse_frame(&mut buffer).is_err());
}

#[test]
fn parses_heartbeat_header() {
    let mut buffer = BytesMut::from(&b"CONNECTED\nheart-beat:10000,5000\n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert!(matches!(
        frame.headers.as_slice(),
        [Header::HeartBeat(10000, 5000)]
    ));
}

#[test]
fn rejects_invalid_heartbeat_header() {
    let mut buffer = BytesMut::from(&b"CONNECTED\nheart-beat:10000,banana\n\n\0"[..]);

    assert!(parse_frame(&mut buffer).is_err());
}

#[test]
fn preserves_custom_headers() {
    let mut buffer = BytesMut::from(&b"MESSAGE\nx-custom:some-value\n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert!(matches!(
        frame.headers.as_slice(),
        [Header::Custom(name, value)]
            if name == "x-custom" && value == "some-value"
    ));
}

#[test]
fn content_length_allows_embedded_null_bytes() {
    let mut buffer = BytesMut::from(&b"MESSAGE\ncontent-length:5\n\nab\0cd\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.body, Bytes::from_static(b"ab\0cd"));
    assert!(buffer.is_empty());
}

#[test]
fn content_length_requires_terminating_null() {
    let mut buffer = BytesMut::from(&b"MESSAGE\ncontent-length:5\n\nhello"[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), b"MESSAGE\ncontent-length:5\n\nhello");
}

#[test]
fn content_length_rejects_wrong_terminator() {
    let mut buffer = BytesMut::from(&b"MESSAGE\ncontent-length:5\n\nhelloX\0"[..]);

    assert!(parse_frame(&mut buffer).is_err());
}

#[test]
fn zero_content_length_allows_empty_body() {
    let mut buffer = BytesMut::from(&b"MESSAGE\ncontent-length:0\n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert!(frame.body.is_empty());
    assert!(buffer.is_empty());
}

#[test]
fn accepts_crlf_line_endings() {
    let mut buffer = BytesMut::from(&b"MESSAGE\r\nmessage-id:abc\r\n\r\nhello\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.body, Bytes::from_static(b"hello"));
    assert!(buffer.is_empty());
}

#[test]
fn content_length_preserves_subsequent_frame() {
    let mut buffer = BytesMut::from(&b"MESSAGE\ncontent-length:3\n\na\0b\0MESSAGE\n\nnext\0"[..]);

    let first = parse_frame(&mut buffer).unwrap().unwrap();
    assert_eq!(first.body, Bytes::from_static(b"a\0b"));

    let second = parse_frame(&mut buffer).unwrap().unwrap();
    assert_eq!(second.body, Bytes::from_static(b"next"));

    assert!(buffer.is_empty());
}

#[test]
fn decodes_escaped_header_value() {
    let mut buffer =
        BytesMut::from(&b"MESSAGE\nx-custom:hello\\cworld\\nnext\\rline\\\\end\n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert!(matches!(
        frame.headers.as_slice(),
        [Header::Custom(name, value)]
            if name == "x-custom"
                && value == "hello:world\nnext\rline\\end"
    ));
}

#[test]
fn rejects_unknown_header_escape() {
    let mut buffer = BytesMut::from(&b"MESSAGE\nx-custom:hello\\tworld\n\n\0"[..]);

    assert!(parse_frame(&mut buffer).is_err());
}

#[test]
fn connect_headers_do_not_decode_escapes() {
    let mut buffer = BytesMut::from(&b"CONNECTED\nx-custom:hello\\cworld\n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert!(matches!(
        frame.headers.as_slice(),
        [Header::Custom(name, value)]
            if name == "x-custom" && value == r"hello\cworld"
    ));
}

#[test]
fn preserves_duplicate_headers_in_order() {
    let mut buffer = BytesMut::from(&b"MESSAGE\nx-key:first\nx-key:second\n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert!(matches!(
        frame.headers.as_slice(),
        [
            Header::Custom(first_name, first_value),
            Header::Custom(second_name, second_value)
        ]
        if first_name == "x-key"
            && first_value == "first"
            && second_name == "x-key"
            && second_value == "second"
    ));
}

#[test]
fn preserves_header_whitespace() {
    let mut buffer = BytesMut::from(&b"MESSAGE\nx-key:  some value  \n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert!(matches!(
        frame.headers.as_slice(),
        [Header::Custom(name, value)]
            if name == "x-key" && value == "  some value  "
    ));
}

#[test]
fn incomplete_after_complete_header_does_not_consume_buffer() {
    let input = b"MESSAGE\nmessage-id:abc123\n";
    let mut buffer = BytesMut::from(&input[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), input);
}

#[test]
fn incomplete_after_header_with_partial_crlf_does_not_consume_buffer() {
    let input = b"MESSAGE\r\nmessage-id:abc123\r\n\r";
    let mut buffer = BytesMut::from(&input[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), input);
}

#[test]
fn incomplete_after_command_does_not_consume_buffer() {
    let input = b"MESSAGE\n";
    let mut buffer = BytesMut::from(&input[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), input);
}

#[test]
fn rejects_header_without_colon_even_if_next_header_has_one() {
    let input = b"MESSAGE\nmalformed-header\nx-valid:value\n\n\0";
    let mut buffer = BytesMut::from(&input[..]);

    assert!(parse_frame(&mut buffer).is_err());
}

#[test]
fn parses_frame_split_at_every_byte_boundary() {
    let input =
        b"MESSAGE\r\nmessage-id:abc\r\ncontent-length:5\r\nx-note:hello\\cworld\r\n\r\nab\0cd\0";

    let expected = Frame {
        command: Command::Message,
        headers: vec![
            Header::MessageId("abc".to_string()),
            Header::ContentLength(5),
            Header::Custom("x-note".to_string(), "hello:world".to_string()),
        ],
        body: Bytes::from_static(b"ab\0cd"),
    };

    for split in 1..input.len() {
        let mut buffer = BytesMut::from(&input[..split]);

        assert!(
            parse_frame(&mut buffer).unwrap().is_none(),
            "Frame completed prematurely at split {split}"
        );
        assert_eq!(
            buffer.as_ref(),
            &input[..split],
            "Buffer changed at split {split}"
        );

        buffer.extend_from_slice(&input[split..]);

        let actual = parse_frame(&mut buffer).unwrap().unwrap();

        assert_eq!(actual, expected, "Incorrect frame at split {split}");
        assert!(buffer.is_empty(), "Unconsumed bytes at split {split}");
    }
}

#[test]
fn parses_frame_received_one_byte_at_a_time() {
    let input = b"MESSAGE\nmessage-id:abc\n\nhello\0";
    let mut buffer = BytesMut::new();

    for (i, byte) in input.iter().enumerate() {
        buffer.extend_from_slice(&[*byte]);

        if i < input.len() - 1 {
            assert!(
                parse_frame(&mut buffer).unwrap().is_none(),
                "Frame completed prematurely after byte {i}"
            );
            assert_eq!(buffer.as_ref(), &input[..=i]);
        }
    }

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.command, Command::Message);
    assert_eq!(frame.headers, vec![Header::MessageId("abc".to_string())]);
    assert_eq!(frame.body, Bytes::from_static(b"hello"));
    assert!(buffer.is_empty());
}

#[test]
fn preserves_incomplete_frame_after_consuming_complete_frame() {
    let mut buffer = BytesMut::from(&b"MESSAGE\n\nfirst\0MESSAGE\nmessage-id:abc\n\nsec"[..]);

    let first = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(first.body, Bytes::from_static(b"first"));
    assert_eq!(buffer.as_ref(), b"MESSAGE\nmessage-id:abc\n\nsec");

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), b"MESSAGE\nmessage-id:abc\n\nsec");

    buffer.extend_from_slice(b"ond\0");

    let second = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(second.command, Command::Message);
    assert_eq!(second.headers, vec![Header::MessageId("abc".to_string())]);
    assert_eq!(second.body, Bytes::from_static(b"second"));
    assert!(buffer.is_empty());
}

#[test]
fn discards_standalone_heartbeat_eols() {
    let mut buffer = BytesMut::from(&b"\n\r\n\n"[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert!(buffer.is_empty());
}

#[test]
fn discards_heartbeats_before_frame() {
    let mut buffer = BytesMut::from(&b"\n\r\nMESSAGE\n\nhello\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.command, Command::Message);
    assert_eq!(frame.body, Bytes::from_static(b"hello"));
    assert!(buffer.is_empty());
}

#[test]
fn parses_frames_separated_by_multiple_eols() {
    let mut buffer = BytesMut::from(&b"MESSAGE\n\nfirst\0\n\r\n\nMESSAGE\n\nsecond\0"[..]);

    let first = parse_frame(&mut buffer).unwrap().unwrap();
    assert_eq!(first.body, Bytes::from_static(b"first"));

    let second = parse_frame(&mut buffer).unwrap().unwrap();
    assert_eq!(second.body, Bytes::from_static(b"second"));

    assert!(buffer.is_empty());
}

#[test]
fn preserves_incomplete_crlf_heartbeat() {
    let mut buffer = BytesMut::from(&b"\n\r"[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), b"\r");

    buffer.extend_from_slice(b"\nMESSAGE\n\nhello\0");

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.body, Bytes::from_static(b"hello"));
    assert!(buffer.is_empty());
}

#[test]
fn preserves_incomplete_frame_after_leading_eols() {
    let mut buffer = BytesMut::from(&b"\n\r\nMESSAGE\nmessage-id:abc\n\nhel"[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());

    assert_eq!(buffer.as_ref(), b"MESSAGE\nmessage-id:abc\n\nhel");

    buffer.extend_from_slice(b"lo\0");

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.body, Bytes::from_static(b"hello"));
    assert!(buffer.is_empty());
}
