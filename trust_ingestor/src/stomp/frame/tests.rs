use super::*;

fn assert_malformed(input: &[u8]) {
    let mut buffer = BytesMut::from(input);

    assert!(
        parse_frame(&mut buffer).is_err(),
        "Expected malformed input to fail: {input:?}"
    );

    assert_eq!(
        buffer.as_ref(),
        input,
        "Malformed frame unexpectedly consumed input: {input:?}"
    );
}

fn assert_limit_exceeded(input: &[u8]) {
    let mut buffer = BytesMut::from(input);

    let error = parse_frame(&mut buffer).unwrap_err();

    assert!(
        matches!(error.kind, FrameErrorKind::LimitExceeded),
        "Expected LimitExceeded, got {error:?}"
    );

    assert_eq!(
        buffer.as_ref(),
        input,
        "Limit violation unexpectedly consumed input"
    );
}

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

#[test]
fn rejects_invalid_commands() {
    let cases: &[&[u8]] = &[
        b"UNKNOWN\n\n\0",
        b"message\n\n\0",
        b"MESS AGE\n\n\0",
        b"MESSAGE \n\n\0",
        b"\rXMESSAGE\n\n\0",
    ];

    for input in cases {
        assert_malformed(input);
    }
}

#[test]
fn rejects_malformed_header_lines() {
    let cases: &[&[u8]] = &[
        // Missing name
        b"MESSAGE\n:value\n\n\0",
        // No colon separator
        b"MESSAGE\nheader\n\n\0",
        // A colon on the following line is not a separator
        b"MESSAGE\nheader\nvalid:value\n\n\0",
        // Bare CR inside a header name
        b"MESSAGE\nbad\rname:value\n\n\0",
        // Bare CR inside a header value
        b"MESSAGE\nname:bad\rvalue\n\n\0",
    ];

    for input in cases {
        assert_malformed(input);
    }
}

#[test]
fn accepts_empty_header_value() {
    let mut buffer = BytesMut::from(&b"MESSAGE\nx-empty:\n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(
        frame.headers,
        vec![Header::Custom("x-empty".into(), String::new())]
    );
    assert!(buffer.is_empty());
}

#[test]
fn rejects_invalid_utf8_in_commands_and_headers() {
    let cases: &[&[u8]] = &[
        // Command
        b"MESS\xFFAGE\n\n\0",
        // Header name
        b"MESSAGE\nx-\xFF:value\n\n\0",
        // Header value
        b"MESSAGE\nx-key:\xFF\n\n\0",
    ];

    for input in cases {
        assert_malformed(input);
    }
}

#[test]
fn accepts_non_utf8_body() {
    let mut buffer = BytesMut::from(&b"MESSAGE\ncontent-length:3\n\n\xFF\xFE\x00\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.body.as_ref(), b"\xFF\xFE\x00");
    assert!(buffer.is_empty());
}

#[test]
fn rejects_invalid_header_escapes() {
    let cases: &[&[u8]] = &[
        // Unknown escape in value
        b"MESSAGE\nx-key:hello\\tworld\n\n\0",
        // Unknown escape in name
        b"MESSAGE\nx\\tkey:value\n\n\0",
        // Trailing backslash in value
        b"MESSAGE\nx-key:hello\\\n\n\0",
        // Trailing backslash in name
        b"MESSAGE\nx-key\\:value\n\n\0",
        // Escaped colon cannot replace literal separator
        b"MESSAGE\nx\\ckey\\cvalue\n\n\0",
    ];

    for input in cases {
        assert_malformed(input);
    }
}

#[test]
fn decodes_escapes_in_header_names() {
    let mut buffer = BytesMut::from(&b"MESSAGE\nx\\ckey:some\\cvalue\n\n\0"[..]);

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(
        frame.headers,
        vec![Header::Custom(
            "x:key".to_string(),
            "some:value".to_string(),
        )]
    );
}

#[test]
fn rejects_invalid_content_lengths() {
    let cases: &[&[u8]] = &[
        b"MESSAGE\ncontent-length:\n\n\0",
        b"MESSAGE\ncontent-length:-1\n\n\0",
        b"MESSAGE\ncontent-length:1.5\n\n\0",
        b"MESSAGE\ncontent-length: 5\n\nhello\0",
        b"MESSAGE\ncontent-length:5 \n\nhello\0",
        b"MESSAGE\ncontent-length:999999999999999999999999999999999999999\n\n\0",
    ];

    for input in cases {
        assert_malformed(input);
    }
}

#[test]
fn rejects_invalid_heartbeat_values() {
    let cases: &[&[u8]] = &[
        b"CONNECTED\nheart-beat:\n\n\0",
        b"CONNECTED\nheart-beat:1000\n\n\0",
        b"CONNECTED\nheart-beat:,1000\n\n\0",
        b"CONNECTED\nheart-beat:1000,\n\n\0",
        b"CONNECTED\nheart-beat:1000,banana\n\n\0",
        b"CONNECTED\nheart-beat:-1,1000\n\n\0",
        b"CONNECTED\nheart-beat:1000,2000,3000\n\n\0",
        b"CONNECTED\nheart-beat:1000, 2000\n\n\0",
    ];

    for input in cases {
        assert_malformed(input);
    }
}

#[test]
fn rejects_wrong_null_terminator_after_content_length() {
    let cases: &[&[u8]] = &[
        // Expected NULL, got X
        b"MESSAGE\ncontent-length:3\n\nabcX\0",
        // Expected NULL, got LF
        b"MESSAGE\ncontent-length:3\n\nabc\n\0",
        // Expected NULL, got an additional body byte
        b"MESSAGE\ncontent-length:0\n\nx\0",
    ];

    for input in cases {
        assert_malformed(input);
    }
}

#[test]
fn incomplete_length_delimited_body_is_not_malformed() {
    let input = b"MESSAGE\ncontent-length:6\n\nab\0";

    let mut buffer = BytesMut::from(&input[..]);

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), input);
}

#[test]
fn rejects_oversized_incomplete_command_line() {
    let input = vec![b'M'; MAX_LINE_LENGTH + 1];

    // No newline has arrived. Nevertheless, this command
    // can no longer become valid.
    assert_limit_exceeded(&input);
}

#[test]
fn rejects_oversized_header_line() {
    let mut input = b"MESSAGE\nx:".to_vec();
    input.extend(vec![b'a'; MAX_LINE_LENGTH - 1]);
    input.extend_from_slice(b"\n\n\0");

    // The header contains MAX_LINE_LENGTH + 1 bytes
    // excluding its line terminator.
    assert_limit_exceeded(&input);
}

#[test]
fn accepts_header_line_at_length_limit() {
    let mut input = b"MESSAGE\nx:".to_vec();
    input.extend(vec![b'a'; MAX_LINE_LENGTH - 2]);
    input.extend_from_slice(b"\n\n\0");

    let mut buffer = BytesMut::from(input.as_slice());
    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.headers.len(), 1);
    assert!(buffer.is_empty());
}

#[test]
fn enforces_header_count_limit() {
    for count in [MAX_HEADERS, MAX_HEADERS + 1] {
        let mut input = b"MESSAGE\n".to_vec();

        for _ in 0..count {
            input.extend_from_slice(b"x:value\n");
        }

        input.extend_from_slice(b"\n\0");

        let mut buffer = BytesMut::from(input.as_slice());

        if count == MAX_HEADERS {
            let frame = parse_frame(&mut buffer).unwrap().unwrap();

            assert_eq!(frame.headers.len(), MAX_HEADERS);
            assert!(buffer.is_empty());
        } else {
            let error = parse_frame(&mut buffer).unwrap_err();

            assert!(
                matches!(error.kind, FrameErrorKind::LimitExceeded),
                "Unexpected error: {error:?}"
            );
            assert_eq!(buffer.as_ref(), input);
        }
    }
}

#[test]
fn rejects_oversized_header_section() {
    let mut input = b"MESSAGE\n".to_vec();

    // Each header line is 400 bytes, including LF.
    // 90 headers = 36,000 bytes.
    // Neither the individual line limit nor header
    // count limit is exceeded.
    for _ in 0..90 {
        input.extend_from_slice(b"x:");
        input.extend(vec![b'a'; 397]);
        input.push(b'\n');
    }

    // No blank header/body separator yet.
    // The accumulated header section is already too large.
    assert_limit_exceeded(&input);
}

#[test]
fn rejects_oversized_declared_content_length() {
    let input = format!("MESSAGE\ncontent-length:{}\n\n", MAX_BODY_SIZE + 1);

    // No body has arrived, but the declared size is
    // already beyond our allowed maximum.
    assert_limit_exceeded(input.as_bytes());
}

#[test]
fn rejects_oversized_undelimited_body() {
    let mut input = b"MESSAGE\n\n".to_vec();
    input.extend(vec![b'a'; MAX_BODY_SIZE + 1]);

    // No NULL terminator. The parser must not
    // wait indefinitely for one.
    assert_limit_exceeded(&input);
}

#[test]
fn accepts_body_at_size_limit() {
    let mut input = b"MESSAGE\n\n".to_vec();
    input.extend(vec![b'a'; MAX_BODY_SIZE]);
    input.push(b'\0');

    let mut buffer = BytesMut::from(input.as_slice());
    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.body.len(), MAX_BODY_SIZE);
    assert!(buffer.is_empty());
}

#[test]
fn accepts_multiple_frames_exceeding_combined_body_limit() {
    let body_size = MAX_BODY_SIZE / 2 + 1;

    let mut input = Vec::new();

    for _ in 0..2 {
        input.extend_from_slice(b"MESSAGE\n\n");
        input.extend(vec![b'a'; body_size]);
        input.push(b'\0');
    }

    assert!(input.len() > MAX_BODY_SIZE);

    let mut buffer = BytesMut::from(input.as_slice());

    let first = parse_frame(&mut buffer).unwrap().unwrap();
    let second = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(first.body.len(), body_size);
    assert_eq!(second.body.len(), body_size);
    assert!(buffer.is_empty());
}

#[test]
fn accepts_header_line_at_length_limit_with_crlf() {
    let mut input = b"MESSAGE\r\nx:".to_vec();
    input.extend(vec![b'a'; MAX_LINE_LENGTH - 2]);
    input.extend_from_slice(b"\r\n\r\n\0");

    let mut buffer = BytesMut::from(input.as_slice());
    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.headers.len(), 1);
    assert!(buffer.is_empty());
}

#[test]
fn preserves_incomplete_crlf_at_line_length_limit() {
    let mut input = b"MESSAGE\nx:".to_vec();
    input.extend(vec![b'a'; MAX_LINE_LENGTH - 2]);
    input.push(b'\r');

    let mut buffer = BytesMut::from(input.as_slice());

    assert!(parse_frame(&mut buffer).unwrap().is_none());
    assert_eq!(buffer.as_ref(), input);

    buffer.extend_from_slice(b"\n\n\0");

    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.headers.len(), 1);
    assert!(buffer.is_empty());
}

#[test]
fn rejects_oversized_incomplete_header_line() {
    let mut input = b"MESSAGE\nx:".to_vec();
    input.extend(vec![b'a'; MAX_LINE_LENGTH - 1]);

    // Header contents exceed the limit; no LF has arrived.
    assert_limit_exceeded(&input);
}

#[test]
fn enforces_header_section_size_boundary() {
    // Four header lines, each 8192 bytes including LF.
    // Each line's contents are below MAX_LINE_LENGTH.
    let mut header_line = b"x:".to_vec();
    header_line.extend(vec![b'a'; MAX_LINE_LENGTH - 3]);
    header_line.push(b'\n');

    assert_eq!(header_line.len(), MAX_LINE_LENGTH);
    assert_eq!(4 * header_line.len(), MAX_HEADER_SECTION_SIZE);

    let mut input = b"MESSAGE\n".to_vec();

    for _ in 0..4 {
        input.extend_from_slice(&header_line);
    }

    input.extend_from_slice(b"\n\0");

    let mut buffer = BytesMut::from(input.as_slice());
    let frame = parse_frame(&mut buffer).unwrap().unwrap();

    assert_eq!(frame.headers.len(), 4);
    assert!(buffer.is_empty());

    // Increase the contents of one header by one byte.
    // No individual line exceeds MAX_LINE_LENGTH.
    let mut oversized = b"MESSAGE\n".to_vec();

    for i in 0..4 {
        if i == 0 {
            oversized.extend_from_slice(b"x:");
            oversized.extend(vec![b'a'; MAX_LINE_LENGTH - 2]);
            oversized.push(b'\n');
        } else {
            oversized.extend_from_slice(&header_line);
        }
    }

    oversized.extend_from_slice(b"\n\0");

    assert_limit_exceeded(&oversized);
}
