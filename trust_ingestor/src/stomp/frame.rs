use std::{num::ParseIntError, string::FromUtf8Error};

use bytes::{Buf, Bytes, BytesMut};

/// A decoded STOMP protocol frame.
///
/// Contains the frame's command, ordered headers, and body.
/// Headers retain their original order, including duplicate names.
///
/// The body contains the raw payload bytes, excluding the terminating
/// null byte. It is not interpreted as text or JSON.
///
/// Frames are produced by [`parse_frame`].
#[derive(Debug, PartialEq, Eq)]
pub struct Frame {
    command: Command,
    headers: Vec<Header>,
    body: Bytes,
}

/// An error encountered while decoding a STOMP frame.
///
/// Represents malformed input, such as invalid UTF-8, an unrecognised
/// command, an invalid header value, or an unexpected delimiter.
///
/// Incomplete input is not an error: [`parse_frame`] returns `Ok(None)`
/// when additional bytes are needed.
#[derive(Debug)]
pub struct FrameError {
    kind: FrameErrorKind,
    message: String,
}

#[derive(Debug)]
enum FrameErrorKind {
    InvalidUtf8,
    InvalidInteger,
    InvalidCommand,
    MissingExpectedByte,
    UnexpectedEmptyBuffer,
    MalformedHeartbeat,
    MalformedString,
}

impl From<FromUtf8Error> for FrameError {
    fn from(value: FromUtf8Error) -> Self {
        use FrameErrorKind::*;

        FrameError {
            kind: InvalidUtf8,
            message: value.to_string(),
        }
    }
}

impl From<ParseIntError> for FrameError {
    fn from(value: ParseIntError) -> Self {
        use FrameErrorKind::*;

        FrameError {
            kind: InvalidInteger,
            message: value.to_string(),
        }
    }
}

type Result<T> = std::result::Result<T, FrameError>;

/// STOMP commands currently recognised by the frame decoder.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Message,
    Connect,
    Connected,
}

impl TryFrom<String> for Command {
    type Error = FrameError;

    fn try_from(value: String) -> Result<Self> {
        match value.as_str() {
            "MESSAGE" => Ok(Command::Message),
            "CONNECT" => Ok(Command::Connect),
            "CONNECTED" => Ok(Command::Connected),
            s => Err(FrameError {
                kind: FrameErrorKind::InvalidCommand,
                message: format!("Unrecognised STOMP command: {}", s),
            }),
        }
    }
}

/// Decoded STOMP headers, including unrecognised extension headers.
#[derive(Debug, PartialEq, Eq)]
enum Header {
    MessageId(String),
    ContentLength(usize),
    HeartBeat(u64, u64),
    Custom(String, String),
}

/// Attempts to decode one STOMP frame from a receive buffer.
///
/// Discards complete leading EOLs (LF or CRLF), which may represent
/// heartbeat traffic or padding between frames.
///
/// Parses the first complete frame available in `buf`, leaving any
/// subsequent bytes in the buffer for later calls.
///
/// The parser operates speculatively on a borrowed view of the input.
/// Leading EOLs are consumed immediately; bytes belonging to a frame
/// are consumed only after that frame has been successfully decoded.
///
/// # Returns
///
/// - `Ok(Some(frame))` if a complete frame was decoded. Leading EOLs
///   and exactly one frame, including its null terminator, are consumed.
/// - `Ok(None)` if no complete frame is available. Complete leading EOLs
///   may be consumed, but incomplete EOLs and frame bytes are preserved.
/// - `Err(error)` if malformed input is encountered. Leading EOLs may
///   have been consumed, but the malformed frame remains in the buffer.
///
/// # Framing
///
/// A frame consists of:
///
/// 1. A command line, terminated by LF or CRLF.
/// 2. Zero or more `name:value` header lines.
/// 3. An empty line separating headers from the body.
/// 4. A body, delimited by `content-length` when present, or otherwise
///    by the first null byte.
/// 5. A terminating null byte.
///
/// Header escape sequences are decoded except for `CONNECT` and
/// `CONNECTED` frames, as per STOMP 1.2.
///
/// This function does not validate command-specific required headers
/// or manage the STOMP connection state.
pub fn parse_frame(buf: &mut BytesMut) -> Result<Option<Frame>> {
    // Discard complete leading EOLs.
    let mut cursor: &[u8] = buf.as_ref();
    clear_eols(&mut cursor);

    let consumed = buf.len() - cursor.len();
    buf.advance(consumed);

    // Make a separate cursor to do speculative parsing.
    // If frame is complete, we advance buf at the end.
    let mut cursor = &buf[..];

    let command = match try_parse_command(&mut cursor) {
        Ok(Some(c)) => c,
        Ok(None) => return Ok(None),
        Err(e) => return Err(e),
    };

    // The STOMP protocol specifies that for certain commands, we shouldn't
    // use escape sequences in headers.
    let decode_escapes = !matches!(command, Command::Connect | Command::Connected);

    let mut headers = Vec::new();

    loop {
        let line = match take_line(&mut cursor) {
            Some(line) => line,
            None => return Ok(None),
        };

        if line.is_empty() {
            break;
        }

        headers.push(parse_header(line, decode_escapes)?);
    }

    // Check for content-length header
    let content_length = headers.iter().find_map(|h| match h {
        Header::ContentLength(n) => Some(*n),
        _ => None,
    });

    let body = try_parse_body(&mut cursor, content_length)?;

    match body {
        Some(body) => {
            buf.advance(buf.len() - cursor.remaining());
            Ok(Some(Frame {
                command,
                headers,
                body,
            }))
        }
        None => Ok(None),
    }
}

/* ============================================================================
PARSER UTILITIES

Functions for manipulating buffers as part of parsing
*/

/// Takes one LF- or CRLF-terminated line from the cursor.
///
/// Returns the line's contents without the terminator, advancing the
/// cursor past it. Returns `None` without advancing if no complete
/// line is available.
///
/// An empty slice represents a complete blank line, not incomplete input.
fn take_line<'a>(cursor: &mut &'a [u8]) -> Option<&'a [u8]> {
    let pos = cursor.iter().position(|&b| b == b'\n')?;

    let line = &cursor[..pos];
    let line = line.strip_suffix(b"\r").unwrap_or(line);

    cursor.advance(pos + 1);

    Some(line)
}

/// Consumes complete leading LF or CRLF sequences from a cursor.
///
/// Advances the cursor past each complete EOL, leaving all subsequent
/// bytes untouched.
///
/// A trailing standalone CR is preserved because it may be the start
/// of an incomplete CRLF sequence.
///
/// Does not modify the underlying byte storage.
fn clear_eols(cursor: &mut &[u8]) {
    loop {
        let mut lookahead = *cursor;

        match take_line(&mut lookahead) {
            Some([]) => *cursor = lookahead,
            _ => break,
        }
    }
}

/// Expects and consumes a specified byte at the cursor's current position.
///
/// Returns an error if the cursor is empty or the next byte differs
/// from `expected`. The cursor advances by one byte when nonempty,
/// including when that byte is incorrect.
///
/// Intended for parsing components whose input is already known
/// to be complete.
fn check_and_skip_byte(buf: &mut &[u8], expected: u8) -> Result<()> {
    if buf.is_empty() {
        return Err(FrameError {
            kind: FrameErrorKind::UnexpectedEmptyBuffer,
            message: String::from("Buffer should not be empty"),
        });
    }
    let b = buf[0];
    buf.advance(1);

    if b != expected {
        return Err(FrameError {
            kind: FrameErrorKind::MissingExpectedByte,
            message: format!("Expected byte {} in buffer, but got {}", expected, b),
        });
    }

    Ok(())
}
// ============================================================================

/* ============================================================================
PARSER COMPONENTS

Functions for parsing pieces of a full frame, or checking frame characteristics
*/

/// Decodes a UTF-8 STOMP header name or value.
///
/// When `decode_escapes` is true, interprets the STOMP 1.2 sequences:
///
/// - `\r` as carriage return
/// - `\n` as line feed
/// - `\c` as colon
/// - `\\` as backslash
///
/// Unknown or incomplete escape sequences produce an error.
///
/// When `decode_escapes` is false, backslashes are preserved literally.
/// This is required for `CONNECT` and `CONNECTED` frames.
///
/// Returns an error if the input is not valid UTF-8.
fn decode_header_string(buf: &[u8], decode_escapes: bool) -> Result<String> {
    let raw_string = String::from_utf8(buf.to_vec())?;

    if decode_escapes {
        let mut escaped = String::new();
        let mut chars = raw_string.chars();

        while let Some(c) = chars.next() {
            match c {
                '\\' => {
                    let d = chars.next().ok_or(FrameError {
                        kind: FrameErrorKind::MalformedString,
                        message: format!("String {} contains invalid escape sequence", raw_string),
                    })?;
                    match d {
                        'r' => escaped.push('\r'),
                        'n' => escaped.push('\n'),
                        'c' => escaped.push(':'),
                        '\\' => escaped.push('\\'),
                        _ => {
                            return Err(FrameError {
                                kind: FrameErrorKind::MalformedString,
                                message: format!(
                                    "String {} contains invalid escape sequence",
                                    raw_string
                                ),
                            });
                        }
                    }
                }
                _ => escaped.push(c),
            }
        }

        Ok(escaped)
    } else {
        Ok(raw_string)
    }
}

/// Attempts to parse a STOMP command line.
///
/// Advances the cursor past the LF or CRLF terminator on success.
/// Returns `Ok(None)` without advancing if no complete line exists.
///
/// Returns an error for invalid UTF-8 or an unrecognised command.
fn try_parse_command(buf: &mut &[u8]) -> Result<Option<Command>> {
    let command_bytes = match take_line(buf) {
        Some(x) => x,
        None => return Ok(None),
    };

    (String::from_utf8(command_bytes.to_vec())?)
        .try_into()
        .map(Some)
}

/// Parses a complete STOMP header line into a typed header.
///
/// `header_bytes` must exclude the line terminator. The first literal
/// colon separates the header name from its value; any subsequent
/// colons belong to the value.
///
/// Both parts are decoded as UTF-8, with optional STOMP escape decoding.
/// Recognised headers are converted into typed variants; all others
/// are retained as custom name-value pairs.
///
/// Returns an error for a missing separator, invalid encoding,
/// malformed escape sequence, or invalid typed value.
fn parse_header(header_bytes: &[u8], decode_escapes: bool) -> Result<Header> {
    let colon = header_bytes
        .iter()
        .position(|&b| b == b':')
        .ok_or(FrameError {
            kind: FrameErrorKind::MissingExpectedByte,
            message: "Header contains no colon separator".to_string(),
        })?;

    let key_bytes = &header_bytes[..colon];
    let value_bytes = &header_bytes[colon + 1..];

    let key = decode_header_string(key_bytes, decode_escapes)?;

    match key.as_str() {
        "message-id" => Ok(Header::MessageId(decode_header_string(
            value_bytes,
            decode_escapes,
        )?)),
        "content-length" => {
            let value_str = decode_header_string(value_bytes, decode_escapes)?;
            let value = value_str.parse::<usize>()?;
            Ok(Header::ContentLength(value))
        }
        "heart-beat" => {
            let value = decode_header_string(value_bytes, decode_escapes)?;
            let (x, y) = value.split_once(',').ok_or(FrameError {
                kind: FrameErrorKind::MalformedHeartbeat,
                message: format!("Invalid heartbeat specification: {}", value),
            })?;
            Ok(Header::HeartBeat(x.parse::<u64>()?, y.parse::<u64>()?))
        }
        _ => Ok(Header::Custom(
            key,
            decode_header_string(value_bytes, decode_escapes)?,
        )),
    }
}

/// Attempts to extract a complete STOMP frame body.
///
/// If `content_length` is provided, reads exactly that many body bytes
/// and requires a null byte immediately afterward. Embedded null bytes
/// are permitted within a length-delimited body.
///
/// Otherwise, the first null byte marks the end of the body.
///
/// Returns `Ok(None)` if the body or its terminator is incomplete.
/// Returns an error if the required terminator is incorrect.
///
/// On success, advances the cursor past the body and null terminator,
/// returning the body without the terminator.
fn try_parse_body(buf: &mut &[u8], content_length: Option<usize>) -> Result<Option<Bytes>> {
    if let Some(n) = content_length {
        if buf.len() < n {
            return Ok(None);
        } else {
            let body = buf.copy_to_bytes(n);
            // If the frame is complete, the next byte must be the terminating
            // null; anything else is an error. However, if buf is now empty,
            // the frame may simply be incomplete .
            if buf.is_empty() {
                return Ok(None);
            }
            check_and_skip_byte(buf, b'\0')?;
            return Ok(Some(body));
        }
    };

    if let Some(n) = buf.iter().position(|&b| b == b'\0') {
        let body = buf.copy_to_bytes(n);
        buf.advance(1); // Consume the terminating null
        Ok(Some(body))
    } else {
        Ok(None)
    }
}
// ============================================================================

#[cfg(test)]
mod tests {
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
        let mut buffer =
            BytesMut::from(&b"MESSAGE\ncontent-length:3\n\na\0b\0MESSAGE\n\nnext\0"[..]);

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
}
