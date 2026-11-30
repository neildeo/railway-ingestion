use std::{num::ParseIntError, string::FromUtf8Error};

use bytes::{Buf, Bytes, BytesMut};

#[derive(Debug, PartialEq, Eq)]
pub struct Frame {
    command: Command,
    headers: Vec<Header>,
    body: Bytes,
}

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

#[derive(Debug, PartialEq, Eq)]
enum Header {
    MessageId(String),
    ContentLength(usize),
    HeartBeat(u64, u64),
    Custom(String, String),
}

/* ============================================================================
PARSER UTILITIES

Functions for manipulating buffers as part of parsing
*/
/// Take a line from the provided cursor
///
/// A line is ended by LF or CRLF. Returns `None` and leaves `cursor` unchanged
/// if a full line is not available. The line ending is consumed and not
/// included in the returned slice.
fn take_line<'a>(cursor: &mut &'a [u8]) -> Option<&'a [u8]> {
    let pos = cursor.iter().position(|&b| b == b'\n')?;

    let line = &cursor[..pos];
    let line = line.strip_suffix(b"\r").unwrap_or(line);

    cursor.advance(pos + 1);

    Some(line)
}

/// Check next byte, then consume it
///
/// Check if the next (i.e. first) byte in the provided
/// buffer matches `value`. If so, consume the byte.
///
/// This is used for section delimiters, colons in key-value
/// pairs, and the like.
fn check_and_skip_byte(buf: &mut &[u8], value: u8) -> Result<()> {
    if buf.is_empty() {
        return Err(FrameError {
            kind: FrameErrorKind::UnexpectedEmptyBuffer,
            message: String::from("Buffer should not be empty"),
        });
    }
    let b = buf[0];
    buf.advance(1);

    if b != value {
        return Err(FrameError {
            kind: FrameErrorKind::MissingExpectedByte,
            message: format!("Expected byte {} in buffer, but got {}", value, b),
        });
    }

    Ok(())
}

/// Check whether buffer begins with a line ending
///
/// Returns an error if buffer ends unexpectedly
fn starts_with_line_ending(buf: &[u8]) -> Result<Option<bool>> {
    if buf.is_empty() {
        return Ok(None);
    }

    match buf[0] {
        b'\n' => Ok(Some(true)),
        b'\r' => {
            if buf.len() == 1 {
                return Ok(None);
            }

            let expected_newline = buf[1];
            if expected_newline == b'\n' {
                Ok(Some(true))
            } else {
                Ok(Some(false))
            }
        }
        _ => Ok(Some(false)),
    }
}
// ============================================================================

/* ============================================================================
PARSER COMPONENTS

Functions for parsing pieces of a full frame, or checking frame characteristics
*/

/// Convert a byte buffer into a string
///
/// Handles the allowed escape characters in STOMP headers:
/// - \r (octet 92 and 114) translates to carriage return (octet 13)
/// - \n (octet 92 and 110) translates to line feed (octet 10)
/// - \c (octet 92 and 99) translates to : (octet 58)
/// - \\ (octet 92 and 92) translates to \ (octet 92)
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

/// Attempt to parse the frame command
///
/// Returns `None` if the command section is incomplete.
/// The line ending at the end of the section is consumed.
fn try_parse_command(buf: &mut &[u8]) -> Result<Option<Command>> {
    let command_bytes = match take_line(buf) {
        Some(x) => x,
        None => return Ok(None),
    };

    (String::from_utf8(command_bytes.to_vec())?)
        .try_into()
        .map(Some)
}

/// Parse a frame header
///
/// This handles header variant parsing as well as escapes.
/// The line ending at the end of the header is consumed.
/// Errors if a line ending is found within before the colon,
/// which indicates a malformed header.
///
/// This function is guaranteed to be handed a complete line (trimmed of
/// EOL), i.e. `header_bytes` is never incomplete.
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

/// Parse frame body
///
/// If `content_length` is `Some`, returns a `Bytes` of the specified
/// length. Otherwise, reads up to a terminating null byte.
///
/// If `buf` is shorter than the specified length, or there is no terminating
/// null bytes, returns `Ok(None)`.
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

/// Attempts to parse a STOMP frame from the provided buffer
///
/// Returns `Ok(None)` if there is only an incomplete frame.
/// Otherwise, the first frame found is returned and trimmed from the buffer.
///
/// The protocol's basic structure is:
/// 1. A command terminated by a line ending (LF or CRLF).
/// 2. Zero or more key:value headers, terminated by line endings.
/// 3. A blank line.
/// 4. A body containing arbitrary bytes.
/// 5. A null byte terminating the frame.
pub fn parse_frame(buf: &mut BytesMut) -> Result<Option<Frame>> {
    // Make a cheap copy of buf to do speculative parsing.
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
}
