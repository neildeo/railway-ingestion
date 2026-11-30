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
    InvalidContentLength,
    InvalidCommand,
    MissingExpectedByte,
    UnexpectedEmptyBuffer,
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
            kind: InvalidContentLength,
            message: value.to_string(),
        }
    }
}

type Result<T> = std::result::Result<T, FrameError>;

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Message,
}

impl TryFrom<String> for Command {
    type Error = FrameError;

    fn try_from(value: String) -> Result<Self> {
        match value.as_str() {
            "MESSAGE" => Ok(Command::Message),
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

/*
PARSER UTILITIES

Functions for manipulating buffers as part of parsing
*/

/// Check if buffer contains specified byte value
fn scan_for_byte(buf: &BytesMut, value: u8) -> bool {
    for b in buf {
        if *b == value {
            return true;
        }
    }

    false
}

/// Split frame buffer at a given byte value
///
/// If value is found, splits off `buf` at the value index. If `include_value`,
/// the value is included at the end of the first part. Otherwise, the value
/// byte does not appear in either part.
/// Returns `FrameError` if byte is not found
fn split_at_byte(buf: &mut BytesMut, value: u8, include_value: bool) -> Result<BytesMut> {
    if let Some(n) = buf.iter().position(|b| *b == value) {
        if include_value {
            return Ok(buf.split_to(n + 1));
        } else {
            let mut left = buf.split_to(n + 1);
            left.truncate(left.len().saturating_sub(1));
            return Ok(left);
        }
    }

    Err(FrameError {
        kind: FrameErrorKind::MissingExpectedByte,
        message: format!("Could not find byte {} in buffer", value),
    })
}

/// Check next byte, then consume it
///
/// Check if the next (i.e. first) byte in the provided
/// buffer matches `value`. If so, consume the byte.
///
/// This is used for section delimiters, colons in key-value
/// pairs, and the like.
fn check_and_skip_byte(buf: &mut BytesMut, value: u8) -> Result<()> {
    if buf.is_empty() {
        return Err(FrameError {
            kind: FrameErrorKind::UnexpectedEmptyBuffer,
            message: String::from("Buffer should not be empty"),
        });
    }
    let b = buf.split_to(1)[0];

    if b != value {
        return Err(FrameError {
            kind: FrameErrorKind::MissingExpectedByte,
            message: format!("Could not find byte {} in buffer", value),
        });
    }

    Ok(())
}

/* ============================================================================
PARSER COMPONENTS

Functions for parsing pieces of a full frame, or checking frame characteristics
*/

/// Convert a bytes buffer into a string
fn buf_to_string(buf: BytesMut) -> Result<String> {
    String::from_utf8(buf.to_vec()).map_err(Into::into)
}

/// Parse command of frame, assuming the command section is complete
/// The newline at the end of the section is consumed.
fn parse_command(buf: &mut BytesMut) -> Result<Command> {
    let command_bytes = split_at_byte(buf, b'\n', false)?;
    let command = String::from_utf8(command_bytes.to_vec())?;

    command.try_into()
}

/// Attempt to parse the frame command
///
/// Returns `None` if the command section is incomplete.
/// The newline at the end of the section is consumed.
fn try_parse_command(buf: &mut BytesMut) -> Result<Option<Command>> {
    if scan_for_byte(buf, b'\n') {
        parse_command(buf).map(Some)
    } else {
        Ok(None)
    }
}

/// Parse a single frame header, assuming it is complete
///
/// This handles header variant parsing as well as escapes.
/// The newline at the end of the header is consumed.
/// TODO: escapes
fn parse_header(buf: &mut BytesMut) -> Result<Header> {
    let key_bytes = split_at_byte(buf, b':', false)?;
    let value_bytes = split_at_byte(buf, b'\n', false)?;
    let key = buf_to_string(key_bytes)?;

    match key.as_str() {
        "message-id" => Ok(Header::MessageId(buf_to_string(value_bytes)?)),
        "content-length" => {
            let value_str = buf_to_string(value_bytes)?;
            let value = value_str.parse::<usize>()?;
            Ok(Header::ContentLength(value))
        }
        _ => Ok(Header::Custom(key, buf_to_string(value_bytes)?)),
    }
}

/// Attempt to parse a frame header
///
/// Returns `None` if the header at the front of `buf` is incomplete
fn try_parse_header(buf: &mut BytesMut) -> Result<Option<Header>> {
    if scan_for_byte(buf, b'\n') {
        parse_header(buf).map(Some)
    } else {
        Ok(None)
    }
}

/// Parse frame body
///
/// If `content_length` is `Some`, returns a `Bytes` of the specified
/// length. Otherwise, reads up to a terminating null byte.
///
/// If `buf` is shorter than the specified length, or there is no terminating
/// null bytes, returns `Ok(None)`.
fn parse_body(buf: &mut BytesMut, content_length: Option<usize>) -> Result<Option<Bytes>> {
    if let Some(n) = content_length {
        if buf.len() < n {
            return Ok(None);
        } else {
            let body = buf.split_to(n);
            return Ok(Some(body.into()));
        }
    };

    if scan_for_byte(buf, b'\0') {
        let body = split_at_byte(buf, b'\0', false)?;
        return Ok(Some(body.into()));
    } else {
        return Ok(None);
    }
}
// ============================================================================

/// Attempts to parse a STOMP frame from the provided buffer
///
/// Returns `Ok(None)` if there is only an incomplete frame.
/// Otherwise, the first frame found is returned and trimmed from the buffer.
///
/// The protocol's basic structure is:
/// 1. A command terminated by a newline.
/// 2. Zero or more key:value headers, terminated by newlines.
/// 3. A blank line.
/// 4. A body containing arbitrary bytes.
/// 5. A null byte terminating the frame.
pub fn parse_frame(buf: &mut BytesMut) -> Result<Option<Frame>> {
    let command = match try_parse_command(buf) {
        Ok(Some(c)) => c,
        Ok(None) => return Ok(None),
        Err(e) => return Err(e),
    };

    let mut headers = Vec::new();

    while buf.first().is_some_and(|b| b != &b'\n') {
        if let Some(header) = try_parse_header(buf)? {
            headers.push(header);
        } else {
            return Ok(None);
        }
    }

    // Headers section is complete; consume newline
    check_and_skip_byte(buf, b'\n')?;

    // Check for content-length header
    let content_length = headers.iter().find_map(|h| match h {
        Header::ContentLength(n) => Some(*n),
        _ => None,
    });

    let body = parse_body(buf, content_length)?;

    match body {
        Some(body) => Ok(Some(Frame {
            command,
            headers,
            body,
        })),
        None => Ok(None),
    }
}

/// Check if buffer contains a full STOMP frame
///
/// If so, returns `Some(n)` where `n` is the byte offset of the frame end.
/// Otherwise returns `None`.
fn check_full_frame_size(buffer: &BytesMut) -> Option<usize> {
    for (i, b) in buffer.iter().enumerate() {
        if *b == b'\0' {
            return Some(i);
        }
    }

    None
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
}
