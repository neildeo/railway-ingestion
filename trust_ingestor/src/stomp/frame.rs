use std::{num::ParseIntError, string::FromUtf8Error};

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// A STOMP protocol frame.
///
/// Contains a command, ordered headers, and a binary body.
/// Headers preserve their order, including duplicates.
///
/// The body contains raw payload bytes, excluding the terminating
/// null byte. It is not interpreted as text or JSON.
///
/// Frames can be decoded using [`parse_frame`] and encoded using
/// [`encode_frame`].
#[derive(Debug, PartialEq, Eq)]
pub struct Frame {
    command: Command,
    headers: Vec<Header>,
    body: Bytes,
}

// Resource limits for a single decoded frame.
//
// Line length excludes LF/CRLF. Header count includes duplicates.
// The header-section limit applies to the aggregate encoded header lines.
// The body limit applies to payload bytes, excluding the null terminator.
//
// These are implementation safeguards, not STOMP protocol limits.
const MAX_LINE_LENGTH: usize = 8 * 1024;
const MAX_HEADERS: usize = 100;
const MAX_HEADER_SECTION_SIZE: usize = 32 * 1024;
const MAX_BODY_SIZE: usize = 1024 * 1024;

/// An error encountered while encoding or decoding a STOMP frame.
///
/// Represents malformed input, such as invalid UTF-8, an unrecognised
/// command, an invalid header value, or an unexpected delimiter.
///
/// Also represents resource-limit violations, including excessive
/// line length, header count, header-section size, or body size.
///
/// Incomplete input is not an error: [`parse_frame`] returns `Ok(None)`
/// when additional bytes are needed, provided no configured limit
/// has already been exceeded.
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
    MalformedBody,
    MalformedHeartbeat,
    MalformedString,
    MalformedHeader,
    LimitExceeded,
    InvalidContentLength,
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

/// STOMP commands currently recognised by the frame implementation.
#[derive(Debug, PartialEq, Eq)]
enum Command {
    Message,
    Connect,
    Connected,
    Subscribe,
    Ack,
    Disconnect,
}

impl Command {
    fn write_command(&self, buf: &mut BytesMut) {
        buf.extend_from_slice(self.as_bytes());
        buf.put_u8(b'\n');
    }

    fn requires_escapes(&self) -> bool {
        !matches!(self, Command::Connect | Command::Connected)
    }

    fn as_bytes(&self) -> &'static [u8] {
        match self {
            Command::Message => "MESSAGE".as_bytes(),
            Command::Connect => "CONNECT".as_bytes(),
            Command::Connected => "CONNECTED".as_bytes(),
            Command::Subscribe => "SUBSCRIBE".as_bytes(),
            Command::Ack => "ACK".as_bytes(),
            Command::Disconnect => "DISCONNECT".as_bytes(),
        }
    }
}

impl TryFrom<String> for Command {
    type Error = FrameError;

    fn try_from(value: String) -> Result<Self> {
        match value.as_str() {
            "MESSAGE" => Ok(Command::Message),
            "CONNECT" => Ok(Command::Connect),
            "CONNECTED" => Ok(Command::Connected),
            "SUBSCRIBE" => Ok(Command::Subscribe),
            "ACK" => Ok(Command::Ack),
            "DISCONNECT" => Ok(Command::Disconnect),
            s => Err(FrameError {
                kind: FrameErrorKind::InvalidCommand,
                message: format!("Unrecognised STOMP command: {}", s),
            }),
        }
    }
}

/// STOMP headers, including arbitrary extension headers.
///
/// Recognised headers have typed variants; other headers are
/// represented as name-value pairs.
///
/// Header order and duplicates are preserved by `Frame`.
#[derive(Debug, PartialEq, Eq)]
enum Header {
    MessageId(String),
    ContentLength(usize),
    HeartBeat(u64, u64),
    Custom(String, String),
}

impl Header {
    /// Appends a header and its LF terminator to the output buffer.
    ///
    /// Writes recognised headers using their canonical wire names.
    /// Custom header names and values are escaped according to STOMP 1.2
    /// when `encode_escapes` is true.
    ///
    /// Escaping is disabled for CONNECT and CONNECTED frames.
    ///
    /// Returns an error if a header cannot be represented without
    /// violating the framing syntax.
    fn write_header(&self, buf: &mut BytesMut, encode_escapes: bool) -> Result<()> {
        match self {
            Header::MessageId(s) => {
                buf.extend_from_slice("message-id:".as_bytes());
                encode_header_string(s, buf, encode_escapes)?;
                buf.put_u8(b'\n');
                Ok(())
            }
            Header::ContentLength(n) => {
                buf.extend_from_slice("content-length:".as_bytes());
                buf.extend_from_slice(n.to_string().as_bytes());
                buf.put_u8(b'\n');
                Ok(())
            }
            Header::HeartBeat(x, y) => {
                buf.extend_from_slice("heart-beat:".as_bytes());
                buf.extend_from_slice(x.to_string().as_bytes());
                buf.put_u8(b',');
                buf.extend_from_slice(y.to_string().as_bytes());
                buf.put_u8(b'\n');
                Ok(())
            }
            Header::Custom(k, v) => {
                if k.is_empty() {
                    return Err(FrameError {
                        kind: FrameErrorKind::MalformedHeader,
                        message: "Custom header key cannot be blank".to_string(),
                    });
                }
                encode_header_string(k, buf, encode_escapes)?;
                buf.put_u8(b':');
                encode_header_string(v, buf, encode_escapes)?;
                buf.put_u8(b'\n');
                Ok(())
            }
        }
    }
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
/// On success, the body is extracted from the receive buffer using
/// `BytesMut::split_to` and `freeze`, without copying its contents.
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
/// # Limits
///
/// Rejects frames that exceed the configured line, header count,
/// header-section, or body-size limits.
///
/// Limits are enforced during parsing, including on incomplete input
/// when enough bytes have arrived to establish a violation.
///
/// Resource-limit violations return `FrameErrorKind::LimitExceeded`.
/// The offending frame remains in the receive buffer, except that
/// any complete leading EOLs may already have been consumed.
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
    clear_eols(&mut cursor)?;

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
    let decode_escapes = command.requires_escapes();

    let mut headers = Vec::new();
    let mut header_section_size = 0usize;

    loop {
        let before = cursor.len();
        let line = match take_line(&mut cursor)? {
            Some(line) => line,
            None => return Ok(None),
        };

        if line.is_empty() {
            break;
        }
        header_section_size += before - cursor.len();

        headers.push(parse_header(line, decode_escapes)?);
        if headers.len() > MAX_HEADERS {
            return Err(FrameError {
                kind: FrameErrorKind::LimitExceeded,
                message: format!("Headers in excess of limit of {} provided", MAX_HEADERS),
            });
        }
        if header_section_size > MAX_HEADER_SECTION_SIZE {
            return Err(FrameError {
                kind: FrameErrorKind::LimitExceeded,
                message: format!(
                    "Header section has reached sized {}, exceeding limit of {}",
                    header_section_size, MAX_HEADER_SECTION_SIZE
                ),
            });
        }
    }

    // Check for content-length header
    let content_length = headers.iter().find_map(|h| match h {
        Header::ContentLength(n) => Some(*n),
        _ => None,
    });

    let body_length = match try_parse_body(&mut cursor, content_length)? {
        Some(n) => n,
        None => return Ok(None),
    };

    // Total bytes in this validated frame, including terminator.
    let frame_length = buf.len() - cursor.remaining();

    // The body occupies the final body_length bytes before NULL.
    let prefix_length = frame_length - body_length - 1;

    // Commit the successfully parsed frame.
    buf.advance(prefix_length);

    // Transfer ownership of the body bytes without copying.
    let body = buf.split_to(body_length).freeze();

    // Consume the terminating NULL.
    buf.advance(1);

    Ok(Some(Frame {
        command,
        headers,
        body,
    }))
}

/// Encodes a STOMP frame into its wire representation.
///
/// Writes the command, ordered headers, an empty line, the raw body,
/// and a terminating null byte.
///
/// Header names and values use STOMP 1.2 escaping, except for CONNECT
/// and CONNECTED frames.
///
/// # Validation
///
/// If a content-length header is present, its value must equal the
/// body length in bytes.
///
/// If no content-length header is present, the body must not contain
/// a null byte, since that would terminate the frame prematurely.
///
/// Invalid header representations are rejected.
///
/// This function does not validate command-specific required headers,
/// permitted frame directions, or STOMP session state.
///
/// # Returns
///
/// Returns the encoded frame as immutable `Bytes`, or a `FrameError`
/// if the frame cannot be represented correctly.
pub fn encode_frame(frame: &Frame) -> Result<Bytes> {
    let mut buf = BytesMut::new();
    let encode_escapes = frame.command.requires_escapes();

    frame.command.write_command(&mut buf);
    for header in &frame.headers {
        header.write_header(&mut buf, encode_escapes)?;
    }
    buf.put_u8(b'\n');

    let maybe_content_length = frame.headers.iter().find_map(|h| match h {
        Header::ContentLength(n) => Some(n),
        _ => None,
    });

    // Body validity checks:
    // - If specified, content length must match body length
    // - Otherwise, body must not contain a null byte
    if let Some(n) = maybe_content_length
        && *n != frame.body.len()
    {
        return Err(FrameError {
            kind: FrameErrorKind::InvalidContentLength,
            message: format!(
                "Content length header specifies {}, but body has length {}",
                n,
                frame.body.len()
            ),
        });
    }

    if maybe_content_length.is_none() && frame.body.contains(&b'\0') {
        return Err(FrameError {
            kind: FrameErrorKind::MalformedBody,
            message: "Body contains null byte but content-length not specified".to_string(),
        });
    }

    buf.extend(&frame.body);

    buf.put_u8(b'\0');

    Ok(buf.freeze())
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
/// Returns an error if the line size (with EOL removed) exceeds, or is
/// guaranteed to exceed, `MAX_LINE_LENGTH`.
///
/// An empty slice represents a complete blank line, not incomplete input.
fn take_line<'a>(cursor: &mut &'a [u8]) -> Result<Option<&'a [u8]>> {
    let pos = cursor
        .iter()
        .take(MAX_LINE_LENGTH + 2) // Need to account for potential CRLF
        .position(|&b| b == b'\n');

    match pos {
        Some(pos) => {
            let line = &cursor[..pos];
            let line = line.strip_suffix(b"\r").unwrap_or(line);

            if line.len() > MAX_LINE_LENGTH {
                return Err(FrameError {
                    kind: FrameErrorKind::LimitExceeded,
                    message: format!("Frame line length exceeds limit of {}", MAX_LINE_LENGTH),
                });
            }

            cursor.advance(pos + 1);
            Ok(Some(line))
        }

        None => {
            let exceeds_limit = cursor.len() > MAX_LINE_LENGTH
                && !(cursor.len() == MAX_LINE_LENGTH + 1 && cursor.last() == Some(&b'\r'));

            if exceeds_limit {
                Err(FrameError {
                    kind: FrameErrorKind::LimitExceeded,
                    message: format!("Frame line length exceeds limit of {}", MAX_LINE_LENGTH),
                })
            } else {
                Ok(None)
            }
        }
    }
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
///
/// Returns an error if the next line exceeds `MAX_LINE_LENGTH`.
/// Already-consumed EOLs remain consumed from the supplied cursor.
fn clear_eols(cursor: &mut &[u8]) -> Result<()> {
    loop {
        let mut lookahead = *cursor;

        match take_line(&mut lookahead)? {
            Some([]) => *cursor = lookahead,
            _ => break,
        }
    }

    Ok(())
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
/// Returns an error if the input is not valid UTF-8, or
/// contains a standalone literal CR (`\r`).
fn decode_header_string(buf: &[u8], decode_escapes: bool) -> Result<String> {
    let raw_string = String::from_utf8(buf.to_vec())?;

    if raw_string.contains('\r') {
        return Err(FrameError {
            kind: FrameErrorKind::MalformedString,
            message: format!(
                "Received string {}, but header strings are not allowed to contain \\r",
                raw_string
            ),
        });
    }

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

/// Appends a STOMP header string to the output buffer.
///
/// When escaping is enabled, replaces CR, LF, colon and backslash
/// with their STOMP 1.2 escape sequences.
///
/// Otherwise, writes the UTF-8 bytes unchanged. The caller must
/// ensure the string contains no prohibited unescaped characters.
fn encode_header_string(s: &str, buf: &mut BytesMut, encode_escapes: bool) -> Result<()> {
    if encode_escapes {
        for b in s.as_bytes() {
            match *b {
                b'\r' => {
                    buf.extend_from_slice(b"\\r");
                }
                b'\n' => {
                    buf.extend_from_slice(b"\\n");
                }
                b':' => {
                    buf.extend_from_slice(b"\\c");
                }
                b'\\' => {
                    buf.extend_from_slice(b"\\\\");
                }
                _ => buf.put_u8(*b),
            }
        }
        Ok(())
    } else {
        if b":\n\0".iter().any(|c| buf.contains(c)) {
            return Err(FrameError {
                kind: FrameErrorKind::MalformedString,
                message: format!(
                    "Provided header string {} is not escaped and contains invalid characters",
                    String::from_utf8(buf.to_vec())?
                ),
            });
        }
        buf.extend_from_slice(s.as_bytes());
        Ok(())
    }
}

/// Attempts to parse a STOMP command line.
///
/// Advances the cursor past the LF or CRLF terminator on success.
/// Returns `Ok(None)` without advancing if no complete line exists.
///
/// Returns an error for invalid UTF-8 or an unrecognised command.
fn try_parse_command(buf: &mut &[u8]) -> Result<Option<Command>> {
    let command_bytes = match take_line(buf)? {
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
            if value > MAX_BODY_SIZE {
                return Err(FrameError {
                    kind: FrameErrorKind::LimitExceeded,
                    message: format!(
                        "Declared content-length of {} exceeds size limit of {}",
                        value, MAX_BODY_SIZE
                    ),
                });
            }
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
        "" => Err(FrameError {
            kind: FrameErrorKind::MalformedHeader,
            message: "Header must not have empty key".to_string(),
        }),
        _ => Ok(Header::Custom(
            key,
            decode_header_string(value_bytes, decode_escapes)?,
        )),
    }
}

/// Attempts to determine the length of a complete STOMP frame body.
///
/// If `content_length` is provided, validates that exactly that many
/// body bytes are followed immediately by a null terminator.
/// Embedded null bytes are permitted within a length-delimited body.
///
/// Otherwise, the first null byte marks the end of the body.
///
/// Enforces the configured body-size limit.
///
/// Returns `Ok(Some(length))` for a complete, valid body, advancing
/// the speculative cursor past the body and terminating null.
///
/// Returns `Ok(None)` if more bytes are needed, or an error for
/// invalid termination or an exceeded size limit.
///
/// Does not copy or take ownership of the body bytes.
fn try_parse_body(buf: &mut &[u8], content_length: Option<usize>) -> Result<Option<usize>> {
    if let Some(n) = content_length {
        // Need both the body and its terminating NULL.
        if buf.len() <= n {
            return Ok(None);
        }

        buf.advance(n);
        check_and_skip_byte(buf, b'\0')?;

        return Ok(Some(n));
    }

    let body_at_size_limit = buf.len() > MAX_BODY_SIZE;

    if let Some(n) = buf.iter().take(MAX_BODY_SIZE + 1).position(|&b| b == b'\0') {
        buf.advance(n + 1);
        Ok(Some(n))
    } else if body_at_size_limit {
        Err(FrameError {
            kind: FrameErrorKind::LimitExceeded,
            message: format!("Size of frame body exceeds size limit of {}", MAX_BODY_SIZE),
        })
    } else {
        Ok(None)
    }
}
// ============================================================================

#[cfg(test)]
mod tests;

#[cfg(test)]
mod encode_tests;
