//! A minimal, strict HTTP/1.x request-head parser.
//!
//! It reads only what the backend needs to answer: the method, the request
//! target, whether the connection stays open, and how many body bytes follow
//! the head so they can be skipped. Anything it cannot frame safely is
//! rejected, and the server answers a rejection by closing the connection.

/// The largest request head accepted, request line and headers included.
/// Larger heads are answered with 431 and the connection is closed.
pub const MAX_HEAD_LEN: usize = 8 * 1024;

const HEAD_END: &[u8] = b"\r\n\r\n";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Head,
    /// Any other syntactically valid method, answered with 405.
    Other,
}

/// A complete request head, borrowed from the connection's input buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Request<'a> {
    pub method: Method,
    /// The request target as sent, query string included.
    pub target: &'a [u8],
    /// Whether the connection stays open after the response.
    pub keep_alive: bool,
    /// Bytes of input the head occupies, final empty line included.
    pub head_len: usize,
    /// Body bytes that follow the head, from `Content-Length` (0 without it).
    pub body_len: u64,
}

/// Why a request head was refused. Each maps to an error response sent with
/// `Connection: close`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    /// Malformed request line or header, or an unusable `Content-Length` (400).
    BadRequest,
    /// The head is longer than [`MAX_HEAD_LEN`] (431).
    HeadTooLarge,
    /// An `HTTP/` version other than 1.0 or 1.1 (505).
    VersionNotSupported,
    /// A `Transfer-Encoding` header: the backend does not decode chunked
    /// bodies, so it cannot find where the next request starts (501).
    TransferEncoding,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Parsed<'a> {
    /// The head is not complete yet: read more input.
    Partial,
    Request(Request<'a>),
    Reject(Reject),
}

/// Parses the request head at the start of `buf`.
pub fn parse(buf: &[u8]) -> Parsed<'_> {
    let Some(end) = buf.windows(HEAD_END.len()).position(|w| w == HEAD_END) else {
        return if buf.len() >= MAX_HEAD_LEN {
            Parsed::Reject(Reject::HeadTooLarge)
        } else {
            Parsed::Partial
        };
    };
    let head_len = end + HEAD_END.len();
    if head_len > MAX_HEAD_LEN {
        return Parsed::Reject(Reject::HeadTooLarge);
    }
    let parsed = match parse_head(&buf[..end]) {
        Ok(head) => Parsed::Request(Request {
            method: head.method,
            target: head.target,
            keep_alive: head.keep_alive,
            head_len,
            body_len: head.body_len,
        }),
        Err(reject) => Parsed::Reject(reject),
    };
    if let Parsed::Request(req) = parsed {
        debug_assert!(req.head_len <= buf.len() && req.head_len <= MAX_HEAD_LEN);
        debug_assert!(!req.target.is_empty(), "an empty target must be rejected");
        debug_assert!(buf[..req.head_len].ends_with(HEAD_END));
    }
    parsed
}

struct Head<'a> {
    method: Method,
    target: &'a [u8],
    keep_alive: bool,
    body_len: u64,
}

/// Parses a head whose final empty line has been cut off: `head` is the
/// request line and the header lines, separated by CRLF.
fn parse_head(head: &[u8]) -> Result<Head<'_>, Reject> {
    debug_assert!(
        !head.windows(HEAD_END.len()).any(|w| w == HEAD_END),
        "the caller cuts the head at its first empty line"
    );
    let mut lines = split_crlf(head);
    let request_line = lines.next().ok_or(Reject::BadRequest)?;
    let (method, target, http11) = parse_request_line(request_line)?;

    let mut close = false;
    let mut keep_alive_token = false;
    let mut content_length: Option<u64> = None;
    let mut transfer_encoding = false;
    for line in lines {
        let (name, value) = parse_header(line)?;
        if name.eq_ignore_ascii_case(b"connection") {
            for option in value.split(|&b| b == b',').map(trim_ows) {
                close |= option.eq_ignore_ascii_case(b"close");
                keep_alive_token |= option.eq_ignore_ascii_case(b"keep-alive");
            }
        } else if name.eq_ignore_ascii_case(b"content-length") {
            let len = parse_content_length(value)?;
            if content_length.is_some_and(|seen| seen != len) {
                return Err(Reject::BadRequest);
            }
            content_length = Some(len);
        } else if name.eq_ignore_ascii_case(b"transfer-encoding") {
            transfer_encoding = true;
        }
    }
    if transfer_encoding {
        return Err(Reject::TransferEncoding);
    }
    let keep_alive = !close && (http11 || keep_alive_token);
    debug_assert!(!(close && keep_alive), "Connection: close always wins");
    Ok(Head {
        method,
        target,
        keep_alive,
        body_len: content_length.unwrap_or(0),
    })
}

/// Splits on CRLF. A bare CR or LF inside a line is left in it, and the
/// line checks below reject it.
fn split_crlf(head: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut rest = Some(head);
    std::iter::from_fn(move || {
        let current = rest?;
        match current.windows(2).position(|w| w == b"\r\n") {
            Some(at) => {
                rest = Some(&current[at + 2..]);
                Some(&current[..at])
            }
            None => {
                rest = None;
                Some(current)
            }
        }
    })
}

/// `method SP request-target SP HTTP-version`, with exactly one space
/// between the parts. Returns whether the version is HTTP/1.1.
fn parse_request_line(line: &[u8]) -> Result<(Method, &[u8], bool), Reject> {
    let mut parts = line.split(|&b| b == b' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(Reject::BadRequest);
    };
    if method.is_empty() || !method.iter().copied().all(is_tchar) {
        return Err(Reject::BadRequest);
    }
    if target.is_empty() || target.iter().any(|&b| b.is_ascii_control()) {
        return Err(Reject::BadRequest);
    }
    let http11 = match version {
        b"HTTP/1.1" => true,
        b"HTTP/1.0" => false,
        v if v.starts_with(b"HTTP/") => return Err(Reject::VersionNotSupported),
        _ => return Err(Reject::BadRequest),
    };
    let method = match method {
        b"GET" => Method::Get,
        b"HEAD" => Method::Head,
        _ => Method::Other,
    };
    Ok((method, target, http11))
}

/// `field-name ":" OWS field-value OWS`. Obsolete line folding (a line that
/// starts with whitespace) and whitespace before the colon are rejected.
fn parse_header(line: &[u8]) -> Result<(&[u8], &[u8]), Reject> {
    let colon = line
        .iter()
        .position(|&b| b == b':')
        .ok_or(Reject::BadRequest)?;
    let (name, value) = (&line[..colon], &line[colon + 1..]);
    if name.is_empty() || !name.iter().copied().all(is_tchar) {
        return Err(Reject::BadRequest);
    }
    let value = trim_ows(value);
    if value.iter().any(|&b| b.is_ascii_control() && b != b'\t') {
        return Err(Reject::BadRequest);
    }
    Ok((name, value))
}

/// `1*DIGIT`, without overflowing.
fn parse_content_length(value: &[u8]) -> Result<u64, Reject> {
    if value.is_empty() {
        return Err(Reject::BadRequest);
    }
    value.iter().try_fold(0u64, |len, &b| {
        if !b.is_ascii_digit() {
            return Err(Reject::BadRequest);
        }
        len.checked_mul(10)
            .and_then(|len| len.checked_add(u64::from(b - b'0')))
            .ok_or(Reject::BadRequest)
    })
}

fn trim_ows(value: &[u8]) -> &[u8] {
    let is_ows = |b: &u8| *b == b' ' || *b == b'\t';
    let start = value.iter().position(|b| !is_ows(b)).unwrap_or(value.len());
    let end = value
        .iter()
        .rposition(|b| !is_ows(b))
        .map_or(start, |at| at + 1);
    &value[start..end]
}

/// RFC 9110 §5.6.2 `tchar`.
fn is_tchar(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(buf: &[u8]) -> Request<'_> {
        match parse(buf) {
            Parsed::Request(req) => req,
            other => panic!("expected a request, got {other:?}"),
        }
    }

    fn reject(buf: &[u8]) -> Reject {
        match parse(buf) {
            Parsed::Reject(reject) => reject,
            other => panic!("expected a rejection, got {other:?}"),
        }
    }

    #[test]
    fn simple_get() {
        let buf = b"GET /1kib HTTP/1.1\r\nHost: x\r\n\r\n";
        assert_eq!(
            request(buf),
            Request {
                method: Method::Get,
                target: b"/1kib",
                keep_alive: true,
                head_len: buf.len(),
                body_len: 0,
            }
        );
    }

    #[test]
    fn head_without_headers() {
        let req = request(b"HEAD / HTTP/1.1\r\n\r\n");
        assert_eq!(req.method, Method::Head);
        assert_eq!(req.target, b"/");
    }

    #[test]
    fn other_method() {
        assert_eq!(request(b"POST / HTTP/1.1\r\n\r\n").method, Method::Other);
        assert_eq!(request(b"get / HTTP/1.1\r\n\r\n").method, Method::Other);
    }

    #[test]
    fn partial_head_waits_for_more() {
        let full = b"GET / HTTP/1.1\r\nHost: x\r\n\r\n";
        for cut in 0..full.len() {
            assert_eq!(parse(&full[..cut]), Parsed::Partial, "cut at {cut}");
        }
    }

    #[test]
    fn pipelined_requests_parse_one_at_a_time() {
        let buf = b"GET /0b HTTP/1.1\r\n\r\nGET /1mib HTTP/1.1\r\n\r\n";
        let first = request(buf);
        assert_eq!(first.target, b"/0b");
        let second = request(&buf[first.head_len..]);
        assert_eq!(second.target, b"/1mib");
        assert_eq!(first.head_len + second.head_len, buf.len());
    }

    #[test]
    fn keep_alive_rules() {
        let cases: &[(&[u8], bool)] = &[
            (b"GET / HTTP/1.1\r\n\r\n", true),
            (b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n", false),
            (
                b"GET / HTTP/1.1\r\nconnection:  Keep-Alive, CLOSE \r\n\r\n",
                false,
            ),
            (b"GET / HTTP/1.0\r\n\r\n", false),
            (b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n", true),
            (b"GET / HTTP/1.0\r\nConnection: te,keep-alive\r\n\r\n", true),
            (b"GET / HTTP/1.1\r\nConnection: upgrade\r\n\r\n", true),
        ];
        for (buf, keep_alive) in cases {
            assert_eq!(
                request(buf).keep_alive,
                *keep_alive,
                "{}",
                String::from_utf8_lossy(buf)
            );
        }
    }

    #[test]
    fn content_length() {
        let req = request(b"POST / HTTP/1.1\r\nContent-Length: 42\r\n\r\n");
        assert_eq!(req.body_len, 42);
        let req = request(b"POST / HTTP/1.1\r\nContent-Length: 7\r\ncontent-length: 7\r\n\r\n");
        assert_eq!(req.body_len, 7, "repeated identical values are accepted");
        let req = request(b"POST / HTTP/1.1\r\nContent-Length: 18446744073709551615\r\n\r\n");
        assert_eq!(req.body_len, u64::MAX);
    }

    #[test]
    fn unusable_content_length_is_rejected() {
        for value in ["", "-1", "+1", "1 2", "0x10", "1,1", "18446744073709551616"] {
            let buf = format!("POST / HTTP/1.1\r\nContent-Length: {value}\r\n\r\n");
            assert_eq!(reject(buf.as_bytes()), Reject::BadRequest, "{value:?}");
        }
        assert_eq!(
            reject(b"POST / HTTP/1.1\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n"),
            Reject::BadRequest
        );
    }

    #[test]
    fn transfer_encoding_is_rejected() {
        assert_eq!(
            reject(b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"),
            Reject::TransferEncoding
        );
        assert_eq!(
            reject(b"POST / HTTP/1.1\r\nContent-Length: 3\r\ntransfer-encoding: chunked\r\n\r\n"),
            Reject::TransferEncoding
        );
    }

    #[test]
    fn malformed_heads_are_rejected() {
        let cases: &[&[u8]] = &[
            b"\r\n\r\n",
            b"GET\r\n\r\n",
            b"GET /\r\n\r\n",
            b"GET  / HTTP/1.1\r\n\r\n",
            b"GET / HTTP/1.1 \r\n\r\n",
            b"GET / HTTP/1.1 extra\r\n\r\n",
            b"G(T / HTTP/1.1\r\n\r\n",
            b"GET /\x01 HTTP/1.1\r\n\r\n",
            b"GET / FTP/1.1\r\n\r\n",
            b"GET / HTTP/1.1\r\nno-colon\r\n\r\n",
            b"GET / HTTP/1.1\r\n: empty-name\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost : x\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: x\r\n folded\r\n\r\n",
            b"GET / HTTP/1.1\r\nHost: a\rb\r\n\r\n",
            b"GET / HTTP/1.1\nHost: x\r\n\r\n",
        ];
        for buf in cases {
            assert_eq!(
                reject(buf),
                Reject::BadRequest,
                "{}",
                String::from_utf8_lossy(buf)
            );
        }
    }

    #[test]
    fn other_http_versions() {
        assert_eq!(
            reject(b"GET / HTTP/2.0\r\n\r\n"),
            Reject::VersionNotSupported
        );
        assert_eq!(
            reject(b"GET / HTTP/0.9\r\n\r\n"),
            Reject::VersionNotSupported
        );
    }

    #[test]
    fn head_size_limit() {
        let header = |len: usize| {
            let mut buf = b"GET / HTTP/1.1\r\nX: ".to_vec();
            buf.resize(len - 4, b'a');
            buf.extend_from_slice(b"\r\n\r\n");
            buf
        };
        let largest = header(MAX_HEAD_LEN);
        assert_eq!(request(&largest).head_len, MAX_HEAD_LEN);
        assert_eq!(reject(&header(MAX_HEAD_LEN + 1)), Reject::HeadTooLarge);

        let unterminated = vec![b'a'; MAX_HEAD_LEN];
        assert_eq!(reject(&unterminated), Reject::HeadTooLarge);
        assert_eq!(parse(&unterminated[..MAX_HEAD_LEN - 1]), Parsed::Partial);
    }

    #[test]
    fn ows_trimming() {
        assert_eq!(trim_ows(b" \t a b \t"), b"a b");
        assert_eq!(trim_ows(b" \t "), b"");
        assert_eq!(trim_ows(b""), b"");
    }
}
