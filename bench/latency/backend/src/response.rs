//! The fixed responses, built once at startup.
//!
//! Every response the backend can send is serialized ahead of time, head and
//! body in one contiguous buffer, so answering a request costs no allocation
//! and no formatting: the server only writes a borrowed slice.

use std::sync::OnceLock;

use crate::http::{Method, Reject, Request};

/// The endpoint paths and their body sizes (bench/latency/PLAN.md §3).
pub const ENDPOINTS: [(&str, usize); 4] = [
    ("/0b", 0),
    ("/1kib", 1024),
    ("/100kib", 100 * 1024),
    ("/1mib", 1024 * 1024),
];

/// The value of the `Server` header on every response.
pub const SERVER: &str = "latency-backend";

/// The value of the `Content-Type` header on every response.
pub const CONTENT_TYPE: &str = "application/octet-stream";

/// A serialized response: the head followed by the body.
#[derive(Debug)]
pub struct Response {
    bytes: Box<[u8]>,
    head_len: usize,
}

impl Response {
    /// Serializes a response with the fixed header set: `Server`,
    /// `Content-Type`, `Content-Length`, `extra` (complete header lines, may
    /// be empty) and `Connection`.
    fn new(status: &str, extra: &str, body_len: usize, keep_alive: bool) -> Self {
        debug_assert!(extra.is_empty() || extra.ends_with("\r\n"));
        let connection = if keep_alive { "keep-alive" } else { "close" };
        let mut bytes = format!(
            "HTTP/1.1 {status}\r\n\
             Server: {SERVER}\r\n\
             Content-Type: {CONTENT_TYPE}\r\n\
             Content-Length: {body_len}\r\n\
             {extra}\
             Connection: {connection}\r\n\
             \r\n"
        )
        .into_bytes();
        let head_len = bytes.len();
        bytes.reserve_exact(body_len);
        bytes.extend((0..body_len).map(|i| b'a' + (i % 26) as u8));
        debug_assert_eq!(bytes.len(), head_len + body_len);
        debug_assert!(bytes[..head_len].ends_with(b"\r\n\r\n"));
        Self {
            bytes: bytes.into_boxed_slice(),
            head_len,
        }
    }

    /// The head and the body: the answer to a GET.
    pub fn full(&self) -> &[u8] {
        &self.bytes
    }

    /// The head alone: the answer to a HEAD.
    pub fn head(&self) -> &[u8] {
        &self.bytes[..self.head_len]
    }
}

/// A response with its keep-alive and close variants.
#[derive(Debug)]
struct Variants {
    keep_alive: Response,
    close: Response,
}

impl Variants {
    fn new(status: &str, extra: &str, body_len: usize) -> Self {
        Self {
            keep_alive: Response::new(status, extra, body_len, true),
            close: Response::new(status, extra, body_len, false),
        }
    }

    fn get(&self, keep_alive: bool) -> &Response {
        if keep_alive {
            &self.keep_alive
        } else {
            &self.close
        }
    }
}

/// Every response the backend sends.
#[derive(Debug)]
pub struct Responses {
    /// One per entry of [`ENDPOINTS`], in the same order.
    endpoints: Vec<Variants>,
    not_found: Variants,
    method_not_allowed: Variants,
    bad_request: Response,
    head_too_large: Response,
    not_implemented: Response,
    version_not_supported: Response,
}

impl Responses {
    fn new() -> Self {
        let error = |status| Response::new(status, "", 0, false);
        Self {
            endpoints: ENDPOINTS
                .iter()
                .map(|&(_, body_len)| Variants::new("200 OK", "", body_len))
                .collect(),
            not_found: Variants::new("404 Not Found", "", 0),
            method_not_allowed: Variants::new("405 Method Not Allowed", "Allow: GET, HEAD\r\n", 0),
            bad_request: error("400 Bad Request"),
            head_too_large: error("431 Request Header Fields Too Large"),
            not_implemented: error("501 Not Implemented"),
            version_not_supported: error("505 HTTP Version Not Supported"),
        }
    }

    /// The bytes that answer `req`. The connection stays open after them
    /// exactly when `req.keep_alive` is set, and the response says so.
    pub fn answer(&self, req: &Request<'_>) -> &[u8] {
        let variants = match req.method {
            Method::Other => &self.method_not_allowed,
            Method::Get | Method::Head => {
                let path = req.target.split(|&b| b == b'?').next().unwrap_or_default();
                ENDPOINTS
                    .iter()
                    .position(|(endpoint, _)| endpoint.as_bytes() == path)
                    .map_or(&self.not_found, |at| &self.endpoints[at])
            }
        };
        let response = variants.get(req.keep_alive);
        if req.method == Method::Head {
            response.head()
        } else {
            response.full()
        }
    }

    /// The bytes that answer a rejected request head. They carry
    /// `Connection: close`, and the connection is closed after them.
    pub fn reject(&self, reject: Reject) -> &[u8] {
        match reject {
            Reject::BadRequest => &self.bad_request,
            Reject::HeadTooLarge => &self.head_too_large,
            Reject::TransferEncoding => &self.not_implemented,
            Reject::VersionNotSupported => &self.version_not_supported,
        }
        .full()
    }
}

/// The process-wide response table, built on first use.
pub fn responses() -> &'static Responses {
    static RESPONSES: OnceLock<Responses> = OnceLock::new();
    RESPONSES.get_or_init(Responses::new)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(target: &str, keep_alive: bool) -> Request<'_> {
        Request {
            method: Method::Get,
            target: target.as_bytes(),
            keep_alive,
            head_len: 0,
            body_len: 0,
        }
    }

    fn split(bytes: &[u8]) -> (&str, &[u8]) {
        let at = bytes
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .expect("a complete head")
            + 4;
        (std::str::from_utf8(&bytes[..at]).unwrap(), &bytes[at..])
    }

    #[test]
    fn endpoints_have_the_fixed_head_and_body_size() {
        for (path, body_len) in ENDPOINTS {
            for keep_alive in [true, false] {
                let (head, body) = split(responses().answer(&get(path, keep_alive)));
                let connection = if keep_alive { "keep-alive" } else { "close" };
                assert_eq!(
                    head,
                    format!(
                        "HTTP/1.1 200 OK\r\nServer: latency-backend\r\n\
                         Content-Type: application/octet-stream\r\n\
                         Content-Length: {body_len}\r\nConnection: {connection}\r\n\r\n"
                    )
                );
                assert_eq!(body.len(), body_len, "{path}");
                assert!(body.iter().all(u8::is_ascii_lowercase));
            }
        }
    }

    #[test]
    fn query_string_is_ignored() {
        assert_eq!(
            responses().answer(&get("/1kib?x=1", true)),
            responses().answer(&get("/1kib", true))
        );
    }

    #[test]
    fn unknown_paths_are_not_found() {
        for target in ["/", "/1KIB", "/1kib/", "/0b0", "*", "http://h/0b"] {
            let (head, body) = split(responses().answer(&get(target, true)));
            assert!(head.starts_with("HTTP/1.1 404 Not Found\r\n"), "{target}");
            assert!(head.contains("\r\nContent-Length: 0\r\n"));
            assert!(head.ends_with("\r\nConnection: keep-alive\r\n\r\n"));
            assert!(body.is_empty());
        }
    }

    #[test]
    fn head_requests_get_the_head_only() {
        for (path, body_len) in ENDPOINTS {
            let mut req = get(path, true);
            req.method = Method::Head;
            let bytes = responses().answer(&req);
            let (head, body) = split(bytes);
            assert!(head.contains(&format!("\r\nContent-Length: {body_len}\r\n")));
            assert!(body.is_empty());
            assert!(responses().answer(&get(path, true)).starts_with(bytes));
        }
    }

    #[test]
    fn other_methods_are_not_allowed() {
        let mut req = get("/0b", false);
        req.method = Method::Other;
        let (head, body) = split(responses().answer(&req));
        assert!(head.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
        assert!(head.contains("\r\nAllow: GET, HEAD\r\n"));
        assert!(head.ends_with("\r\nConnection: close\r\n\r\n"));
        assert!(body.is_empty());
    }

    #[test]
    fn rejections_close_the_connection() {
        for (reject, status) in [
            (Reject::BadRequest, "400 Bad Request"),
            (Reject::HeadTooLarge, "431 Request Header Fields Too Large"),
            (Reject::TransferEncoding, "501 Not Implemented"),
            (
                Reject::VersionNotSupported,
                "505 HTTP Version Not Supported",
            ),
        ] {
            let (head, body) = split(responses().reject(reject));
            assert!(head.starts_with(&format!("HTTP/1.1 {status}\r\n")));
            assert!(head.contains("\r\nContent-Length: 0\r\n"));
            assert!(head.ends_with("\r\nConnection: close\r\n\r\n"));
            assert!(body.is_empty());
        }
    }
}
