//! `CONNECT` tunnel through an HTTP proxy (RFC 9110 §9.3.6).

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::TransportError;
use crate::util::HttpProxy;

/// Longest proxy response header block accepted before the tunnel is up.
const MAX_RESPONSE_HEAD: usize = 8 * 1024;

/// Asks `proxy` (already connected on `stream`) for a tunnel to `host:port`. On success the
/// stream carries the broker connection from the next byte on.
pub(crate) async fn tunnel<S>(stream: &mut S, proxy: &HttpProxy, host: &str, port: u16) -> Result<(), TransportError>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let authority = if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    };
    // Every copy of the credentials is wiped when dropped, as `Password` promises.
    let mut request = zeroize::Zeroizing::new(format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n"));
    if let Some((user, password)) = proxy.credentials() {
        let user_pass = zeroize::Zeroizing::new([user.as_bytes(), b":", password.expose()].concat());
        let token = zeroize::Zeroizing::new(base64(&user_pass));
        const HEADER: &str = "Proxy-Authorization: Basic ";
        // Room for the rest at once: a buffer that grew past the token would leave a copy
        // behind, unwiped.
        request.reserve(HEADER.len() + token.len() + 4);
        request.push_str(HEADER);
        request.push_str(&token);
        request.push_str("\r\n");
    }
    request.push_str("\r\n");
    stream.write_all(request.as_bytes()).await.map_err(proxy_io)?;
    stream.flush().await.map_err(proxy_io)?;

    // Interim 1xx responses may come first (RFC 9110 §15.2); the final one decides.
    let (status, head) = loop {
        let head = read_response_head(stream).await?;
        let status = status_of(&head)?;
        if !(100..200).contains(&status) || status == 101 {
            break (status, head);
        }
    };
    let status_line = head.lines().next().unwrap_or_default();
    if (200..300).contains(&status) {
        Ok(())
    } else {
        Err(TransportError::ProxyRefused {
            status,
            status_line: crate::util::printable(status_line, STATUS_LINE_MAX),
        })
    }
}

/// The status code of a response head.
fn status_of(head: &str) -> Result<u16, TransportError> {
    let status_line = head.lines().next().unwrap_or_default();
    status_line
        .split_whitespace()
        .nth(1)
        .and_then(|code| code.parse::<u16>().ok())
        .filter(|_| status_line.starts_with("HTTP/1."))
        .ok_or_else(|| {
            TransportError::Connection(
                format!(
                    "HTTP proxy sent no HTTP status: \"{}\"",
                    crate::util::printable(status_line, STATUS_LINE_MAX)
                )
                .into(),
            )
        })
}

/// The longest part of a proxy's status line that goes into an error.
const STATUS_LINE_MAX: usize = 120;

/// Reads up to the blank line ending the response head, one byte at a time so nothing past
/// it (the start of the tunnelled stream) is consumed.
async fn read_response_head<S: AsyncRead + Unpin>(stream: &mut S) -> Result<String, TransportError> {
    let mut head = Vec::with_capacity(128);
    while !head.ends_with(b"\r\n\r\n") {
        if head.len() >= MAX_RESPONSE_HEAD {
            return Err(TransportError::Connection("HTTP proxy response head too large".into()));
        }
        let byte = stream.read_u8().await.map_err(proxy_io)?;
        head.push(byte);
    }
    Ok(String::from_utf8_lossy(&head).into_owned())
}

fn proxy_io(error: std::io::Error) -> TransportError {
    TransportError::Connection(crate::error::ErrorDetail::new(
        Some(error.kind()),
        format!("HTTP proxy: {error}"),
    ))
}

/// Standard base64 with padding (RFC 4648 §4), for the Basic credentials.
fn base64(input: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let bytes = [chunk[0], *chunk.get(1).unwrap_or(&0), *chunk.get(2).unwrap_or(&0)];
        let group = u32::from(bytes[0]) << 16 | u32::from(bytes[1]) << 8 | u32::from(bytes[2]);
        for (index, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            if index <= chunk.len() {
                out.push(char::from(ALPHABET[(group >> shift & 0x3F) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

    use super::*;

    #[test]
    fn base64_matches_rfc_4648_vectors() {
        for (input, expected) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foobar", "Zm9vYmFy"),
            ("Aladdin:open sesame", "QWxhZGRpbjpvcGVuIHNlc2FtZQ=="),
        ] {
            assert_eq!(base64(input.as_bytes()), expected, "{input:?}");
        }
    }

    async fn run_proxy(response: &'static [u8], proxy: HttpProxy) -> (Result<(), TransportError>, String, Vec<u8>) {
        // Room for a whole oversized head, so a client that stops reading early cannot stall the proxy side.
        let (mut client, mut server) = duplex(16 * 1024);
        let server_side = tokio::spawn(async move {
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(server.read_u8().await.expect("request byte"));
            }
            server.write_all(response).await.expect("response");
            let mut rest = vec![0; 3];
            server.read_exact(&mut rest).await.expect("tunnelled bytes");
            (String::from_utf8(request).expect("utf8"), rest)
        });
        let result = tunnel(&mut client, &proxy, "fd00::7", 8883).await;
        if result.is_ok() {
            client.write_all(b"MQT").await.expect("tunnel write");
        } else {
            client.write_all(b"---").await.expect("write");
        }
        let (request, rest) = server_side.await.expect("server");
        (result, request, rest)
    }

    #[tokio::test]
    async fn tunnel_sends_connect_with_credentials_and_leaves_the_stream_untouched() {
        let proxy = HttpProxy::new("proxy", 3128).basic_auth("Aladdin", "open sesame");
        let (result, request, rest) = run_proxy(b"HTTP/1.1 200 Connection established\r\n\r\n", proxy).await;
        result.expect("tunnel up");
        assert_eq!(
            request,
            "CONNECT [fd00::7]:8883 HTTP/1.1\r\nHost: [fd00::7]:8883\r\n\
             Proxy-Authorization: Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==\r\n\r\n"
        );
        assert_eq!(rest, b"MQT", "bytes after the handshake reach the broker side");
    }

    /// Interim 1xx responses before the final one are skipped (RFC 9110 §15.2).
    #[tokio::test]
    async fn interim_responses_before_the_tunnel_are_skipped() {
        let response = b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 102 Processing\r\n\r\nHTTP/1.1 200 OK\r\n\r\n";
        let (result, _, rest) = run_proxy(response, HttpProxy::new("proxy", 3128)).await;
        result.expect("tunnel up");
        assert_eq!(rest, b"MQT");
    }

    /// A response head of up to 8 KiB is read (long `Via` or cookie headers); one byte more is refused.
    #[tokio::test]
    async fn response_head_limit_is_inclusive() {
        fn head_of(len: usize) -> &'static [u8] {
            let head = format!("HTTP/1.1 200 OK\r\nX-Pad: {}\r\n\r\n", "a".repeat(len - 28));
            assert_eq!(head.len(), len);
            Box::leak(head.into_bytes().into_boxed_slice())
        }
        let (result, _, rest) = run_proxy(head_of(8 * 1024), HttpProxy::new("proxy", 3128)).await;
        result.expect("a head of exactly the limit");
        assert_eq!(rest, b"MQT");
        let (result, _, _) = run_proxy(head_of(8 * 1024 + 1), HttpProxy::new("proxy", 3128)).await;
        let error = result.expect_err("one byte over the limit").to_string();
        assert!(error.contains("too large"), "{error}");
    }

    #[tokio::test]
    async fn refused_tunnel_reports_the_proxy_status() {
        let (result, request, _) = run_proxy(
            b"HTTP/1.1 407 Proxy Authentication Required\r\nProxy-Authenticate: Basic\r\n\r\n",
            HttpProxy::new("proxy", 3128),
        )
        .await;
        let error = result.expect_err("refused");
        assert_eq!(
            error,
            TransportError::ProxyRefused {
                status: 407,
                status_line: "HTTP/1.1 407 Proxy Authentication Required".into(),
            }
        );
        assert_eq!(
            error.to_string(),
            "HTTP proxy refused the tunnel: HTTP/1.1 407 Proxy Authentication Required"
        );
        assert!(!request.contains("Proxy-Authorization"), "no credentials configured");
    }

    /// Every answer outside 2xx refuses the tunnel with its status; one without a status is a
    /// plain connection failure.
    #[rstest::rstest]
    #[case(b"HTTP/1.1 403 Forbidden\r\n\r\n", Some(403))]
    #[case(b"HTTP/1.1 407\r\n\r\n", Some(407))]
    #[case(b"HTTP/1.0 502 Bad Gateway\r\n\r\n", Some(502))]
    #[case(b"HTTP/1.1 300 Multiple Choices\r\n\r\n", Some(300))]
    #[case(b"SSH-2.0-OpenSSH\r\n\r\n", None)]
    #[case(b"HTTP/1.1 abc\r\n\r\n", None)]
    #[tokio::test]
    async fn a_refusal_carries_the_proxy_status(#[case] response: &'static [u8], #[case] status: Option<u16>) {
        let (result, _, _) = run_proxy(response, HttpProxy::new("proxy", 3128)).await;
        match (result.expect_err("refused"), status) {
            (TransportError::ProxyRefused { status: got, .. }, Some(status)) => assert_eq!(got, status),
            (TransportError::Connection(_), None) => {}
            (error, _) => panic!("{error:?}"),
        }
    }

    /// A proxy's status line reaches the error shortened and with control characters escaped.
    #[tokio::test]
    async fn status_line_is_made_printable() {
        let hostile = format!("HTTP/1.1 403 \u{1b}[2J{}\r\n\r\n", "x".repeat(500));
        let (result, _, _) = run_proxy(hostile.leak().as_bytes(), HttpProxy::new("proxy", 3128)).await;
        let Err(TransportError::ProxyRefused { status, status_line }) = result else {
            panic!("refused: {result:?}");
        };
        assert_eq!(status, 403);
        assert!(!status_line.contains('\u{1b}'), "{status_line}");
        assert!(status_line.chars().count() <= 130, "{}", status_line.len());
    }
}
