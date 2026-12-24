//! Broker URL parsing (`mqtt://`, `mqtts://`, `ws://`, `wss://`, host, port, path).

use thiserror::Error;

/// Default MQTT port for unencrypted connections (`mqtt://` and bare hostnames).
const DEFAULT_MQTT_PORT: u16 = 1883;

/// Default MQTT port for TLS-encrypted connections (`ssl://`, `mqtts://`).
const DEFAULT_MQTTS_PORT: u16 = 8883;

/// Default ports for MQTT over WebSocket: the HTTP(S) ports.
const DEFAULT_WS_PORT: u16 = 80;
const DEFAULT_WSS_PORT: u16 = 443;

/// Parsed MQTT broker endpoint (host, port, TLS requirement, WebSocket path).
#[derive(Clone, PartialEq, Eq)]
pub struct BrokerUrl {
    host: String,
    port: u16,
    use_tls: bool,
    /// `Some(path)` for MQTT over WebSocket.
    websocket_path: Option<String>,
}

impl std::fmt::Debug for BrokerUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The query can carry a token (a presigned URL).
        let path = self.websocket_path.as_deref().map(|path| match path.split_once('?') {
            Some((path, _query)) => format!("{path}?<REDACTED>"),
            None => path.to_owned(),
        });
        f.debug_struct("BrokerUrl")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("use_tls", &self.use_tls)
            .field("websocket_path", &path)
            .finish()
    }
}

/// Errors returned when a broker URL cannot be parsed.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum BrokerUrlError {
    /// The URL contains a port segment that is not a valid `u16`.
    #[error("mqtt broker URL contains a non-numeric port")]
    InvalidPort,
    /// The URL resolves to an empty host (for example `mqtt://:1883`).
    #[error("mqtt broker URL host must not be empty")]
    EmptyHost,
    /// The bracketed IPv6 host is malformed (for example `mqtt://[::1` or `mqtt://[::1]x`).
    #[error("mqtt broker URL host has malformed IPv6 brackets")]
    InvalidHost,
    /// `ws://` / `wss://` URL, but the crate was built without the `websocket` feature.
    #[error("MQTT over WebSocket needs the `websocket` feature of mqtt-glide")]
    WebSocketUnsupported,
    /// A proxy URL with a scheme other than `http://` (see [`crate::HttpProxy::parse`]).
    #[error("proxy URL must start with http://")]
    UnsupportedProxyScheme,
    /// Proxy credentials that cannot be sent as given: a user name with `:`, which Basic
    /// authentication cannot tell from the separator, or one that is not UTF-8.
    #[error("proxy URL user name must be UTF-8 without ':'")]
    InvalidProxyCredentials,
    /// A `ws://` / `wss://` path with characters an HTTP request target cannot carry
    /// (whitespace, control characters, non-ASCII, `<`, `>`, a backtick before the query, `"` in
    /// it) or a `#fragment`; percent-encode them.
    #[error(
        "WebSocket path must be ASCII without spaces, control characters, '<', '>', a '`' before or a '\"' in the query, or a fragment"
    )]
    InvalidWebSocketPath,
    /// A `scheme://` other than `mqtt`, `mqtts`, `ssl`, `ws` or `wss`.
    #[error("mqtt broker URL scheme must be mqtt://, mqtts://, ssl://, ws:// or wss://")]
    UnsupportedScheme,
    // New variants go last: the discriminants of the others are part of the public API.
    /// A proxy URL with a path, query or fragment: it is `http://[user:password@]host[:port]`.
    #[error("proxy URL must be http://[user:password@]host[:port], without a path, query or fragment")]
    InvalidProxyUrl,
}

impl BrokerUrl {
    /// Parses host, port, TLS requirement and (for WebSocket) the path from a broker URL.
    ///
    /// Supported schemes (in any letter case):
    /// - `ssl://host` / `mqtts://host` — TLS (default port 8883)
    /// - `mqtt://host` — plain TCP (default port 1883)
    /// - `ws://host/path` / `wss://host/path` — MQTT over WebSocket, plain or TLS (default
    ///   ports 80 / 443, default path `/`); needs the `websocket` feature
    /// - bare hostname — plain TCP (default port 1883)
    ///
    /// An explicit port overrides the scheme default: `ssl://host:9883`.
    /// Trailing slashes on the host segment of TCP URLs are stripped.
    pub fn parse(url: &str) -> Result<Self, BrokerUrlError> {
        // Schemes are case-insensitive (RFC 3986 §3.1). Any other one is named as such: read
        // as a bare host it gave a misleading host or port error.
        let (host_port, use_tls) = match url.split_once("://") {
            None => (url, false),
            Some((scheme, rest)) => match scheme.to_ascii_lowercase().as_str() {
                "ws" => return Self::parse_websocket(rest, false),
                "wss" => return Self::parse_websocket(rest, true),
                "ssl" | "mqtts" => (rest, true),
                "mqtt" => (rest, false),
                _ => return Err(BrokerUrlError::UnsupportedScheme),
            },
        };
        let default_port = if use_tls { DEFAULT_MQTTS_PORT } else { DEFAULT_MQTT_PORT };
        let (host, port) = split_host_port(host_port.trim_end_matches('/'), default_port)?;
        Ok(Self {
            host,
            port,
            use_tls,
            websocket_path: None,
        })
    }

    fn parse_websocket(rest: &str, use_tls: bool) -> Result<Self, BrokerUrlError> {
        if !cfg!(feature = "websocket") {
            return Err(BrokerUrlError::WebSocketUnsupported);
        }
        let (host_port, path) = match rest.find('/') {
            Some(index) => rest.split_at(index),
            None => (rest, "/"),
        };
        // Checked here, not on every connect: a path the HTTP request cannot carry failed each
        // attempt after TCP (and TLS) were already up, and a fragment was dropped unsaid.
        let query_at = path.find('?').unwrap_or(path.len());
        if path.bytes().enumerate().any(|(at, byte)| match byte {
            b'#' | b'<' | b'>' => true,
            b'`' => at < query_at,
            b'"' => at > query_at,
            _ => !byte.is_ascii_graphic(),
        }) {
            return Err(BrokerUrlError::InvalidWebSocketPath);
        }
        let default_port = if use_tls { DEFAULT_WSS_PORT } else { DEFAULT_WS_PORT };
        let (host, port) = split_host_port(host_port, default_port)?;
        Ok(Self {
            host,
            port,
            use_tls,
            websocket_path: Some(path.to_owned()),
        })
    }

    /// Returns the broker hostname.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Returns the broker port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// Returns whether TLS should be used for the connection.
    pub fn use_tls(&self) -> bool {
        self.use_tls
    }

    /// HTTP path of the WebSocket endpoint for `ws://` / `wss://` URLs, `None` for TCP.
    pub fn websocket_path(&self) -> Option<&str> {
        self.websocket_path.as_deref()
    }

    /// This endpoint moved to the server named by a broker's Server Reference (§4.11).
    ///
    /// The reference's format is not specified; brokers send `host`, `host:port`, `[v6]:port`
    /// or a URL, possibly as a space-separated list. The first entry's host and port are used
    /// (port defaulting to this endpoint's); scheme, TLS and WebSocket path stay as configured,
    /// so a redirect can never downgrade the transport. `None` if the reference names no host.
    pub(crate) fn redirected(&self, reference: &str) -> Option<Self> {
        let first = reference.split_whitespace().next()?;
        let without_scheme = first.split_once("://").map_or(first, |(_, rest)| rest);
        let host_port = without_scheme
            .split_once('/')
            .map_or(without_scheme, |(host_port, _)| host_port);
        // §4.11 allows an IPv6 address without brackets; it then cannot carry a port.
        let (host, port) = if host_port.parse::<std::net::Ipv6Addr>().is_ok() {
            (host_port.to_owned(), self.port)
        } else {
            split_host_port(host_port, self.port).ok()?
        };
        Some(Self {
            host,
            port,
            use_tls: self.use_tls,
            websocket_path: self.websocket_path.clone(),
        })
    }
}

/// Splits `host[:port]` or `[v6][:port]`, falling back to `default_port`.
pub(crate) fn split_host_port(host_port: &str, default_port: u16) -> Result<(String, u16), BrokerUrlError> {
    let (host, port) = if let Some(rest) = host_port.strip_prefix('[') {
        // Bracketed IPv6 literal: `[::1]` or `[::1]:1883`. The stored host keeps the
        // bare address (no brackets) so TCP connect and TLS server-name parsing work.
        let (v6, tail) = rest.split_once(']').ok_or(BrokerUrlError::InvalidHost)?;
        let port = match tail.strip_prefix(':') {
            Some(p) => p.parse::<u16>().map_err(|_| BrokerUrlError::InvalidPort)?,
            None if tail.is_empty() => default_port,
            None => return Err(BrokerUrlError::InvalidHost),
        };
        (v6, port)
    } else if host_port.matches(':').count() > 1 {
        // A bare IPv6 address: which colon starts the port is ambiguous; it needs brackets.
        return Err(BrokerUrlError::InvalidHost);
    } else if let Some((h, p)) = host_port.rsplit_once(':') {
        let port = p.parse::<u16>().map_err(|_| BrokerUrlError::InvalidPort)?;
        (h, port)
    } else {
        (host_port, default_port)
    };
    if host.is_empty() {
        return Err(BrokerUrlError::EmptyHost);
    }
    if !is_host(host) {
        return Err(BrokerUrlError::InvalidHost);
    }
    Ok((host.to_owned(), port))
}

/// Whether `host` can be a host name or IP address (IPv6 without brackets). It goes into DNS
/// lookups, the TLS server name and an HTTP proxy's request line.
pub(crate) fn is_host(host: &str) -> bool {
    !host.is_empty()
        && !host
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || matches!(c, '@' | '/' | '\\' | '?' | '#' | '[' | ']'))
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    /// The query of a presigned WebSocket URL carries a token: it stays out of logs.
    #[cfg(feature = "websocket")]
    #[test]
    fn debug_leaves_out_the_websocket_query() {
        let url = BrokerUrl::parse("wss://host/mqtt?token=SECRET").expect("url");
        let shown = format!("{url:?}");
        assert!(shown.contains("/mqtt?<REDACTED>"), "{shown}");
        assert!(!shown.contains("SECRET"), "{shown}");
        assert_eq!(url.websocket_path(), Some("/mqtt?token=SECRET"));
    }

    /// Broker URL scheme determines TLS; port defaults to 8883 (TLS) or 1883 (plain).
    #[rstest]
    #[case::ssl_default_port("ssl://broker.example.com", "broker.example.com", 8883, true)]
    #[case::mqtts_default_port("mqtts://broker.example.com", "broker.example.com", 8883, true)]
    #[case::ssl_explicit_port("ssl://broker.example.com:9883", "broker.example.com", 9883, true)]
    #[case::mqtt_default_port("mqtt://localhost", "localhost", 1883, false)]
    #[case::mqtt_explicit_port("mqtt://localhost:11883", "localhost", 11883, false)]
    #[case::bare_hostname("localhost", "localhost", 1883, false)]
    #[case::trailing_slash("ssl://broker.example.com/", "broker.example.com", 8883, true)]
    // Bracketed IPv6 literals: the stored host drops the brackets so TCP connect / TLS
    // server-name parsing see the bare address.
    #[case::mqtt_v6_default_port("mqtt://[::1]", "::1", 1883, false)]
    #[case::mqtt_v6_explicit_port("mqtt://[::1]:11883", "::1", 11883, false)]
    #[case::mqtts_v6_default_port("mqtts://[2001:db8::1]", "2001:db8::1", 8883, true)]
    #[case::mqtts_v6_explicit_port("mqtts://[2001:db8::1]:8884", "2001:db8::1", 8884, true)]
    // Schemes are case-insensitive (RFC 3986 §3.1).
    #[case::upper_case_scheme("MQTTS://broker.example.com", "broker.example.com", 8883, true)]
    #[case::mixed_case_scheme("Mqtt://localhost:11883", "localhost", 11883, false)]
    fn parse_extracts_components(
        #[case] input: &str,
        #[case] expected_host: &str,
        #[case] expected_port: u16,
        #[case] expected_tls: bool,
    ) {
        let addr = BrokerUrl::parse(input).expect("valid broker URL");
        assert_eq!(addr.host(), expected_host, "host mismatch for {input}");
        assert_eq!(addr.port(), expected_port, "port mismatch for {input}");
        assert_eq!(addr.use_tls(), expected_tls, "tls mismatch for {input}");
    }

    /// A scheme this client does not speak is named as such, not taken for a host or port.
    #[rstest]
    #[case::tcp("tcp://broker:1883")]
    #[case::http("http://broker")]
    #[case::https("https://broker:443/mqtt")]
    fn parse_names_an_unsupported_scheme(#[case] input: &str) {
        assert_eq!(
            BrokerUrl::parse(input),
            Err(BrokerUrlError::UnsupportedScheme),
            "{input}"
        );
    }

    /// Server Reference forms seen in practice; the configured transport always stays.
    #[rstest]
    #[case::host_only("other.example.com", "other.example.com", 8883)]
    #[case::host_port("other.example.com:9883", "other.example.com", 9883)]
    #[case::ipv6("[fe80::1]:8884", "fe80::1", 8884)]
    #[case::ipv6_without_brackets("2001:db8::1", "2001:db8::1", 8883)]
    #[case::ipv6_short_without_brackets("fe80::10", "fe80::10", 8883)]
    #[case::list_takes_first("10.0.0.2:8885 10.0.0.3:8885", "10.0.0.2", 8885)]
    #[case::url_scheme_ignored("mqtt://other.example.com:1883/x", "other.example.com", 1883)]
    fn redirected_keeps_transport(#[case] reference: &str, #[case] host: &str, #[case] port: u16) {
        let base = BrokerUrl::parse("mqtts://broker.example.com").expect("valid");
        let moved = base.redirected(reference).expect("usable reference");
        assert_eq!((moved.host(), moved.port()), (host, port));
        assert!(moved.use_tls(), "a redirect never downgrades TLS");
    }

    #[test]
    fn redirected_rejects_references_without_a_host() {
        let base = BrokerUrl::parse("mqtt://broker.example.com").expect("valid");
        for reference in ["", "   ", ":1883", "[fe80::1", "fe80:::1:2", "user@host:1883"] {
            assert!(base.redirected(reference).is_none(), "{reference:?}");
        }
    }

    /// A bare IPv6 address is ambiguous in a URL, and the host never carries characters that
    /// would end up in an HTTP request line or DNS query (proxy header injection).
    #[rstest]
    #[case::bare_ipv6("mqtt://2001:db8::1")]
    #[case::bare_ipv6_with_port("mqtt://2001:db8::1:1883")]
    #[case::crlf("mqtt://a\r\nX-Injected: 1:1883")]
    #[case::space("mqtt://a b:1883")]
    #[case::userinfo("mqtt://user@broker:1883")]
    #[case::control("mqtt://bro\u{0}ker")]
    #[case::ipv6_missing_close("mqtt://[::1")]
    #[case::ipv6_trailing_garbage("mqtt://[::1]x")]
    fn parse_rejects_invalid_hosts(#[case] url: &str) {
        assert_eq!(BrokerUrl::parse(url), Err(BrokerUrlError::InvalidHost), "{url:?}");
    }

    #[test]
    fn parse_rejects_non_numeric_port() {
        assert_eq!(
            BrokerUrl::parse("ssl://broker.example.com:notaport"),
            Err(BrokerUrlError::InvalidPort)
        );
    }

    #[rstest]
    #[case::no_host("mqtt://:1883")]
    #[case::empty_ipv6_brackets("mqtt://[]:1883")]
    fn parse_rejects_empty_host(#[case] url: &str) {
        assert_eq!(BrokerUrl::parse(url), Err(BrokerUrlError::EmptyHost), "{url:?}");
    }

    #[cfg(feature = "websocket")]
    #[rstest]
    #[case::ws_default("ws://broker.example.com", "broker.example.com", 80, false, "/")]
    #[case::ws_port_path("ws://127.0.0.1:8080/mqtt", "127.0.0.1", 8080, false, "/mqtt")]
    #[case::wss_default_path("wss://broker.example.com/", "broker.example.com", 443, true, "/")]
    #[case::wss_port_deep_path("wss://[::1]:8443/a/b?x=1", "::1", 8443, true, "/a/b?x=1")]
    fn parse_websocket_urls(
        #[case] input: &str,
        #[case] host: &str,
        #[case] port: u16,
        #[case] tls: bool,
        #[case] path: &str,
    ) {
        let url = BrokerUrl::parse(input).expect("valid ws url");
        assert_eq!(
            (url.host(), url.port(), url.use_tls(), url.websocket_path()),
            (host, port, tls, Some(path))
        );
    }

    /// A path the HTTP request target cannot carry is refused when the URL is parsed.
    #[cfg(feature = "websocket")]
    #[rstest]
    #[case::space("wss://h/a b")]
    #[case::fragment("ws://h/mqtt#frag")]
    #[case::non_ascii("ws://h/m\u{e4}tt")]
    #[case::control("ws://h/a\tb")]
    #[case::angle_brackets("ws://h/<tenant>")]
    #[case::backtick("ws://h/a`b")]
    #[case::quote_in_the_query("ws://h/a?b\"c")]
    fn websocket_paths_must_fit_a_request_target(#[case] input: &str) {
        assert_eq!(BrokerUrl::parse(input), Err(BrokerUrlError::InvalidWebSocketPath));
    }

    /// Nothing the HTTP layer takes is refused, but for a fragment, which it drops unsaid.
    #[cfg(feature = "websocket")]
    #[test]
    fn websocket_paths_are_checked_like_the_http_layer_does() {
        use tokio_tungstenite::tungstenite::http::uri::PathAndQuery;

        for byte in (0..=0x7f_u8).filter(|byte| *byte != b'#') {
            for target in [format!("/a{}b", char::from(byte)), format!("/a?b{}c", char::from(byte))] {
                assert_eq!(
                    BrokerUrl::parse(&format!("ws://h{target}")).is_ok(),
                    PathAndQuery::try_from(target.as_str()).is_ok(),
                    "{target:?}"
                );
            }
        }
    }

    #[cfg(not(feature = "websocket"))]
    #[test]
    fn websocket_urls_need_the_feature() {
        assert_eq!(
            BrokerUrl::parse("ws://localhost:8080"),
            Err(BrokerUrlError::WebSocketUnsupported)
        );
    }

    #[test]
    fn tcp_urls_have_no_websocket_path() {
        assert_eq!(
            BrokerUrl::parse("mqtt://localhost").expect("url").websocket_path(),
            None
        );
    }
}
