// Copyright (c) 2026, Hopsworks AB. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
//! Feature vector reads through the RonDB REST server.
//!
//! What `hsfs.core.online_store_rest_client_engine` does with a response, done in Rust: the
//! request, the JSON, and the decision whether its rows can be read by position. A response
//! that cannot is handed back as its body, so the Python engine reads it as it always has.

use std::cell::RefCell;
use std::time::{Duration, Instant};

use chrono::{NaiveDate, NaiveDateTime};
use serde::Deserialize;
use serde_json::Value;
use ureq::config::{Config, IpFamily};
use ureq::http::Uri;
use ureq::unversioned::resolver::{DefaultResolver, ResolvedSocketAddrs, Resolver};
use ureq::unversioned::transport::{
    Buffers, ConnectionDetails, Connector, DefaultConnector, NextTimeout, Transport, time,
};

/// A feature's type as far as reading its value back matters.
#[derive(Clone, Debug, PartialEq)]
pub enum FeatureType {
    /// boolean, tinyint, smallint, int, bigint. A top-level boolean is a TINYINT online, sent as 0 or 1.
    Integer,
    /// float, double: a JSON number, which is a float even when the server writes it as an integer.
    Floating,
    Text,
    /// Sent base64 encoded.
    Binary,
    /// Sent as `YYYY-MM-DD`.
    Date,
    /// Sent as `YYYY-MM-DD HH:MM:SS`, with up to six fractional digits.
    Timestamp,
    /// A boolean inside a complex feature, which the server decodes from Avro.
    Boolean,
    List(Box<FeatureType>),
    Struct(Vec<(String, FeatureType)>),
    Map(Box<FeatureType>, Box<FeatureType>),
    /// Passed through as the JSON gives it, as a decimal is: an integral decimal stays an exact int.
    Other,
}

/// Parse a Hopsworks offline type such as `array<struct<a:int,b:string>>`.
///
/// `nested` is false for the feature itself and true inside a complex type, where the server
/// writes the value the Avro decoding gave it rather than the online column's encoding.
pub fn parse_feature_type(text: &str, nested: bool) -> FeatureType {
    let t = text.trim();
    let lower = t.to_ascii_lowercase();
    if let Some(inner) = strip_outer(t, "array") {
        return FeatureType::List(Box::new(parse_feature_type(inner, true)));
    }
    if let Some(inner) = strip_outer(t, "map") {
        let parts = split_top_level(inner);
        if parts.len() == 2 {
            return FeatureType::Map(
                Box::new(parse_feature_type(parts[0], true)),
                Box::new(parse_feature_type(parts[1], true)),
            );
        }
        return FeatureType::Other;
    }
    if let Some(inner) = strip_outer(t, "struct") {
        let mut fields = Vec::new();
        for part in split_top_level(inner) {
            match part.split_once(':') {
                Some((name, ty)) => {
                    fields.push((name.trim().to_string(), parse_feature_type(ty, true)))
                }
                None => return FeatureType::Other,
            }
        }
        return FeatureType::Struct(fields);
    }
    match lower.as_str() {
        "boolean" if nested => FeatureType::Boolean,
        "boolean" | "tinyint" | "smallint" | "int" | "integer" | "bigint" => FeatureType::Integer,
        "float" | "double" => FeatureType::Floating,
        "string" => FeatureType::Text,
        // Compared as written, as the Python engine compares them, so that a feature declared
        // `DATE` stays the string it gets there.
        _ => match text {
            "binary" => FeatureType::Binary,
            "date" => FeatureType::Date,
            "timestamp" => FeatureType::Timestamp,
            _ => FeatureType::Other,
        },
    }
}

fn strip_outer<'a>(text: &'a str, name: &str) -> Option<&'a str> {
    let open = name.len();
    if text.len() > open + 1
        && text[..open].eq_ignore_ascii_case(name)
        && text.as_bytes()[open] == b'<'
        && text.ends_with('>')
    {
        Some(&text[open + 1..text.len() - 1])
    } else {
        None
    }
}

/// Split on the commas that are not inside `<...>` or `(...)`.
fn split_top_level(text: &str) -> Vec<&str> {
    let (mut depth, mut start, mut parts) = (0i32, 0, Vec::new());
    for (i, c) in text.char_indices() {
        match c {
            '<' | '(' => depth += 1,
            '>' | ')' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(&text[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&text[start..]);
    parts
}

/// The status of one feature group read behind a row.
#[derive(Deserialize)]
pub struct ReadStatus {
    #[serde(rename = "httpStatus")]
    pub http_status: i64,
}

#[derive(Deserialize)]
pub struct BatchResponse {
    pub features: Vec<Option<Vec<Value>>>,
    #[serde(rename = "detailedStatus", default)]
    pub detailed_status: Option<Vec<Option<Vec<ReadStatus>>>>,
}

#[derive(Deserialize)]
pub struct SingleResponse {
    // Required, so that a body without it fails to parse and goes to the Python engine, which raises
    // for it; null is a missing row.
    #[serde(deserialize_with = "Option::deserialize")]
    pub features: Option<Vec<Value>>,
    #[serde(rename = "detailedStatus", default)]
    pub detailed_status: Option<Vec<ReadStatus>>,
}

/// Whether every row of a batch can be read by position, as `_is_projectable_batch` decides.
///
/// `entries` is the number of keys sent and `row_width` the number of values a full row carries,
/// one per served feature and helper. A response with another number of rows goes to the Python
/// engine, whose assembly takes one row per key and raises when there are fewer.
pub fn batch_is_projectable(
    response: &BatchResponse,
    entries: usize,
    row_width: usize,
    drop_missing: bool,
) -> bool {
    if response.features.len() != entries
        || !response
            .features
            .iter()
            .all(|row| row.as_ref().is_none_or(|r| r.len() == row_width))
    {
        return false;
    }
    if !drop_missing {
        return true;
    }
    match &response.detailed_status {
        Some(statuses) if statuses.len() == response.features.len() => statuses.iter().all(|s| {
            s.as_ref()
                .is_some_and(|s| s.iter().all(|s| s.http_status == 200))
        }),
        _ => false,
    }
}

/// Whether a single row can be read by position, as `_convert_rdrs_response_to_feature_value_row` decides.
pub fn single_is_projectable(
    response: &SingleResponse,
    row_width: usize,
    drop_missing: bool,
) -> bool {
    if response
        .features
        .as_ref()
        .is_some_and(|row| row.len() != row_width)
    {
        return false;
    }
    if !drop_missing {
        return true;
    }
    match &response.detailed_status {
        Some(statuses) => statuses.iter().all(|s| s.http_status == 200),
        // The Python engine raises for a row it was asked to check without statuses, so leave it the error.
        None => response.features.is_none(),
    }
}

/// `YYYY-MM-DD`, or `None` for any other shape and for year 0, which chrono takes and Python's
/// `date` refuses, so that the Python engine raises its `ValueError` for it.
pub fn parse_date(s: &str) -> Option<NaiveDate> {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let year = digits(&b[0..4])?;
    if year == 0 {
        return None;
    }
    NaiveDate::from_ymd_opt(year as i32, digits(&b[5..7])?, digits(&b[8..10])?)
}

/// `YYYY-MM-DD HH:MM:SS` with up to six fractional digits, or `None` for any other shape.
pub fn parse_timestamp(s: &str) -> Option<NaiveDateTime> {
    let b = s.as_bytes();
    if b.len() < 19 || b[10] != b' ' || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let micros = match &b[19..] {
        [] => 0,
        [b'.', fraction @ ..] if (1..=6).contains(&fraction.len()) => {
            digits(fraction)? * 10u32.pow(6 - fraction.len() as u32)
        }
        _ => return None,
    };
    parse_date(&s[..10])?.and_hms_micro_opt(
        digits(&b[11..13])?,
        digits(&b[14..16])?,
        digits(&b[17..19])?,
        micros,
    )
}

fn digits(b: &[u8]) -> Option<u32> {
    b.iter().try_fold(0u32, |n, c| {
        c.is_ascii_digit().then(|| n * 10 + u32::from(c - b'0'))
    })
}

/// Why a request produced no response body to read.
#[derive(Debug)]
pub enum RestError {
    /// The server answered with a status other than 200, with this body, these headers and the
    /// reason phrase of its status line.
    Status(u16, Vec<u8>, Vec<(String, String)>, Option<String>),
    /// The call ran out of time while it was connecting.
    ConnectTimeout(String),
    /// The TLS handshake failed, the server's certificate among the causes.
    Tls(String),
    Timeout(String),
    /// The response is one ureq refuses to parse and `http.client` may take, an obs-fold header line for one.
    Unparsable(String),
    Transport(String),
}

/// How long a read waits for input before it asks whether to stop.
const INTERRUPT_CHECK: Duration = Duration::from_millis(100);

/// The agent's resolver, which looks nothing up and leaves the lookup to `Connecting`.
///
/// ureq asks its resolver on every call, before it looks in its pool, whereas urllib3 looks the host
/// up only when it opens a connection.
#[derive(Debug)]
struct OnConnect;

impl Resolver for OnConnect {
    fn resolve(
        &self,
        _uri: &Uri,
        _config: &Config,
        _timeout: NextTimeout,
    ) -> Result<ResolvedSocketAddrs, ureq::Error> {
        Ok(self.empty())
    }
}

/// ureq's connector, looking the host up first and reporting any timeout while it connects as a
/// connect timeout.
///
/// ureq calls this only for a new connection, never for one it takes from its pool.
/// Under a caller's deadline ureq reports the whole-call timeout whatever it was doing; urllib3 tells
/// a connection it could not make in time from a response that did not come.
#[derive(Debug)]
struct Connecting {
    connector: DefaultConnector,
    resolver: Box<dyn Resolver>,
    interrupted: fn() -> bool,
}

impl Connecting {
    /// `details` with the host's addresses, looked up as urllib3 looks them up: for as long as the
    /// lookup takes, with the time to connect counted from its end.
    fn looked_up<'a>(
        &'a self,
        details: &ConnectionDetails<'a>,
    ) -> Result<ConnectionDetails<'a>, ureq::Error> {
        let no_limit = NextTimeout {
            after: time::Duration::NotHappening,
            ..details.timeout
        };
        Ok(ConnectionDetails {
            addrs: self
                .resolver
                .resolve(details.uri, details.config, no_limit)?,
            now: (details.current_time)(),
            resolver: &*self.resolver,
            uri: details.uri,
            config: details.config,
            request_level: details.request_level,
            timeout: details.timeout,
            current_time: details.current_time.clone(),
            run_connector: details.run_connector.clone(),
            register_shutdown: details.register_shutdown.clone(),
        })
    }
}

impl Connector<()> for Connecting {
    type Out = Box<dyn Transport>;

    fn connect(
        &self,
        details: &ConnectionDetails,
        chained: Option<()>,
    ) -> Result<Option<Self::Out>, ureq::Error> {
        let transport = self
            .connector
            .connect(&self.looked_up(details)?, chained)
            .map_err(|error| match error {
                ureq::Error::Timeout(_) => ureq::Error::Timeout(ureq::Timeout::Connect),
                other => other,
            })?;
        Ok(transport.map(|inner| {
            Box::new(Observed {
                inner,
                interrupted: self.interrupted,
            }) as Box<dyn Transport>
        }))
    }
}

thread_local! {
    // ureq sends and receives on the calling thread, and a thread makes one call at a time.
    static REASON: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// A connection that keeps the reason phrase of the status line it receives, which ureq drops,
/// and stops waiting for input when `interrupted` says so.
///
/// The phrase is the server's own, `service in maintenance` for one, which the urllib3 path reports
/// in its `RestAPIError`. It is read as `http.client` reads it: Latin-1, stripped, empty when absent.
#[derive(Debug)]
struct Observed {
    inner: Box<dyn Transport>,
    interrupted: fn() -> bool,
}

impl Transport for Observed {
    fn buffers(&mut self) -> &mut dyn Buffers {
        self.inner.buffers()
    }

    fn transmit_output(&mut self, amount: usize, timeout: NextTimeout) -> Result<(), ureq::Error> {
        self.inner.transmit_output(amount, timeout)
    }

    /// Waits in slices of `INTERRUPT_CHECK`, asking `interrupted` between them.
    ///
    /// The per-read limit is applied here, to the whole wait, since every slice is a read of its own
    /// below. A read that times out leaves the connection as it was, so the next slice goes on with it.
    fn await_input(&mut self, timeout: NextTimeout) -> Result<bool, ureq::Error> {
        let timeout = timeout.for_read();
        let deadline = (!timeout.after.is_not_happening()).then(|| Instant::now() + *timeout.after);
        let more = loop {
            let left = deadline.map(|d| d.saturating_duration_since(Instant::now()));
            let slice = NextTimeout {
                after: left
                    .map_or(INTERRUPT_CHECK, |l| l.min(INTERRUPT_CHECK))
                    .into(),
                per_read: None,
                ..timeout
            };
            match self.inner.await_input(slice) {
                Err(ureq::Error::Timeout(_)) if left.is_none_or(|l| l > INTERRUPT_CHECK) => {
                    if (self.interrupted)() {
                        return Err(ureq::Error::Io(std::io::Error::other(
                            "the read was interrupted",
                        )));
                    }
                }
                other => break other?,
            }
        };
        REASON.with_borrow_mut(|reason| {
            if reason.is_none() {
                *reason = reason_phrase(self.inner.buffers().input());
            }
        });
        Ok(more)
    }

    fn is_open(&mut self) -> bool {
        self.inner.is_open()
    }

    fn is_tls(&self) -> bool {
        self.inner.is_tls()
    }
}

/// The reason phrase of the final status line `input` starts with, once the whole line has arrived.
///
/// Interim 1xx responses before it are skipped, as `http.client` skips them; ureq may hold one and
/// the final status line in the same input.
fn reason_phrase(mut input: &[u8]) -> Option<String> {
    loop {
        if !input.starts_with(b"HTTP/") {
            return None;
        }
        let line = &input[..input.windows(2).position(|w| w == b"\r\n")?];
        let line: String = line.iter().map(|&b| b as char).collect();
        let mut parts = line.splitn(3, char::is_whitespace);
        let (_version, status) = (parts.next(), parts.next());
        if !status.is_some_and(|s| s.starts_with('1')) {
            return Some(parts.next().unwrap_or("").trim().to_string());
        }
        input = &input[input.windows(4).position(|w| w == b"\r\n\r\n")? + 4..];
    }
}

/// One RonDB REST server, with its connections kept open between calls.
pub struct Client {
    agent: ureq::Agent,
    batch_url: String,
    single_url: String,
    auth: Vec<(String, String)>,
}

impl Client {
    /// `timeout` bounds each connection attempt and each read, as the Python client's configured timeout does.
    /// `interrupted` is asked every `INTERRUPT_CHECK` while a call waits for its response, which it
    /// stops waiting for when the answer is true.
    pub fn new(
        base_url: &str,
        headers: Vec<(String, String)>,
        verify: bool,
        ca_pem: Option<&[u8]>,
        timeout: Duration,
        max_idle: usize,
        interrupted: fn() -> bool,
    ) -> Result<Self, String> {
        Self::with_connector(
            base_url,
            headers,
            verify,
            ca_pem,
            timeout,
            max_idle,
            Connecting {
                connector: DefaultConnector::new(),
                resolver: Box::new(DefaultResolver::default()),
                interrupted,
            },
        )
    }

    fn with_connector(
        base_url: &str,
        headers: Vec<(String, String)>,
        verify: bool,
        ca_pem: Option<&[u8]>,
        timeout: Duration,
        max_idle: usize,
        connecting: Connecting,
    ) -> Result<Self, String> {
        let mut tls = ureq::tls::TlsConfig::builder().disable_verification(!verify);
        if let (true, Some(pem)) = (verify, ca_pem) {
            let certs: Vec<_> = ureq::tls::parse_pem(pem)
                .filter_map(|item| match item {
                    Ok(ureq::tls::PemItem::Certificate(c)) => Some(c),
                    _ => None,
                })
                .collect();
            if certs.is_empty() {
                return Err("the CA file holds no certificate".to_string());
            }
            tls = tls.root_certs(ureq::tls::RootCerts::new_with_certs(&certs));
        }
        let config = ureq::Agent::config_builder()
            .http_status_as_error(false)
            // As the urllib3 path: a redirect is answered as it is, never followed, so the API key
            // header goes to no other host, and no proxy, which hopsworks-api decided against.
            .max_redirects(0)
            .proxy(None)
            // As urllib3: IPv4 addresses alone on a system that cannot bind an IPv6 one.
            .ip_family(if can_bind_ipv6() {
                IpFamily::Any
            } else {
                IpFamily::Ipv4Only
            })
            // As urllib3's default: a bound on each connection attempt and each read, so a large
            // batch whose reads each arrive in time succeeds however long it takes in total.
            .timeout_connect(Some(timeout))
            .timeout_per_read(Some(timeout))
            .timeout_per_write(Some(timeout))
            .max_idle_connections_per_host(max_idle.max(1))
            // ureq also caps the pool as a whole, at 10 by default.
            .max_idle_connections(max_idle.max(1))
            .tls_config(tls.build())
            .build();
        let agent = ureq::Agent::with_parts(config, connecting, OnConnect);
        let base = base_url.trim_end_matches('/');
        Ok(Client {
            agent,
            batch_url: format!("{base}/batch_feature_store"),
            single_url: format!("{base}/feature_store"),
            auth: headers,
        })
    }

    /// POST `body` and return the response body of a 200.
    ///
    /// `deadline` bounds the whole call, as a timeout passed to a read does in the Python client.
    pub fn post(
        &self,
        batch: bool,
        body: &[u8],
        deadline: Option<Duration>,
    ) -> Result<Vec<u8>, RestError> {
        let url = if batch {
            &self.batch_url
        } else {
            &self.single_url
        };
        let mut request = self
            .agent
            .post(url)
            .header("Content-Type", "application/json")
            // As urllib3 sends: a gateway in front of the server would otherwise compress the body,
            // which this does not decode.
            .header("Accept-Encoding", "identity");
        for (name, value) in &self.auth {
            request = request.header(name, value);
        }
        if let Some(d) = deadline {
            // A caller's timeout bounds the whole call instead, however long the configured one is.
            request = request
                .config()
                .timeout_global(Some(d))
                .timeout_connect(None)
                .timeout_per_read(None)
                .timeout_per_write(None)
                .build();
        }
        REASON.with_borrow_mut(|reason| *reason = None);
        let mut response = request.send(body).map_err(transport_error)?;
        let status = response.status().as_u16();
        let headers = if status == 200 {
            Vec::new()
        } else {
            // A value decoded as Latin-1, as http.client decodes it.
            response
                .headers()
                .iter()
                .map(|(name, value)| {
                    let value = value.as_bytes().iter().map(|&b| b as char).collect();
                    (name.as_str().to_string(), value)
                })
                .collect()
        };
        // A 4,000-row batch of embeddings is a few megabytes; the default cap is 10 MB.
        let body = response
            .body_mut()
            .with_config()
            .limit(1 << 30)
            .read_to_vec()
            .map_err(transport_error)?;
        if status == 200 {
            Ok(body)
        } else {
            Err(RestError::Status(
                status,
                body,
                headers,
                REASON.with_borrow_mut(Option::take),
            ))
        }
    }
}

/// Whether this system can bind an IPv6 address, as urllib3 asks to choose the addresses it connects to.
fn can_bind_ipv6() -> bool {
    std::net::UdpSocket::bind((std::net::Ipv6Addr::LOCALHOST, 0)).is_ok()
}

fn transport_error(error: ureq::Error) -> RestError {
    match error {
        ureq::Error::Timeout(t @ (ureq::Timeout::Connect | ureq::Timeout::Resolve)) => {
            RestError::ConnectTimeout(format!(
                "could not connect to the online store in time ({t})"
            ))
        }
        ureq::Error::Timeout(t) => {
            RestError::Timeout(format!("the online store call timed out ({t})"))
        }
        ureq::Error::Rustls(_) | ureq::Error::Tls(_) | ureq::Error::Pem(_) => {
            RestError::Tls(error.to_string())
        }
        ureq::Error::Protocol(_) | ureq::Error::LargeResponseHeader(..) => {
            RestError::Unparsable(error.to_string())
        }
        // rustls reports a failed handshake through the stream, as an io::Error around its own.
        ureq::Error::Io(ref io)
            if io
                .get_ref()
                .is_some_and(|inner| inner.is::<rustls::Error>()) =>
        {
            RestError::Tls(error.to_string())
        }
        other => RestError::Transport(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use super::*;

    #[test]
    fn a_failed_tls_handshake_is_a_tls_error() {
        // A plain HTTP server reached over https: the handshake reads its answer as a corrupt record.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                use std::io::{Read, Write};
                let mut request = [0u8; 1024];
                let _ = stream.read(&mut request);
                let _ = stream.write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n");
            }
        });
        let client = Client::new(
            &format!("https://127.0.0.1:{port}/0.1.0"),
            vec![],
            false,
            None,
            Duration::from_secs(5),
            1,
            || false,
        )
        .unwrap();
        let error = client.post(true, b"{}", None).unwrap_err();
        assert!(matches!(error, RestError::Tls(_)), "{error:?}");
    }

    /// A server on a local port that answers one request with `response` as it is, after `delay`.
    fn answering_after(
        delay: Duration,
        response: &'static [u8],
        timeout: Duration,
        interrupted: fn() -> bool,
    ) -> Client {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        std::thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                use std::io::{Read, Write};
                let mut request = [0u8; 4096];
                let _ = stream.read(&mut request);
                std::thread::sleep(delay);
                let _ = stream.write_all(response);
            }
        });
        Client::new(
            &format!("http://127.0.0.1:{port}/0.1.0"),
            vec![],
            false,
            None,
            timeout,
            1,
            interrupted,
        )
        .unwrap()
    }

    fn answering(response: &'static [u8]) -> Client {
        answering_after(Duration::ZERO, response, Duration::from_secs(5), || false)
    }

    const OK: &[u8] = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}";
    const OK_CLOSING: &[u8] =
        b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}";

    /// A server on a local port that answers each request with `OK` and closes a connection after
    /// `per_connection` answers, with the number of connections it has accepted.
    fn serving(per_connection: usize) -> (u16, Arc<AtomicUsize>) {
        use std::io::{BufReader, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepted = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&accepted);
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                counted.fetch_add(1, Ordering::SeqCst);
                let mut reader = BufReader::new(stream);
                for answered in 1..=per_connection {
                    if !read_request(&mut reader) {
                        break;
                    }
                    let last = answered == per_connection;
                    let response = if last { OK_CLOSING } else { OK };
                    reader.get_mut().write_all(response).unwrap();
                }
            }
        });
        (port, accepted)
    }

    /// Read one request, false when the client has closed the connection instead.
    fn read_request(reader: &mut impl std::io::BufRead) -> bool {
        let mut length = 0;
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line).unwrap_or(0) == 0 {
                return false;
            }
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).is_ok()
    }

    /// ureq's resolver, recording for each lookup whether it was given a time limit.
    #[derive(Clone, Debug, Default)]
    struct Recording {
        time_limited: Arc<Mutex<Vec<bool>>>,
    }

    impl Resolver for Recording {
        fn resolve(
            &self,
            uri: &Uri,
            config: &Config,
            timeout: NextTimeout,
        ) -> Result<ResolvedSocketAddrs, ureq::Error> {
            let limited = !timeout.after.is_not_happening();
            self.time_limited.lock().unwrap().push(limited);
            DefaultResolver::default().resolve(uri, config, timeout)
        }
    }

    #[derive(Debug)]
    struct NotFound;

    impl Resolver for NotFound {
        fn resolve(
            &self,
            _uri: &Uri,
            _config: &Config,
            _timeout: NextTimeout,
        ) -> Result<ResolvedSocketAddrs, ureq::Error> {
            Err(ureq::Error::HostNotFound)
        }
    }

    fn looking_up_with(port: u16, resolver: impl Resolver) -> Client {
        Client::with_connector(
            &format!("http://127.0.0.1:{port}/0.1.0"),
            vec![],
            false,
            None,
            Duration::from_secs(5),
            1,
            Connecting {
                connector: DefaultConnector::new(),
                resolver: Box::new(resolver),
                interrupted: || false,
            },
        )
        .unwrap()
    }

    #[test]
    fn a_call_on_a_pooled_connection_looks_nothing_up() {
        let (port, accepted) = serving(usize::MAX);
        let lookups = Recording::default();
        let client = looking_up_with(port, lookups.clone());
        let five_seconds = Some(Duration::from_secs(5));
        for deadline in [None, None, five_seconds, five_seconds] {
            assert_eq!(client.post(true, b"{}", deadline).unwrap(), b"{}");
        }
        assert_eq!(accepted.load(Ordering::SeqCst), 1);
        assert_eq!(*lookups.time_limited.lock().unwrap(), [false]);
    }

    #[test]
    fn a_new_connection_looks_the_host_up_again() {
        let (port, accepted) = serving(1);
        let lookups = Recording::default();
        let client = looking_up_with(port, lookups.clone());
        assert_eq!(client.post(true, b"{}", None).unwrap(), b"{}");
        assert_eq!(
            client
                .post(true, b"{}", Some(Duration::from_secs(5)))
                .unwrap(),
            b"{}"
        );
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
        // urllib3 puts no time limit on a lookup, a caller's deadline included.
        assert_eq!(*lookups.time_limited.lock().unwrap(), [false, false]);
    }

    #[test]
    fn a_failed_lookup_is_a_transport_error() {
        // Raised as a ConnectionError, as urllib3's NameResolutionError is.
        let client = looking_up_with(1, NotFound);
        for deadline in [None, Some(Duration::from_secs(5))] {
            let error = client.post(true, b"{}", deadline).unwrap_err();
            assert!(matches!(error, RestError::Transport(_)), "{error:?}");
        }
    }

    #[test]
    fn a_wait_for_the_response_stops_when_interrupted() {
        static ASKED: AtomicUsize = AtomicUsize::new(0);
        fn second_time() -> bool {
            ASKED.fetch_add(1, Ordering::SeqCst) >= 1
        }
        let client = answering_after(
            Duration::from_secs(3),
            OK,
            Duration::from_secs(5),
            second_time,
        );
        let started = Instant::now();
        assert!(matches!(
            client.post(true, b"{}", None),
            Err(RestError::Transport(_))
        ));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        assert_eq!(ASKED.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn a_wait_in_slices_still_times_out_and_still_answers() {
        let slow = answering_after(
            Duration::from_secs(3),
            OK,
            Duration::from_millis(350),
            || false,
        );
        let started = Instant::now();
        assert!(matches!(
            slow.post(true, b"{}", None),
            Err(RestError::Timeout(_))
        ));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        let answered = answering_after(
            Duration::from_millis(450),
            OK,
            Duration::from_secs(5),
            || false,
        );
        assert_eq!(answered.post(true, b"{}", None).unwrap(), b"{}");
    }

    #[test]
    fn the_reason_phrase_is_the_final_status_lines() {
        let client = answering(
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 503 service in maintenance\r\nContent-Length: 0\r\n\r\n",
        );
        match client.post(true, b"{}", None) {
            Err(RestError::Status(503, _, _, reason)) => {
                assert_eq!(reason.as_deref(), Some("service in maintenance"))
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_header_value_is_read_as_latin_1() {
        let client =
            answering(b"HTTP/1.1 503 Unavailable\r\nX-Info: caf\xe9\r\nContent-Length: 0\r\n\r\n");
        match client.post(true, b"{}", None) {
            Err(RestError::Status(503, _, headers, _)) => {
                assert!(headers.contains(&("x-info".to_string(), "café".to_string())))
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_response_ureq_cannot_parse_is_unparsable() {
        // An obs-fold continuation line, which http.client takes.
        let client =
            answering(b"HTTP/1.1 200 OK\r\nX-Folded: a\r\n b\r\nContent-Length: 2\r\n\r\n{}");
        let error = client.post(true, b"{}", None).unwrap_err();
        assert!(matches!(error, RestError::Unparsable(_)), "{error:?}");
    }

    #[test]
    fn a_single_response_without_features_does_not_parse() {
        // The Python engine raises for it; a null row is a missing one.
        assert!(serde_json::from_str::<SingleResponse>(r#"{"status":"ERROR"}"#).is_err());
        let missing: SingleResponse = serde_json::from_str(r#"{"features":null}"#).unwrap();
        assert!(missing.features.is_none());
    }

    #[test]
    fn parses_nested_types() {
        use FeatureType::*;
        assert_eq!(parse_feature_type("boolean", false), Integer);
        assert_eq!(parse_feature_type("boolean", true), Boolean);
        assert_eq!(parse_feature_type("DECIMAL(38,18)", false), Other);
        assert_eq!(
            parse_feature_type("struct<a:int,b:string,c:array<double>>", false),
            Struct(vec![
                ("a".into(), Integer),
                ("b".into(), Text),
                ("c".into(), List(Box::new(Floating))),
            ])
        );
        assert_eq!(
            parse_feature_type("map<string,array<double>>", false),
            Map(Box::new(Text), Box::new(List(Box::new(Floating))))
        );
        assert_eq!(
            parse_feature_type("array<array<bigint>>", false),
            List(Box::new(List(Box::new(Integer))))
        );
        assert_eq!(parse_feature_type("interval", false), Other);
        assert_eq!(parse_feature_type("DOUBLE", false), Floating);
        assert_eq!(parse_feature_type("date", false), Date);
        for declared in ["DATE", "TIMESTAMP", "BINARY", "Date"] {
            assert_eq!(parse_feature_type(declared, false), Other);
        }
    }

    #[test]
    fn parses_the_shapes_the_server_writes() {
        let day = NaiveDate::from_ymd_opt(2026, 1, 2).unwrap();
        assert_eq!(parse_date("2026-01-02"), Some(day));
        assert_eq!(parse_date("2026-02-30"), None);
        assert_eq!(
            parse_timestamp("2026-01-02 03:04:05"),
            day.and_hms_opt(3, 4, 5)
        );
        assert_eq!(
            parse_timestamp("2026-01-02 03:04:05.001000"),
            day.and_hms_micro_opt(3, 4, 5, 1000)
        );
        assert_eq!(
            parse_timestamp("2026-01-02 03:04:05.5"),
            day.and_hms_micro_opt(3, 4, 5, 500_000)
        );
        assert_eq!(parse_date("0000-01-01"), None);
        assert_eq!(parse_timestamp("0000-01-01 00:00:00"), None);
        assert_eq!(parse_timestamp("2026-01-02 24:04:05"), None);
        assert_eq!(parse_timestamp("2026-01-02T03:04:05"), None);
        assert_eq!(parse_timestamp("2026-01-02 03:04:05.1234567"), None);
    }

    #[test]
    fn a_failed_read_keeps_the_batch_off_the_positional_path() {
        let ok: BatchResponse = serde_json::from_str(
            r#"{"features":[[1,"a"],null],"detailedStatus":[[{"httpStatus":200}],[{"httpStatus":200}]]}"#,
        )
        .unwrap();
        assert!(batch_is_projectable(&ok, 2, 2, true));
        assert!(!batch_is_projectable(&ok, 2, 3, true));
        // A row more or less than the keys sent.
        assert!(!batch_is_projectable(&ok, 3, 2, true));
        assert!(!batch_is_projectable(&ok, 1, 2, false));
        let missing: BatchResponse = serde_json::from_str(
            r#"{"features":[[1,"a"],[2,null]],"detailedStatus":[[{"httpStatus":200}],[{"httpStatus":404}]]}"#,
        )
        .unwrap();
        assert!(!batch_is_projectable(&missing, 2, 2, true));
        assert!(batch_is_projectable(&missing, 2, 2, false));
    }

    #[test]
    fn reads_the_reason_phrase_as_http_client_does() {
        let reason = |line: &[u8]| reason_phrase(line);
        assert_eq!(
            reason(b"HTTP/1.1 503 service in maintenance\r\nContent-Length: 0\r\n"),
            Some("service in maintenance".to_string())
        );
        assert_eq!(reason(b"HTTP/1.1 404\r\n"), Some(String::new()));
        assert_eq!(
            reason(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 503 service in maintenance\r\n"),
            Some("service in maintenance".to_string())
        );
        assert_eq!(
            reason(b"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\n"),
            None
        );
        assert_eq!(reason(b"HTTP/1.1 503 Service Unav"), None);
        assert_eq!(reason(b"{\"features\":[]}\r\n"), None);
    }
}
