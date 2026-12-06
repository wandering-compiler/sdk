//! Azure Service Bus as the durable broker of the channels a project
//! declares with the NATS transport — the publishing half of Go's
//! eventbus.ServiceBusBus.
//!
//! A deploy target without a NATS of its own gives the services a Service
//! Bus connection string in the NATS DSN's place
//! (`Endpoint=sb://<ns>.servicebus.windows.net/;SharedAccessKeyName=<k>;SharedAccessKey=<v>`),
//! and the runtime publishes through [`ServiceBusPublisher`] where it would
//! publish through [`crate::events::NatsPublisher`]. The message is the one
//! the Go adapter sends:
//!
//! - entity: the TOPIC named after the channel;
//! - body: the serialized envelope (the AMQP data section);
//! - subject (`Label`): the topic;
//! - application properties `w17-topic: <topic>` and, for a publisher with a
//!   domain, `W17-Domain: <domain>`; no message id;
//! - a delayed event is a scheduled message (`ScheduledEnqueueTimeUtc`).
//!
//! There is no mature official Rust client, so this speaks the Service Bus
//! REST API: a Shared Access Signature per request, `POST /<topic>/messages`
//! with the broker properties as the `BrokerProperties` JSON header and each
//! application property as a header of its own whose value is JSON. The
//! property's name is the header's name exactly as sent, so the requests are
//! written by a small HTTP/1.1 client here: the usual Rust HTTP stacks send
//! every header name lowercased (HTTP/2 must), which would turn `W17-Domain`
//! into a property a Go subscriber does not read.
//!
//! A send to a topic that does not exist (404) creates it — duplicate
//! detection on (10 minutes), messages kept 7 days, as Go's ensureTopic — and
//! sends once more; a topic created meanwhile (409) is fine. That needs the
//! Manage right. Against the Service Bus emulator (`UseDevelopmentEmulator=true`)
//! no entity is created (they come from its configuration file) and the
//! endpoint is plain HTTP, as the official clients dial the emulator without
//! TLS; the emulator itself speaks AMQP only.

use std::{
    fmt::Write as _,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::Engine as _;
use hmac::{Hmac, Mac as _};
use sha2::Sha256;
use tokio::{
    io::{
        AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _,
        BufReader,
    },
    net::TcpStream,
};

use crate::events::{BoxFuture, DOMAIN_HEADER, Dispatcher, validate_channel, validate_topic};

/// The application property carrying the topic (eventbus sbPropTopic).
pub const SB_PROP_TOPIC: &str = "w17-topic";
/// The api-version of the topic's management request.
pub const SB_TOPIC_API_VERSION: &str = "2021-05";
/// Go's isoSeconds(10 * time.Minute) and isoSeconds(DefaultStreamMaxAge).
const SB_DUP_WINDOW: &str = "PT600S";
const SB_TOPIC_TTL: &str = "PT604800S";
/// How long a request's signature is valid.
const SB_TOKEN_TTL: Duration = Duration::from_secs(3600);
/// Kept-alive connections a publisher holds between sends.
const MAX_IDLE: usize = 4;
/// A response larger than this is not read (an error page at most).
const MAX_RESPONSE: usize = 1 << 20;

/// Whether `dsn` is an Azure Service Bus connection string
/// (eventbus.IsServiceBusDSN: `Endpoint=sb://…`, case-insensitive).
pub fn is_service_bus_dsn(dsn: &str) -> bool {
    dsn.trim()
        .to_ascii_lowercase()
        .starts_with("endpoint=sb://")
}

/// A Service Bus connection string's parts. Not `Debug`: it holds the key.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct SbConnection {
    /// `host[:port]` of the endpoint.
    pub(crate) host: String,
    pub(crate) key_name: String,
    pub(crate) key: String,
    /// A ready token (`SharedAccessSignature=…`) instead of a key.
    pub(crate) sas: String,
    pub(crate) emulator: bool,
}

/// Reads `Endpoint=sb://<host>/;SharedAccessKeyName=…;SharedAccessKey=…`
/// (or `SharedAccessSignature=…`), keys case-insensitive, unknown keys
/// (`EntityPath`) ignored. An error never quotes the key.
pub(crate) fn parse_connection_string(dsn: &str) -> Result<SbConnection, String> {
    let mut c = SbConnection {
        host: String::new(),
        key_name: String::new(),
        key: String::new(),
        sas: String::new(),
        emulator: false,
    };
    for part in dsn.trim().split(';') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let Some((k, v)) = part.split_once('=') else {
            return Err("Service Bus connection string: a part is not key=value".into());
        };
        let v = v.trim();
        match k.trim().to_ascii_lowercase().as_str() {
            "endpoint" => {
                let low = v.to_ascii_lowercase();
                let Some(rest) = low.strip_prefix("sb://").map(|_| &v["sb://".len()..]) else {
                    return Err("Service Bus connection string: Endpoint is not sb://…".into());
                };
                c.host = rest.split('/').next().unwrap_or("").to_string();
            }
            "sharedaccesskeyname" => c.key_name = v.to_string(),
            "sharedaccesskey" => c.key = v.to_string(),
            "sharedaccesssignature" => c.sas = v.to_string(),
            "usedevelopmentemulator" => c.emulator = v.eq_ignore_ascii_case("true"),
            _ => {}
        }
    }
    if c.host.is_empty() {
        return Err("Service Bus connection string: Endpoint names no host".into());
    }
    if c.sas.is_empty() && (c.key_name.is_empty() || c.key.is_empty()) {
        return Err(
            "Service Bus connection string: no SharedAccessKeyName and SharedAccessKey (nor SharedAccessSignature)"
                .into(),
        );
    }
    Ok(c)
}

fn url_encode(s: &str) -> String {
    url::form_urlencoded::byte_serialize(s.as_bytes()).collect()
}

/// A Shared Access Signature for `uri` valid until `expiry` (unix seconds):
/// HMAC-SHA256, keyed by the key's text, of "<url-encoded uri>\n<expiry>".
pub fn sas_token(uri: &str, key_name: &str, key: &str, expiry: u64) -> String {
    let sr = url_encode(uri);
    let mut mac =
        Hmac::<Sha256>::new_from_slice(key.as_bytes()).expect("HMAC takes a key of any length");
    mac.update(format!("{sr}\n{expiry}").as_bytes());
    let sig = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    format!(
        "SharedAccessSignature sr={sr}&sig={}&se={expiry}&skn={}",
        url_encode(&sig),
        url_encode(key_name)
    )
}

/// `s` as a JSON string in ASCII (a header value): non-ASCII escaped `\uXXXX`.
fn json_ascii(s: &str) -> String {
    let j = serde_json::to_string(s).expect("a string serializes");
    let mut out = String::with_capacity(j.len());
    for ch in j.chars() {
        if ch.is_ascii() {
            out.push(ch);
        } else {
            let mut buf = [0u16; 2];
            for u in ch.encode_utf16(&mut buf) {
                let _ = write!(out, "\\u{u:04x}");
            }
        }
    }
    out
}

/// `due` as `ScheduledEnqueueTimeUtc` takes it: an RFC 1123 date, whole
/// seconds — a fraction rounds UP, so the event never arrives early.
pub fn sb_schedule_time(due: SystemTime) -> String {
    let d = due.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = d.as_secs() + u64::from(d.subsec_nanos() > 0);
    httpdate::fmt_http_date(UNIX_EPOCH + Duration::from_secs(secs))
}

/// The headers of one message besides authorization and content
/// (ServiceBusBus.message): `BrokerProperties` with the subject (and the
/// scheduled time), then the application properties.
pub fn sb_message_headers(
    topic: &str,
    domain: &str,
    due: Option<SystemTime>,
) -> Vec<(String, String)> {
    let mut broker = format!("{{\"Label\":{}", json_ascii(topic));
    if let Some(due) = due {
        let _ = write!(
            broker,
            ",\"ScheduledEnqueueTimeUtc\":\"{}\"",
            sb_schedule_time(due)
        );
    }
    broker.push('}');
    let mut h = vec![
        ("BrokerProperties".to_string(), broker),
        (SB_PROP_TOPIC.to_string(), json_ascii(topic)),
    ];
    if !domain.is_empty() {
        h.push((DOMAIN_HEADER.to_string(), json_ascii(domain)));
    }
    h
}

/// The Atom entry that creates a topic as Go's ensureTopic does. The
/// elements keep TopicDescription's order (the service reads it as a data
/// contract).
#[cfg(test)]
pub fn sb_topic_description() -> String {
    sb_topic_description_ttl(SB_TOPIC_TTL)
}

/// [`sb_topic_description`] with its messages kept `ttl` (an ISO 8601
/// duration, `PT86400S`): the system events' topic keeps a day.
pub fn sb_topic_description_ttl(ttl: &str) -> String {
    format!(
        "<entry xmlns=\"http://www.w3.org/2005/Atom\"><content type=\"application/xml\">\
<TopicDescription xmlns=\"http://schemas.microsoft.com/netservices/2010/10/servicebus/connect\" \
xmlns:i=\"http://www.w3.org/2001/XMLSchema-instance\">\
<DefaultMessageTimeToLive>{ttl}</DefaultMessageTimeToLive>\
<RequiresDuplicateDetection>true</RequiresDuplicateDetection>\
<DuplicateDetectionHistoryTimeWindow>{SB_DUP_WINDOW}</DuplicateDetectionHistoryTimeWindow>\
</TopicDescription></content></entry>"
    )
}

trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

type Conn = BufReader<Box<dyn Io>>;

struct Response {
    status: u16,
    body: Vec<u8>,
}

/// Publishes to Azure Service Bus topics as eventbus.ServiceBusBus does.
pub struct ServiceBusPublisher {
    conn: SbConnection,
    /// Where to dial: the endpoint's host and port.
    dial_host: String,
    dial_port: Option<u16>,
    /// None: plain HTTP (the emulator).
    tls: Option<Arc<rustls::ClientConfig>>,
    /// Whether a missing topic is created (not against the emulator).
    manage: bool,
    domain: String,
    /// The created topics' message time to live (ISO 8601).
    ttl: String,
    idle: Mutex<Vec<Conn>>,
}

impl ServiceBusPublisher {
    /// Reads the connection string; nothing is dialled until the first send.
    pub fn new(dsn: &str) -> Result<Self, String> {
        let conn = parse_connection_string(dsn)?;
        let u = url::Url::parse(&format!("http://{}/", conn.host)).map_err(|_| {
            format!(
                "Service Bus connection string: Endpoint host {:?} is not a host",
                conn.host
            )
        })?;
        let dial_host = u
            .host_str()
            .unwrap_or_default()
            .trim_start_matches('[')
            .trim_end_matches(']')
            .to_string();
        let tls = if conn.emulator {
            None
        } else {
            Some(client_tls()?)
        };
        Ok(Self {
            manage: !conn.emulator,
            dial_port: u.port(),
            dial_host,
            tls,
            conn,
            domain: String::new(),
            ttl: SB_TOPIC_TTL.to_string(),
            idle: Mutex::new(Vec::new()),
        })
    }

    /// Stamp every message with `domain` (`W17-Domain`).
    pub fn with_domain(mut self, domain: &str) -> Self {
        self.domain = domain.to_string();
        self
    }

    /// Keep the messages of the topics this publisher creates `max_age`
    /// (7 days unless set), as Go's ensureTopic takes the retention's MaxAge.
    pub fn with_max_age(mut self, max_age: Duration) -> Self {
        self.ttl = format!("PT{}S", max_age.as_secs());
        self
    }

    /// Plain HTTP while still creating topics: a test's local server.
    #[cfg(test)]
    pub(crate) fn plain_http(mut self) -> Self {
        self.tls = None;
        self
    }

    fn scheme(&self) -> &'static str {
        if self.tls.is_some() { "https" } else { "http" }
    }

    fn token(&self, entity: &str) -> String {
        if !self.conn.sas.is_empty() {
            return self.conn.sas.clone();
        }
        let uri = format!("{}://{}/{entity}", self.scheme(), self.conn.host);
        let expiry = (SystemTime::now() + SB_TOKEN_TTL)
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        sas_token(&uri, &self.conn.key_name, &self.conn.key, expiry)
    }

    async fn dial(&self) -> Result<Conn, String> {
        let port = self
            .dial_port
            .unwrap_or(if self.tls.is_some() { 443 } else { 80 });
        let tcp = TcpStream::connect((self.dial_host.as_str(), port))
            .await
            .map_err(|e| format!("connect {}: {e}", self.conn.host))?;
        let _ = tcp.set_nodelay(true);
        let io: Box<dyn Io> = match &self.tls {
            None => Box::new(tcp),
            Some(cfg) => {
                let name = rustls::pki_types::ServerName::try_from(self.dial_host.clone())
                    .map_err(|e| format!("tls {}: {e}", self.conn.host))?;
                Box::new(
                    tokio_rustls::TlsConnector::from(cfg.clone())
                        .connect(name, tcp)
                        .await
                        .map_err(|e| format!("tls {}: {e}", self.conn.host))?,
                )
            }
        };
        Ok(BufReader::new(io))
    }

    fn take_idle(&self) -> Option<Conn> {
        self.idle.lock().unwrap_or_else(|e| e.into_inner()).pop()
    }

    fn put_idle(&self, c: Conn) {
        let mut idle = self.idle.lock().unwrap_or_else(|e| e.into_inner());
        if idle.len() < MAX_IDLE {
            idle.push(c);
        }
    }

    /// One request on a kept-alive connection or a new one. A kept-alive
    /// connection the server closed before answering is dropped and the
    /// request written again on a new one (nothing of it was answered).
    async fn request(
        &self,
        method: &str,
        path: &str,
        entity: &str,
        content_type: &str,
        headers: &[(String, String)],
        body: &[u8],
    ) -> Result<Response, String> {
        let mut head = format!(
            "{method} {path} HTTP/1.1\r\nHost: {}\r\nAuthorization: {}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\n",
            self.conn.host,
            self.token(entity),
            body.len()
        );
        for (k, v) in headers {
            let _ = write!(head, "{k}: {v}\r\n");
        }
        head.push_str("\r\n");
        loop {
            let (mut c, reused) = match self.take_idle() {
                Some(c) => (c, true),
                None => (self.dial().await?, false),
            };
            match exchange(&mut c, head.as_bytes(), body).await {
                Ok((resp, keep)) => {
                    if keep {
                        self.put_idle(c);
                    }
                    return Ok(resp);
                }
                Err((_, false)) if reused => {
                    // Stale: the others idle as long are likely closed too.
                    self.idle.lock().unwrap_or_else(|e| e.into_inner()).clear();
                }
                Err((e, _)) => return Err(e),
            }
        }
    }

    async fn create_topic(&self, channel: &str) -> Result<(), String> {
        let path = format!("/{channel}?api-version={SB_TOPIC_API_VERSION}");
        let r = self
            .request(
                "PUT",
                &path,
                channel,
                "application/atom+xml;type=entry;charset=utf-8",
                &[],
                sb_topic_description_ttl(&self.ttl).as_bytes(),
            )
            .await
            .map_err(|e| format!("eventbus servicebus: create topic {channel}: {e}"))?;
        if (200..300).contains(&r.status) || r.status == 409 {
            return Ok(());
        }
        Err(format!(
            "eventbus servicebus: create topic {channel}: HTTP {}{}",
            r.status,
            excerpt(&r.body)
        ))
    }

    async fn send(
        &self,
        channel: &str,
        topic: &str,
        payload: Vec<u8>,
        due: Option<SystemTime>,
    ) -> Result<(), String> {
        let headers = sb_message_headers(topic, &self.domain, due);
        let path = format!("/{channel}/messages");
        let what = if due.is_some() { "schedule" } else { "send" };
        let post = || {
            self.request(
                "POST",
                &path,
                channel,
                "application/octet-stream",
                &headers,
                &payload,
            )
        };
        let mut r = post()
            .await
            .map_err(|e| format!("eventbus servicebus: {what} {channel}/{topic}: {e}"))?;
        if r.status == 404 && self.manage {
            self.create_topic(channel).await?;
            r = post()
                .await
                .map_err(|e| format!("eventbus servicebus: {what} {channel}/{topic}: {e}"))?;
        }
        if (200..300).contains(&r.status) {
            return Ok(());
        }
        Err(format!(
            "eventbus servicebus: {what} {channel}/{topic}: HTTP {}{}",
            r.status,
            excerpt(&r.body)
        ))
    }
}

fn excerpt(body: &[u8]) -> String {
    let s = String::from_utf8_lossy(body);
    let s = s.trim();
    if s.is_empty() {
        return String::new();
    }
    let cut: String = s.chars().take(300).collect();
    format!(": {cut}")
}

/// The TLS of the REST endpoint: rustls with ring and the system's roots,
/// HTTP/1.1 only.
fn client_tls() -> Result<Arc<rustls::ClientConfig>, String> {
    let mut roots = rustls::RootCertStore::empty();
    let (added, _) =
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    if added == 0 {
        return Err("Service Bus: no CA certificates found on this system".into());
    }
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| format!("Service Bus tls: {e}"))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    Ok(Arc::new(cfg))
}

/// Writes one request and reads its response. `Err((text, answered))`:
/// `answered` once any byte of a response arrived. `Ok((response, keep))`:
/// whether the connection may carry the next request.
async fn exchange(
    c: &mut Conn,
    head: &[u8],
    body: &[u8],
) -> Result<(Response, bool), (String, bool)> {
    let w = c.get_mut();
    let write = async {
        w.write_all(head).await?;
        w.write_all(body).await?;
        w.flush().await
    };
    write.await.map_err(|e| (format!("write: {e}"), false))?;
    let mut line = Vec::new();
    let n = c
        .read_until(b'\n', &mut line)
        .await
        .map_err(|e| (format!("read: {e}"), false))?;
    if n == 0 {
        return Err(("the connection closed before a response".into(), false));
    }
    let bad = |what: &str| (format!("bad response: {what}"), true);
    let status_line = String::from_utf8_lossy(&line).trim().to_string();
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or("");
    let status: u16 = parts
        .next()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| bad(&status_line))?;
    let mut keep = version.eq_ignore_ascii_case("HTTP/1.1");
    let mut length: Option<usize> = None;
    let mut chunked = false;
    let mut header_bytes = 0usize;
    loop {
        line.clear();
        let n = c
            .read_until(b'\n', &mut line)
            .await
            .map_err(|e| (format!("read: {e}"), true))?;
        header_bytes += n;
        if n == 0 || header_bytes > 64 * 1024 {
            return Err(bad("headers"));
        }
        let l = String::from_utf8_lossy(&line);
        let l = l.trim();
        if l.is_empty() {
            break;
        }
        let Some((k, v)) = l.split_once(':') else {
            continue;
        };
        let (k, v) = (k.trim().to_ascii_lowercase(), v.trim().to_ascii_lowercase());
        match k.as_str() {
            "content-length" => length = Some(v.parse().map_err(|_| bad("content-length"))?),
            "transfer-encoding" => chunked = v.contains("chunked"),
            "connection" if v.contains("close") => keep = false,
            "connection" if v.contains("keep-alive") => keep = true,
            _ => {}
        }
    }
    let read_err = |e: std::io::Error| (format!("read: {e}"), true);
    let mut body = Vec::new();
    if status == 204 || status == 304 || (100..200).contains(&status) {
        // No body.
    } else if chunked {
        loop {
            line.clear();
            c.read_until(b'\n', &mut line).await.map_err(read_err)?;
            let l = String::from_utf8_lossy(&line);
            let size = usize::from_str_radix(l.trim().split(';').next().unwrap_or("").trim(), 16)
                .map_err(|_| bad("chunk size"))?;
            if size == 0 {
                // Trailers, up to the empty line.
                loop {
                    line.clear();
                    let n = c.read_until(b'\n', &mut line).await.map_err(read_err)?;
                    if n == 0 || line.trim_ascii().is_empty() {
                        break;
                    }
                }
                break;
            }
            if body.len() + size > MAX_RESPONSE {
                return Err(bad("too large"));
            }
            let start = body.len();
            body.resize(start + size, 0);
            c.read_exact(&mut body[start..]).await.map_err(read_err)?;
            let mut crlf = [0u8; 2];
            c.read_exact(&mut crlf).await.map_err(read_err)?;
        }
    } else if let Some(n) = length {
        if n > MAX_RESPONSE {
            return Err(bad("too large"));
        }
        body.resize(n, 0);
        c.read_exact(&mut body).await.map_err(read_err)?;
    } else {
        // Delimited by the close.
        keep = false;
        c.take(MAX_RESPONSE as u64)
            .read_to_end(&mut body)
            .await
            .map_err(read_err)?;
    }
    Ok((Response { status, body }, keep))
}

impl Dispatcher for ServiceBusPublisher {
    fn dispatch<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            validate_channel(channel)?;
            validate_topic(topic)?;
            self.send(channel, topic, payload, None).await
        })
    }

    fn dispatch_at<'a>(
        &'a self,
        channel: &'a str,
        topic: &'a str,
        payload: Vec<u8>,
        due: SystemTime,
    ) -> BoxFuture<'a, Result<(), String>> {
        if due <= SystemTime::now() {
            return self.dispatch(channel, topic, payload);
        }
        Box::pin(async move {
            validate_channel(channel)?;
            validate_topic(topic)?;
            self.send(channel, topic, payload, Some(due)).await
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.idle.lock().unwrap_or_else(|e| e.into_inner()).clear();
        })
    }
}
