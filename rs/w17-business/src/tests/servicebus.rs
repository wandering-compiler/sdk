//! The Azure Service Bus publisher against a local HTTP server: the REST
//! requests that carry the message Go's eventbus.ServiceBusBus sends (the
//! emulator speaks AMQP only, so it cannot take these).

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::Engine as _;
use hmac::{Hmac, Mac as _};
use sha2::Sha256;
use tokio::{
    io::{AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader},
    net::TcpListener,
};

use crate::{
    events::{DOMAIN_HEADER, Dispatcher, ServiceBusPublisher, is_service_bus_dsn},
    runtime::durable_publisher,
    servicebus::{
        SB_PROP_TOPIC, parse_connection_string, sb_message_headers, sb_schedule_time,
        sb_topic_description,
    },
};

/// One request as it came over the wire: header names keep their case.
#[derive(Debug, Clone)]
struct Req {
    method: String,
    path: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Req {
    /// The value of the header named exactly `name` (case-sensitive).
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }
}

struct Server {
    addr: String,
    reqs: Arc<Mutex<Vec<Req>>>,
    conns: Arc<AtomicUsize>,
}

impl Server {
    fn reqs(&self) -> Vec<Req> {
        self.reqs.lock().unwrap().clone()
    }
}

/// An HTTP/1.1 server answering each request with the next of `statuses`
/// (201 once they run out), keeping connections alive.
async fn serve(statuses: &[u16]) -> Server {
    let ln = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ln.local_addr().unwrap().to_string();
    let reqs = Arc::new(Mutex::new(Vec::new()));
    let conns = Arc::new(AtomicUsize::new(0));
    let queue = Arc::new(Mutex::new(
        statuses.iter().copied().collect::<VecDeque<u16>>(),
    ));
    let (r, c) = (reqs.clone(), conns.clone());
    tokio::spawn(async move {
        loop {
            let Ok((sock, _)) = ln.accept().await else {
                return;
            };
            c.fetch_add(1, Ordering::SeqCst);
            let (reqs, queue) = (r.clone(), queue.clone());
            tokio::spawn(async move {
                let mut sock = BufReader::new(sock);
                loop {
                    let mut line = String::new();
                    if sock.read_line(&mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    let mut parts = line.split_whitespace();
                    let method = parts.next().unwrap_or("").to_string();
                    let path = parts.next().unwrap_or("").to_string();
                    let mut headers = Vec::new();
                    loop {
                        let mut h = String::new();
                        sock.read_line(&mut h).await.unwrap();
                        let h = h.trim_end();
                        if h.is_empty() {
                            break;
                        }
                        let (k, v) = h.split_once(':').unwrap();
                        headers.push((k.to_string(), v.trim().to_string()));
                    }
                    let n: usize = headers
                        .iter()
                        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
                        .map(|(_, v)| v.parse().unwrap())
                        .unwrap_or(0);
                    let mut body = vec![0; n];
                    sock.read_exact(&mut body).await.unwrap();
                    reqs.lock().unwrap().push(Req {
                        method,
                        path,
                        headers,
                        body,
                    });
                    let status = queue.lock().unwrap().pop_front().unwrap_or(201);
                    let text = format!("error {status}");
                    let resp = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: text/plain\r\nContent-Length: {}\r\n\r\n{text}",
                        text.len()
                    );
                    if sock.get_mut().write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    Server { addr, reqs, conns }
}

const KEY: &str = "c2VjcmV0LWtleS1mb3ItdGVzdHM=";

fn dsn(addr: &str, emulator: bool) -> String {
    let mut s = format!(
        "Endpoint=sb://{addr}/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey={KEY}"
    );
    if emulator {
        s.push_str(";UseDevelopmentEmulator=true");
    }
    s
}

/// A publisher that creates topics (not the emulator) over plain HTTP.
fn managed(srv: &Server, domain: &str) -> ServiceBusPublisher {
    ServiceBusPublisher::new(&dsn(&srv.addr, false))
        .unwrap()
        .plain_http()
        .with_domain(domain)
}

#[test]
fn service_bus_dsns_are_recognised() {
    for d in [
        "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v",
        "  endpoint=SB://ns.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v",
        "ENDPOINT=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=v;UseDevelopmentEmulator=true",
    ] {
        assert!(is_service_bus_dsn(d), "{d}");
    }
    for d in [
        "",
        "nats://nats:4222",
        "tls://user:pass@nats:4222",
        "redis://redis:6379/0",
        "rediss://redis:6380?cluster=true",
        "sb://ns.servicebus.windows.net/",
        "Endpoint=https://ns.servicebus.windows.net/",
    ] {
        assert!(!is_service_bus_dsn(d), "{d}");
    }
}

#[test]
fn connection_strings_parse_without_quoting_the_key() {
    let c = parse_connection_string(
        "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=abc+/=;EntityPath=x",
    )
    .unwrap();
    assert_eq!(c.host, "ns.servicebus.windows.net");
    assert_eq!((c.key_name.as_str(), c.key.as_str()), ("Root", "abc+/="));
    assert!(!c.emulator);
    let e = parse_connection_string(
        "Endpoint=sb://localhost;SharedAccessKeyName=k;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=TRUE",
    )
    .unwrap();
    assert_eq!(e.host, "localhost");
    assert!(e.emulator);
    for bad in [
        "Endpoint=sb://ns/;SharedAccessKeyName=k",
        "Endpoint=sb://;SharedAccessKeyName=k;SharedAccessKey=topsecret",
        "Endpoint=https://ns/;SharedAccessKeyName=k;SharedAccessKey=topsecret",
        "Endpoint=sb://ns/;topsecret",
    ] {
        let err = parse_connection_string(bad).err().unwrap();
        assert!(!err.contains("topsecret"), "{err}");
    }
}

/// The REST form of ServiceBusBus.message: subject as `Label`, the
/// application properties as headers named exactly as Go reads them.
#[test]
fn message_headers_are_gos_message() {
    let h = sb_message_headers("order.created", "billing", None);
    assert_eq!(
        h,
        vec![
            (
                "BrokerProperties".into(),
                r#"{"Label":"order.created"}"#.into()
            ),
            ("w17-topic".into(), r#""order.created""#.into()),
            ("W17-Domain".into(), r#""billing""#.into()),
        ]
    );
    let h = sb_message_headers("ü.x", "", None);
    assert_eq!(h.len(), 2, "no domain, no W17-Domain");
    assert_eq!(h[1].1, r#""\u00fc.x""#);
}

#[test]
fn a_schedule_time_rounds_up_to_the_second() {
    let at = UNIX_EPOCH + Duration::from_secs(784_111_777);
    assert_eq!(sb_schedule_time(at), "Sun, 06 Nov 1994 08:49:37 GMT");
    assert_eq!(
        sb_schedule_time(at + Duration::from_millis(1)),
        "Sun, 06 Nov 1994 08:49:38 GMT"
    );
}

#[tokio::test]
async fn dispatch_posts_the_message_to_the_channels_topic() {
    let srv = serve(&[]).await;
    let p = managed(&srv, "billing");
    let body = b"\x0a\x03abc\xff".to_vec();
    p.dispatch("orders", "order.created", body.clone())
        .await
        .unwrap();
    let reqs = srv.reqs();
    assert_eq!(reqs.len(), 1);
    let r = &reqs[0];
    assert_eq!(
        (r.method.as_str(), r.path.as_str()),
        ("POST", "/orders/messages")
    );
    assert_eq!(r.body, body);
    assert_eq!(r.header("Content-Type"), Some("application/octet-stream"));
    assert_eq!(r.header("Host"), Some(srv.addr.as_str()));
    assert_eq!(
        r.header("BrokerProperties"),
        Some(r#"{"Label":"order.created"}"#)
    );
    assert_eq!(r.header(SB_PROP_TOPIC), Some(r#""order.created""#));
    assert_eq!(r.header(DOMAIN_HEADER), Some(r#""billing""#));
    assert!(r.header("MessageId").is_none());

    // The signature: HMAC-SHA256 keyed by the key's text over
    // "<url-encoded resource uri>\n<expiry>".
    let auth = r.header("Authorization").unwrap();
    let sr = format!("http%3A%2F%2F{}%2Forders", srv.addr.replace(':', "%3A"));
    let prefix = format!("SharedAccessSignature sr={sr}&sig=");
    assert!(auth.starts_with(&prefix), "{auth}");
    let rest = &auth[prefix.len()..];
    let (sig, rest) = rest.split_once("&se=").unwrap();
    let (se, skn) = rest.split_once("&skn=").unwrap();
    assert_eq!(skn, "RootManageSharedAccessKey");
    let se: u64 = se.parse().unwrap();
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    assert!(se > now + 3000 && se <= now + 3601, "{se} vs {now}");
    let mut mac = Hmac::<Sha256>::new_from_slice(KEY.as_bytes()).unwrap();
    mac.update(format!("{sr}\n{se}").as_bytes());
    let want = base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes());
    let want: String = url::form_urlencoded::byte_serialize(want.as_bytes()).collect();
    assert_eq!(sig, want);
}

#[tokio::test]
async fn no_domain_stamps_no_domain_and_connections_are_kept_alive() {
    let srv = serve(&[]).await;
    let p = managed(&srv, "");
    p.dispatch("orders", "a", vec![1]).await.unwrap();
    p.dispatch("orders", "b", vec![2]).await.unwrap();
    let reqs = srv.reqs();
    assert_eq!(reqs.len(), 2);
    for r in &reqs {
        assert!(r.header(DOMAIN_HEADER).is_none());
        assert!(
            !r.headers
                .iter()
                .any(|(k, _)| k.eq_ignore_ascii_case("w17-domain")),
            "{:?}",
            r.headers
        );
    }
    assert_eq!(reqs[1].header(SB_PROP_TOPIC), Some(r#""b""#));
    assert_eq!(srv.conns.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn dispatch_at_schedules_the_message() {
    let srv = serve(&[]).await;
    let p = managed(&srv, "billing");
    let due = SystemTime::now() + Duration::from_secs(90);
    p.dispatch_at("orders", "order.remind", vec![7], due)
        .await
        .unwrap();
    // A due time not after now is a plain send.
    p.dispatch_at(
        "orders",
        "order.now",
        vec![8],
        SystemTime::now() - Duration::from_secs(1),
    )
    .await
    .unwrap();
    let reqs = srv.reqs();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].path, "/orders/messages");
    assert_eq!(
        reqs[0].header("BrokerProperties").unwrap(),
        format!(
            r#"{{"Label":"order.remind","ScheduledEnqueueTimeUtc":"{}"}}"#,
            sb_schedule_time(due)
        )
    );
    assert_eq!(reqs[0].header(SB_PROP_TOPIC), Some(r#""order.remind""#));
    assert_eq!(reqs[0].header(DOMAIN_HEADER), Some(r#""billing""#));
    assert_eq!(reqs[0].body, vec![7]);
    assert_eq!(
        reqs[1].header("BrokerProperties"),
        Some(r#"{"Label":"order.now"}"#)
    );
}

/// A missing topic (404) is created as Go's ensureTopic creates it, and the
/// message sent once more; one created meanwhile (409) is fine.
#[tokio::test]
async fn a_missing_topic_is_created_and_the_send_retried() {
    for created in [201, 409] {
        let srv = serve(&[404, created, 201]).await;
        let p = managed(&srv, "");
        p.dispatch("orders", "order.created", vec![1, 2])
            .await
            .unwrap();
        let reqs = srv.reqs();
        let shape: Vec<(&str, &str)> = reqs
            .iter()
            .map(|r| (r.method.as_str(), r.path.as_str()))
            .collect();
        assert_eq!(
            shape,
            vec![
                ("POST", "/orders/messages"),
                ("PUT", "/orders?api-version=2021-05"),
                ("POST", "/orders/messages"),
            ]
        );
        let put = &reqs[1];
        assert_eq!(
            put.header("Content-Type"),
            Some("application/atom+xml;type=entry;charset=utf-8")
        );
        assert!(
            put.header("Authorization")
                .unwrap()
                .starts_with("SharedAccessSignature sr=http%3A%2F%2F")
        );
        let xml = String::from_utf8(put.body.clone()).unwrap();
        assert_eq!(xml, sb_topic_description());
        for want in [
            "<RequiresDuplicateDetection>true</RequiresDuplicateDetection>",
            "<DuplicateDetectionHistoryTimeWindow>PT600S</DuplicateDetectionHistoryTimeWindow>",
            "<DefaultMessageTimeToLive>PT604800S</DefaultMessageTimeToLive>",
        ] {
            assert!(xml.contains(want), "{xml}");
        }
        assert_eq!(reqs[2].body, vec![1, 2]);
    }
}

#[tokio::test]
async fn the_emulator_creates_no_topic_and_failures_are_errors() {
    let srv = serve(&[404]).await;
    let p = ServiceBusPublisher::new(&dsn(&srv.addr, true)).unwrap();
    let err = p.dispatch("orders", "x", vec![1]).await.unwrap_err();
    assert!(err.contains("HTTP 404"), "{err}");
    assert_eq!(srv.reqs().len(), 1, "no PUT against the emulator");

    let srv = serve(&[401]).await;
    let p = managed(&srv, "");
    let err = p.dispatch("orders", "x", vec![1]).await.unwrap_err();
    assert!(
        err.starts_with("eventbus servicebus: send orders/x: HTTP 401"),
        "{err}"
    );

    // Invalid names are refused before any request.
    let srv = serve(&[]).await;
    let p = managed(&srv, "");
    assert!(p.dispatch("w17", "x", vec![]).await.is_err());
    assert!(p.dispatch("orders", "a..b", vec![]).await.is_err());
    assert!(srv.reqs().is_empty());
}

/// Runtime selection: a Service Bus connection string in the NATS DSN's
/// place builds the Service Bus publisher (a NATS one would try to dial).
#[tokio::test]
async fn a_service_bus_dsn_in_the_nats_env_publishes_to_service_bus() {
    let srv = serve(&[]).await;
    let d = durable_publisher(&dsn(&srv.addr, true), "billing")
        .await
        .unwrap();
    d.dispatch("orders", "order.created", vec![9])
        .await
        .unwrap();
    let reqs = srv.reqs();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].path, "/orders/messages");
    assert_eq!(reqs[0].header(DOMAIN_HEADER), Some(r#""billing""#));
    // A malformed one fails the boot instead of being dialled as NATS.
    let err = durable_publisher("Endpoint=sb://ns/;SharedAccessKeyName=k", "")
        .await
        .err()
        .unwrap();
    assert!(err.contains("SharedAccessKey"), "{err}");
}
