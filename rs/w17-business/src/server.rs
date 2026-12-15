//! Serving business methods: the registry, the middleware, the in-process
//! channel.
//!
//! The author implements the tonic traits the build helper generated and
//! registers the generated servers:
//!
//! ```ignore
//! registry.register(CheckoutServiceServer::new(Checkout { … }))?;
//! ```
//!
//! The registry refuses a service the manifest does not list, or one
//! registered twice; a missing method does not compile.
//!
//! **The middleware** is one `tower` layer over the served router, and it
//! needs none of the author's types. It is the one place that sees every
//! call:
//!
//! - it builds the [`Ctx`] (incoming metadata, `grpc-timeout`, the method)
//!   and puts it in the request's extensions, where [`crate::ctx`] finds it
//!   — or keeps the caller's on a [`SelfChannel`] call;
//! - it ends a call whose deadline passed (`DEADLINE_EXCEEDED`; the handler's
//!   future is dropped, which is Rust's cancellation) and cancels the
//!   context when the call ends or the caller goes away;
//! - after an `OK` unary call the manifest lists an emit or an invalidate
//!   for, it decodes the request and the response against the descriptor set
//!   and publishes the event — at once, or after the root commit when the
//!   context carries an open transaction (dropped on rollback), or — reached
//!   over the wire inside a transaction another process runs — after that
//!   commit, as its coordinator reports it. Streaming methods carry no emit;
//! - a [`crate::user_error`] status leaves prefixed with the method, its
//!   `w17.ErrorDetail` message translated into the caller's language
//!   (`w17-language`, see [`crate::i18n`]); a panic
//!   answers `INTERNAL` `"<method>: internal error"` and is reported;
//! - the page position a forwarded storage call reported answers as the
//!   method's own response headers.
//! - a call from the network is recorded as one system event
//!   ([`crate::sysevents`]): the request and response frames it already
//!   holds (a stream's message counts), the status the caller reads, the
//!   timing and the trace context, queued when the call ends.
//!
//! **Compose your own methods through [`Registry::self_channel`]**, an
//! in-process channel into the served router with its middleware: a direct
//! call on your struct skips the emit, and nothing fails — exactly the Go
//! rule.

use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    future::Future,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};

use bytes::{Buf, Bytes};
use futures::FutureExt as _;
use http::{HeaderMap, HeaderValue};
use http_body::{Body as HttpBody, Frame};
use http_body_util::{BodyExt, Full, StreamBody};
use prost_reflect::{DescriptorPool, MessageDescriptor};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tonic::{Status, body::Body, server::NamedService, service::Routes};
use tower::ServiceExt as _;

use crate::{
    BootError,
    channel::{BoxError, set_metadata},
    ctx::{CancelClock, CancelOnDrop, Ctx, HeaderSink},
    distx::{Remote, RemoteCommits},
    errors::finish_for_user,
    events::{self, Dispatcher, EnvelopeBuilder},
    manifest::{Emit, Invalidate},
    metadata::Metadata,
    observability::{self, ServerSpan},
    pb::w17::sysevents::Kind,
    sysevents::{Call, Recorder, Tap},
    txscope::{self, Outcome},
};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

/// A drain hook: called with a context bounded by the drain budget after the
/// server stopped serving.
pub(crate) type ShutdownHook = Box<dyn FnOnce(Ctx) -> BoxFuture<()> + Send>;

/// One served RPC, as the middleware sees it.
pub(crate) struct MethodRt {
    pub(crate) client_streaming: bool,
    pub(crate) server_streaming: bool,
    builder: Option<Arc<EnvelopeBuilder>>,
    invalidates: Vec<Invalidate>,
    /// The request and response types: a call's system event carries its
    /// bodies redacted as these ([`crate::redact`]).
    types: (MessageDescriptor, MessageDescriptor),
}

impl MethodRt {
    fn emits(&self) -> bool {
        self.builder.is_some() || !self.invalidates.is_empty()
    }
}

/// What the middleware shares across calls and the drain reads.
pub(crate) struct Shared {
    pub(crate) methods: HashMap<String, MethodRt>,
    pub(crate) dispatcher: Option<Arc<dyn Dispatcher>>,
    /// The coordinator a method reached inside another process's
    /// transaction parks its events with; `None` when this tier's storage
    /// runs no distributed transactions.
    pub(crate) remote: Option<RemoteCommits>,
    /// Records every call served over the wire as one system event; `None`
    /// when system events are off.
    pub(crate) recorder: Option<Recorder>,
    pub(crate) draining: AtomicBool,
    /// Cancels every handler still running (the drain's last step).
    pub(crate) kill: CancellationToken,
    inflight: AtomicUsize,
    idle: Notify,
}

impl Shared {
    pub(crate) fn inflight(&self) -> usize {
        self.inflight.load(Ordering::SeqCst)
    }

    /// True once no call is in flight, false after `timeout`.
    pub(crate) async fn wait_idle(&self, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.idle.notified();
            if self.inflight() == 0 {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.inflight() == 0;
            }
        }
    }
}

struct InflightGuard(Arc<Shared>);

impl InflightGuard {
    fn enter(shared: &Arc<Shared>) -> Self {
        shared.inflight.fetch_add(1, Ordering::SeqCst);
        InflightGuard(shared.clone())
    }
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        if self.0.inflight.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

/// What `register_business(cfg, registry, clients)` registers into.
pub struct Registry {
    pool: DescriptorPool,
    allowed: HashSet<String>,
    emits: HashMap<String, Emit>,
    invalidates: HashMap<String, Vec<Invalidate>>,
    routes: Option<Routes>,
    registered: Vec<String>,
    methods: HashMap<String, MethodRt>,
    shutdowns: Vec<ShutdownHook>,
    served: Arc<OnceLock<Served>>,
    recorder: Option<Recorder>,
}

impl Registry {
    pub(crate) fn new(
        pool: DescriptorPool,
        services: &[String],
        emits: &[Emit],
        invalidates: &[Invalidate],
    ) -> Self {
        let mut invs: HashMap<String, Vec<Invalidate>> = HashMap::new();
        for i in invalidates {
            invs.entry(i.method.clone()).or_default().push(i.clone());
        }
        Self {
            pool,
            allowed: services
                .iter()
                .map(|s| s.trim_start_matches('.').to_string())
                .collect(),
            emits: emits
                .iter()
                .map(|e| (e.method.clone(), e.clone()))
                .collect(),
            invalidates: invs,
            routes: Some(Routes::default()),
            registered: Vec::new(),
            methods: HashMap::new(),
            shutdowns: Vec::new(),
            served: Arc::new(OnceLock::new()),
            recorder: None,
        }
    }

    /// Serve `svc` — a server tonic generated (`NoteServiceServer::new(…)`).
    ///
    /// Refused ([`BootError`], which stops the boot) when the manifest does
    /// not list the service as one of this tier's, or it is registered
    /// twice.
    pub fn register<S>(&mut self, svc: S) -> Result<(), BootError>
    where
        S: tower_service::Service<
                http::Request<Body>,
                Response = http::Response<Body>,
                Error = Infallible,
            > + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let name = S::NAME;
        if !self.allowed.contains(name) {
            let mut listed: Vec<&str> = self.allowed.iter().map(String::as_str).collect();
            listed.sort();
            let listed = if listed.is_empty() {
                "none".to_string()
            } else {
                listed.join(", ")
            };
            return Err(BootError::new(format!(
                "registry: {name} is not a business service of this tier (the manifest lists: {listed})"
            )));
        }
        if self.registered.iter().any(|r| r == name) {
            return Err(BootError::new(format!(
                "registry: {name} is already registered"
            )));
        }
        let desc = self.pool.get_service_by_name(name).ok_or_else(|| {
            BootError::new(format!(
                "registry: no service {name:?} in the descriptor set"
            ))
        })?;
        for m in desc.methods() {
            let path = format!("/{name}/{}", m.name());
            let builder = match self.emits.get(&path) {
                None => None,
                Some(e) => Some(Arc::new(
                    EnvelopeBuilder::new(&self.pool, e, m.input(), m.output())
                        .map_err(|err| BootError::new(format!("events: {path}: {err}")))?,
                )),
            };
            let invalidates = self.invalidates.get(&path).cloned().unwrap_or_default();
            let streaming = m.is_client_streaming() || m.is_server_streaming();
            if streaming && (builder.is_some() || !invalidates.is_empty()) {
                return Err(BootError::new(format!(
                    "registry: {path} is streaming and cannot emit an event"
                )));
            }
            self.methods.insert(
                path,
                MethodRt {
                    client_streaming: m.is_client_streaming(),
                    server_streaming: m.is_server_streaming(),
                    builder,
                    invalidates,
                    types: (m.input(), m.output()),
                },
            );
        }
        self.registered.push(name.to_string());
        let routes = self.routes.take().unwrap_or_default();
        self.routes = Some(routes.add_service(svc));
        Ok(())
    }

    /// An in-process channel into the served router, with its middleware:
    /// compose your own methods through it
    /// (`NoteServiceClient::new(registry.self_channel())`), never by calling
    /// your struct directly, or their events are skipped.
    ///
    /// It is Go's direct `s.self.Method(ctx, req)`: the callee gets the
    /// context you pass UNCHANGED — your incoming metadata, your transaction
    /// (it joins), and whatever you put on it. So pass a `paging::forward`
    /// context only to the storage call that returns the page, never here.
    pub fn self_channel(&self) -> SelfChannel {
        SelfChannel {
            served: self.served.clone(),
        }
    }

    /// A drain hook, run after the server stopped serving and its calls ended,
    /// in the order registered. Its context ends a margin before the drain
    /// budget does (a tenth of it, at most 1 s), and the hook is dropped at the
    /// budget: one that waits on the context to give up has that margin to
    /// report what it cut off and return. A hook that takes the whole of it
    /// leaves the hooks after it only what is left.
    pub fn register_shutdown<F, Fut>(&mut self, f: F)
    where
        F: FnOnce(Ctx) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.shutdowns.push(Box::new(move |ctx| Box::pin(f(ctx))));
    }

    /// The services registered, by full name.
    pub fn registered(&self) -> &[String] {
        &self.registered
    }

    /// The gRPC paths the registered services serve.
    pub fn paths(&self) -> impl Iterator<Item = &str> {
        self.methods.keys().map(String::as_str)
    }

    /// The system-event recorder the served router records its calls with.
    pub(crate) fn set_recorder(&mut self, recorder: Option<Recorder>) {
        self.recorder = recorder;
    }

    pub(crate) fn take_shutdowns(&mut self) -> Vec<ShutdownHook> {
        std::mem::take(&mut self.shutdowns)
    }

    /// The served router: the registered services plus `extra` (health,
    /// reflection), behind the middleware.
    pub(crate) fn finish(
        &mut self,
        dispatcher: Option<Arc<dyn Dispatcher>>,
        remote: Option<RemoteCommits>,
        extra: impl FnOnce(Routes) -> Routes,
    ) -> Served {
        let routes = extra(self.routes.take().unwrap_or_default()).prepare();
        let shared = Arc::new(Shared {
            methods: std::mem::take(&mut self.methods),
            dispatcher,
            remote,
            recorder: self.recorder.clone(),
            draining: AtomicBool::new(false),
            kill: CancellationToken::new(),
            inflight: AtomicUsize::new(0),
            idle: Notify::new(),
        });
        let served = Served { routes, shared };
        let _ = self.served.set(served.clone());
        served
    }
}

/// The served router behind the middleware.
#[derive(Clone)]
pub(crate) struct Served {
    routes: Routes,
    pub(crate) shared: Arc<Shared>,
}

/// `grpc-timeout` as a duration (`<digits><unit>`, units H M S m u n).
pub(crate) fn parse_timeout(v: &HeaderValue) -> Option<Duration> {
    let s = v.to_str().ok()?;
    if s.len() < 2 || s.len() > 9 {
        return None;
    }
    let (digits, unit) = s.split_at(s.len() - 1);
    let n: u64 = digits.parse().ok()?;
    Some(match unit {
        "H" => Duration::from_secs(n * 3600),
        "M" => Duration::from_secs(n * 60),
        "S" => Duration::from_secs(n),
        "m" => Duration::from_millis(n),
        "u" => Duration::from_micros(n),
        "n" => Duration::from_nanos(n),
        _ => return None,
    })
}

/// The message of a unary request or response body: one gRPC frame
/// (uncompressed).
pub(crate) fn frame_message(mut b: Bytes) -> Result<Bytes, String> {
    if b.len() < 5 {
        return Err("no gRPC frame".into());
    }
    if b[0] != 0 {
        return Err("a compressed gRPC frame".into());
    }
    let len = u32::from_be_bytes([b[1], b[2], b[3], b[4]]) as usize;
    b.advance(5);
    if b.len() < len {
        return Err("a truncated gRPC frame".into());
    }
    Ok(b.split_to(len))
}

/// The largest request body an emitting method's middleware reads: one gRPC
/// frame of the codec's 4 MiB message limit (tonic's default, as Go's).
pub(crate) const MAX_EMITTING_REQUEST: usize = 4 * 1024 * 1024 + 5;

/// The status for a request body that could not be read whole: past the
/// limit (RESOURCE_EXHAUSTED, grpc-go's words), or the body's own error.
pub(crate) fn limited_body_status(e: Box<dyn std::error::Error + Send + Sync>) -> Status {
    if e.downcast_ref::<http_body_util::LengthLimitError>()
        .is_some()
    {
        return Status::resource_exhausted(format!(
            "grpc: received message larger than max (more than {} bytes)",
            MAX_EMITTING_REQUEST - 5
        ));
    }
    match e.downcast::<Status>() {
        Ok(st) => *st,
        Err(e) => Status::internal(e.to_string()),
    }
}

/// The request and response messages an event is built from, or why they
/// cannot be read (a compressed or truncated frame).
pub(crate) fn event_frames(
    req: Option<Result<Bytes, String>>,
    resp: Bytes,
) -> Result<(Bytes, Bytes), String> {
    let req = req
        .ok_or_else(|| "the request was not kept".to_string())?
        .map_err(|e| format!("request: {e}"))?;
    let resp = frame_message(resp).map_err(|e| format!("response: {e}"))?;
    Ok((req, resp))
}

pub(crate) fn panic_text(p: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = p.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = p.downcast_ref::<String>() {
        s.clone()
    } else {
        "a panic".into()
    }
}

/// Everything a call holds until its response body ends: the context's
/// cancellation (cancelled when the call ends or the caller goes away), the
/// in-flight count, the server span.
struct CallGuards {
    _cancel: Option<CancelOnDrop>,
    _inflight: Option<InflightGuard>,
    span: Option<ServerSpan>,
}

impl Drop for CallGuards {
    fn drop(&mut self) {
        if let Some(s) = self.span.take() {
            s.end(None);
        }
    }
}

/// The response body of a served call: ends with a status trailer when the
/// call's deadline passes (`DEADLINE_EXCEEDED`) or the drain cancels it
/// (`UNAVAILABLE`) while the body is still being written — a
/// server-streaming method's stream.
///
/// A server stream's messages are produced while the body is polled, after
/// the handler's future returned, so the handler's rules apply here too: a
/// panic in the author's stream is reported and ends the call `INTERNAL`
/// `"<method>: internal error"` (left alone, it would reset the HTTP/2
/// stream, which a client reads as CANCELLED), and a [`crate::user_error`]
/// status the stream ends with leaves prefixed with the method, its marker
/// dropped.
struct ServerBody {
    inner: Body,
    path: String,
    /// The caller's `w17-language`, for a [`crate::user_error`] status.
    language: String,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    kill: Option<Pin<Box<tokio_util::sync::WaitForCancellationFutureOwned>>>,
    ended: bool,
    guards: CallGuards,
    /// The call's system event, finished by the trailers the caller is sent.
    call: Option<Call>,
}

/// The response header a served method's own `UNAVAILABLE` goes out with
/// (Go: `grpcerr.AnsweredHeader`).
pub(crate) const ANSWERED_HEADER: &str = "w17-answered";

/// `st` as the answer of a method that ran: an `UNAVAILABLE` goes out after
/// response headers carrying [`ANSWERED_HEADER`], in the trailers, so a w17
/// client — which replays a trailers-only `UNAVAILABLE`, the shape of a
/// transport failure that reached no handler — does not run the method
/// again after work it may have done. Any other status is trailers-only.
fn answer(st: Status) -> http::Response<Body> {
    if st.code() != tonic::Code::Unavailable {
        return st.into_http();
    }
    let mut resp = http::Response::new(Body::new(StreamBody::new(futures::stream::iter([Ok::<
        _,
        Status,
    >(
        Frame::trailers(status_trailers(st)),
    )]))));
    resp.headers_mut().insert(
        http::header::CONTENT_TYPE,
        HeaderValue::from_static("application/grpc"),
    );
    resp.headers_mut()
        .insert(ANSWERED_HEADER, HeaderValue::from_static("1"));
    resp
}

fn status_trailers(st: Status) -> HeaderMap {
    st.into_http::<()>().into_parts().0.headers
}

impl HttpBody for ServerBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        let r = this.poll_inner(cx);
        if let Some(c) = this.call.as_mut() {
            match &r {
                Poll::Ready(Some(Ok(f))) => {
                    if let Some(d) = f.data_ref() {
                        c.observe_response(d);
                    } else if let Some(t) = f.trailers_ref() {
                        c.finish_trailers(t);
                    }
                }
                Poll::Ready(Some(Err(st))) => c.finish(st.code(), st.message()),
                Poll::Ready(None) => c.finish(
                    tonic::Code::Internal,
                    "server closed the stream without sending trailers",
                ),
                Poll::Pending => {}
            }
        }
        r
    }

    fn is_end_stream(&self) -> bool {
        // A trailers-only answer has an empty body: HTTP/2 must end the
        // stream on its HEADERS frame, or a client reads the status as
        // response headers and waits for trailers.
        self.ended || self.inner.is_end_stream()
    }
}

impl ServerBody {
    fn poll_inner(
        &mut self,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self;
        if this.ended {
            return Poll::Ready(None);
        }
        if let Some(d) = this.deadline.as_mut()
            && d.as_mut().poll(cx).is_ready()
        {
            this.ended = true;
            return Poll::Ready(Some(Ok(Frame::trailers(status_trailers(
                Status::deadline_exceeded("context deadline exceeded"),
            )))));
        }
        if let Some(k) = this.kill.as_mut()
            && k.as_mut().poll(cx).is_ready()
        {
            this.ended = true;
            return Poll::Ready(Some(Ok(Frame::trailers(status_trailers(
                Status::unavailable("server is shutting down"),
            )))));
        }
        let polled = std::panic::catch_unwind(AssertUnwindSafe(|| {
            Pin::new(&mut this.inner).poll_frame(cx)
        }));
        let f = match polled {
            Ok(f) => f,
            Err(p) => {
                observability::report_error(&format!(
                    "PANIC {}: {}",
                    this.path,
                    panic_text(p.as_ref())
                ));
                if let Some(s) = this.guards.span.take() {
                    s.end(Some("panic"));
                }
                this.ended = true;
                return Poll::Ready(Some(Ok(Frame::trailers(status_trailers(
                    Status::internal(format!("{}: internal error", this.path)),
                )))));
            }
        };
        match f {
            Poll::Ready(None) => {
                this.ended = true;
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok(frame))) if frame.is_trailers() => {
                let trailers = frame.into_trailers().unwrap_or_default();
                let Some(st) = Status::from_header_map(&trailers) else {
                    return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
                };
                if st.code() != tonic::Code::Ok
                    && let Some(s) = this.guards.span.take()
                {
                    s.end(Some(st.message()));
                }
                Poll::Ready(Some(Ok(Frame::trailers(
                    match finish_for_user(&st, &this.path, &this.language) {
                        Some(user) => status_trailers(user),
                        None => trailers,
                    },
                ))))
            }
            f => f,
        }
    }
}

/// A request body whose data the call's system event observes as the
/// handler reads it: the message count, and a unary call's message (the
/// frames shared, not copied).
struct TapBody {
    inner: Body,
    tap: Arc<Tap>,
}

impl HttpBody for TapBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        let r = Pin::new(&mut this.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(f))) = &r
            && let Some(d) = f.data_ref()
        {
            this.tap.observe(d);
        }
        r
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// Ends the call's system event with `st` (the status the caller reads).
fn end_call(call: &mut Option<Call>, st: &Status) {
    if let Some(c) = call.as_mut() {
        c.finish(st.code(), st.message());
    }
}

impl Served {
    /// A call from the network.
    pub(crate) async fn serve_wire<B>(self, req: http::Request<B>) -> http::Response<Body>
    where
        B: HttpBody<Data = Bytes> + Send + 'static,
        B::Error: Into<BoxError>,
    {
        self.handle(req.map(Body::new), true).await
    }

    async fn handle(self, mut req: http::Request<Body>, wire: bool) -> http::Response<Body> {
        let path = req.uri().path().to_string();
        let shared = self.shared.clone();
        let Some(method) = shared.methods.get(&path) else {
            // Health, reflection, or a method nobody serves (Unimplemented).
            return self
                .routes
                .oneshot(req)
                .await
                .unwrap_or_else(|e| match e {});
        };
        if wire && shared.draining.load(Ordering::SeqCst) {
            // Shutting down: refuse new work with the one code a client
            // retries elsewhere, rather than start what the drain may cut off.
            return Status::unavailable("server is shutting down").into_http();
        }

        let mut guards = CallGuards {
            _cancel: None,
            _inflight: None,
            span: None,
        };
        let mut deadline: Option<Instant> = None;
        let mut sink: Option<HeaderSink> = None;
        let ctx = if wire {
            let timeout = req.headers().get("grpc-timeout").and_then(parse_timeout);
            deadline = timeout.map(|t| Instant::now() + t);
            let token = CancellationToken::new();
            let clock = CancelClock::default();
            let s: HeaderSink = Arc::new(Mutex::new(Metadata::new()));
            sink = Some(s.clone());
            let ctx = Ctx::served(
                Metadata::from_headers(req.headers()),
                deadline,
                token.clone(),
                clock.clone(),
                &path,
                Some(s),
                method.client_streaming && method.server_streaming,
            );
            guards._cancel = Some(CancelOnDrop::new(token, clock));
            guards._inflight = Some(InflightGuard::enter(&shared));
            let (ctx, span) = observability::start_server_span(ctx, req.headers(), &path);
            guards.span = Some(span);
            req.extensions_mut().insert(ctx.clone());
            ctx
        } else {
            match req.extensions().get::<Ctx>() {
                Some(c) => c.clone(),
                None => {
                    return Status::failed_precondition(
                        "w17_business: a composed call without a context",
                    )
                    .into_http();
                }
            }
        };

        // The call's system event: admitted (the slow overload may refuse
        // it here, before its handler runs), its trace and chain on the
        // context — the handler's own calls carry its span as their parent
        // and its chain with this tier's origin added (`w17-origins`).
        let mut call: Option<Call> = None;
        let mut ctx = ctx;
        if wire && let Some(rec) = &shared.recorder {
            let kind = if method.client_streaming || method.server_streaming {
                Kind::Stream
            } else {
                Kind::Unary
            };
            match rec.begin(&path, kind, &ctx).await {
                Ok(Some(mut c)) => {
                    c.set_types(method.types.0.clone(), method.types.1.clone());
                    ctx = c.handler_ctx(&ctx);
                    req.extensions_mut().insert(ctx.clone());
                    c.set_ctx(ctx.clone());
                    call = Some(c);
                }
                Ok(None) => {}
                Err(st) => {
                    if let Some(s) = guards.span.take() {
                        s.end(Some(st.message()));
                    }
                    return st.into_http();
                }
            }
        }

        let language = crate::i18n::language(&ctx);

        // What ends a call from the network before it answers: its deadline,
        // or the drain cancelling what is still running.
        let cut_off = async {
            if !wire {
                return std::future::pending().await;
            }
            tokio::select! {
                _ = async {
                    match deadline {
                        Some(d) => tokio::time::sleep_until(d.into()).await,
                        None => std::future::pending().await,
                    }
                } => Status::deadline_exceeded("context deadline exceeded"),
                _ = shared.kill.cancelled() => Status::unavailable("server is shutting down"),
            }
        };
        tokio::pin!(cut_off);

        // An emitting method's request is kept: its event is built from it.
        // Reading it is part of the call, bound as the handler is.
        let mut req_msg = None;
        if method.emits() {
            // Bound by the codec's limit, as the generated server would bound
            // it: a larger request is refused before it is held in memory.
            let (parts, body) = req.into_parts();
            let collected = tokio::select! {
                r = http_body_util::Limited::new(body, MAX_EMITTING_REQUEST).collect() => r,
                st = &mut cut_off => {
                    end_call(&mut call, &st);
                    return st.into_http();
                }
            };
            let bytes = match collected {
                Ok(b) => b.to_bytes(),
                Err(e) => {
                    let st = limited_body_status(e);
                    end_call(&mut call, &st);
                    return st.into_http();
                }
            };
            req_msg = Some(frame_message(bytes.clone()));
            if let (Some(c), Some(Ok(m))) = (call.as_mut(), &req_msg) {
                c.set_request(m.clone());
            }
            req = http::Request::from_parts(parts, Body::new(Full::new(bytes)));
        } else if let Some(c) = &call {
            let tap = c.request_tap();
            req = req.map(|inner| Body::new(TapBody { inner, tap }));
        }

        let handler = AssertUnwindSafe(self.routes.clone().oneshot(req)).catch_unwind();
        let outcome = tokio::select! {
            r = handler => r,
            st = &mut cut_off => {
                end_call(&mut call, &st);
                return answer(st);
            }
        };
        let mut resp = match outcome {
            Ok(Ok(resp)) => resp,
            Ok(Err(e)) => match e {},
            Err(p) => {
                observability::report_error(&format!("PANIC {path}: {}", panic_text(p.as_ref())));
                if let Some(s) = guards.span.take() {
                    s.end(Some("panic"));
                }
                let st = Status::internal(format!("{path}: internal error"));
                end_call(&mut call, &st);
                return st.into_http();
            }
        };

        if wire && let Some(st) = Status::from_header_map(resp.headers()) {
            // A trailers-only answer: the handler returned a status.
            if let Some(s) = guards.span.take() {
                s.end(Some(st.message()));
            }
            if let Some(user) = finish_for_user(&st, &path, &language) {
                end_call(&mut call, &user);
                return answer(user);
            }
            if st.code() == tonic::Code::Unavailable {
                end_call(&mut call, &st);
                return answer(st);
            }
        }

        if method.emits() && Status::from_header_map(resp.headers()).is_none() {
            let (parts, body) = resp.into_parts();
            let collected = match body.collect().await {
                Ok(c) => c,
                Err(st) => {
                    end_call(&mut call, &st);
                    return st.into_http();
                }
            };
            let trailers = collected.trailers().cloned();
            let data = collected.to_bytes();
            let ok = trailers
                .as_ref()
                .and_then(|t| t.get("grpc-status"))
                .map(|v| v.as_bytes() == b"0")
                .unwrap_or(false);
            if ok {
                match event_frames(req_msg, data.clone()) {
                    Ok((req_msg, resp_msg)) => {
                        emit(&ctx, &shared, &path, method, req_msg, resp_msg).await;
                    }
                    // Never silent: the call succeeded and its event is lost.
                    Err(why) => observability::report_error(&format!(
                        "eventbus: the event of {path} was not published: {why}"
                    )),
                }
            }
            let mut frames: Vec<Result<Frame<Bytes>, Status>> = vec![Ok(Frame::data(data))];
            if let Some(t) = trailers {
                frames.push(Ok(Frame::trailers(t)));
            }
            resp = http::Response::from_parts(
                parts,
                Body::new(StreamBody::new(futures::stream::iter(frames))),
            );
        }

        if let Some(sink) = sink {
            let md = sink.lock().unwrap_or_else(|e| e.into_inner()).clone();
            if !md.is_empty() {
                // The page position a forwarded storage call reported
                // answers as this method's own.
                set_metadata(resp.headers_mut(), &md);
            }
        }
        if !wire {
            return resp;
        }
        if let Some(st) = Status::from_header_map(resp.headers()) {
            end_call(&mut call, &st);
            return resp;
        }
        resp.map(|inner| {
            Body::new(ServerBody {
                inner,
                path,
                language,
                deadline: deadline.map(|d| Box::pin(tokio::time::sleep_until(d.into()))),
                kill: Some(Box::pin(shared.kill.clone().cancelled_owned())),
                ended: false,
                guards,
                call,
            })
        })
    }
}

/// The Go emit wrapper: after success, publish — or, inside a transaction,
/// park until the root commits (dropped on rollback). A transaction this
/// process opened is settled in process; one another process runs (the
/// request's `w17-tx-id`, and no scope here) is asked of its coordinator.
/// The emit goes first, the invalidates after it, as the Go helper orders
/// them.
///
/// The events are BUILT here, when the method returns, and only their
/// publish waits: a handler owns its request and response until it returns
/// and no longer, so nothing reads them at commit time — the payload is
/// what they held at return.
async fn emit(
    ctx: &Ctx,
    shared: &Arc<Shared>,
    path: &str,
    method: &MethodRt,
    req: Bytes,
    resp: Bytes,
) {
    let dispatcher = shared.dispatcher.clone();
    let what = path.to_string();
    // A delay counts from when the RPC returned, not from the commit the
    // publish may wait for.
    let returned = std::time::SystemTime::now();
    let built = method.builder.as_ref().and_then(|b| {
        match b.build_at(ctx, &req, &resp, returned) {
            Ok((payload, due)) => Some((
                b.emit().channel.clone(),
                b.emit().topic.clone(),
                payload,
                due,
            )),
            // an emit never fails the RPC
            Err(e) => {
                observability::report_error(&format!("eventbus: build the {what} event: {e}"));
                None
            }
        }
    });
    let invalidations: Vec<(String, String, Vec<Vec<u8>>)> = method
        .invalidates
        .iter()
        .map(|inv| {
            (
                inv.channel.clone(),
                inv.topic.clone(),
                events::invalidate_events(inv, ctx),
            )
        })
        .collect();
    let publish: txscope::Hook = Box::pin(async move {
        if let Some((channel, topic, payload, due)) = built {
            events::fire_at(dispatcher.as_deref(), &channel, &topic, payload, due, &what).await;
        }
        for (channel, topic, payloads) in invalidations {
            for payload in payloads {
                events::fire(dispatcher.as_deref(), &channel, &topic, payload, &what).await;
            }
        }
        Ok(())
    });
    match txscope::after_commit(ctx, publish) {
        (Outcome::Deferred, _) => {}
        (Outcome::Discarded, _) => observability::report_error(
            "txregistry: dropped an announcement made after its in-process transaction rolled back",
        ),
        (Outcome::NoScope, Some(hook)) => {
            // No transaction of this process, but the request may have
            // reached it inside one ANOTHER process runs: then the event
            // waits for that commit. The wait is registered before the
            // method answers, and shielded like the publish — a caller that
            // hangs up meanwhile must not take the event with it.
            let remote = shared.remote.clone().zip(RemoteCommits::remote_tx(ctx));
            let ctx = ctx.clone();
            let _ = txscope::shielded(async move {
                let hook = match remote {
                    None => hook,
                    Some((remote, tx_id)) => match remote.defer_remote(&ctx, &tx_id, hook).await {
                        Remote::Now(hook) => hook,
                        Remote::Deferred | Remote::Dropped => return,
                    },
                };
                let _ = hook.await;
            })
            .await;
        }
        (_, Some(hook)) => {
            // The write behind it has landed: a caller that hangs up now must
            // not take the event with it.
            let _ = txscope::shielded(hook).await;
        }
        (_, None) => {}
    }
}

/// The in-process channel [`Registry::self_channel`] returns: a call through
/// it runs the served method with its middleware, the caller's context
/// travelling in the request unchanged.
#[derive(Clone)]
pub struct SelfChannel {
    served: Arc<OnceLock<Served>>,
}

impl tower_service::Service<http::Request<Body>> for SelfChannel {
    type Response = http::Response<Body>;
    type Error = BoxError;
    type Future = BoxFuture<Result<http::Response<Body>, BoxError>>;

    fn poll_ready(&mut self, _cx: &mut TaskContext<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let served = self.served.get().cloned();
        Box::pin(async move {
            if req.extensions().get::<Ctx>().is_none() {
                return Ok(Status::failed_precondition(
                    "w17_business: a call without a context — build the request with ctx.request(msg), so the \
                     caller's principal, deadline and transaction go with it",
                )
                .into_http());
            }
            let Some(served) = served else {
                return Ok(
                    Status::unavailable("w17_business: the server is not serving yet").into_http(),
                );
            };
            Ok(served.handle(req, false).await)
        })
    }
}
