//! Store aliases: the named stores this tier may open, served by the
//! business companion.
//!
//! A Go business tier opens its aliases through `sdk/go/lib/storage`
//! in-process; this tier calls the same Go code in the companion over
//! `w17.common.stores.W17Stores`, so an object is laid out, named and read
//! back exactly as in Go. Every call names an alias, never a store or a
//! path.
//!
//! ```ignore
//! let invoices = clients.object_alias("invoices")?;
//! let handle = invoices.put_field(&ctx, "app.billing.Invoice.pdf", body).await?; // by placement
//! let report = invoices.put(&ctx, "2026/12/report.pdf", body).await?;             // by name
//! let data = invoices.read(&ctx, &handle).await?;                                 // whole object
//! let mut chunks = invoices.open(&ctx, &handle).await?;                           // streamed
//! let info = invoices.stat(&ctx, &handle).await?;                                 // size, mod_time
//! invoices.delete(&ctx, &handle).await?;                                          // writable only
//!
//! let rates = clients.kv_alias("rates")?;
//! rates.set(&ctx, "eur", b"1.08".to_vec(), SetOptions::ttl(Duration::from_secs(60))).await?;
//! rates.set(&ctx, "usd", b"1.17".to_vec(), SetOptions::default()).await?;   // the alias's default_ttl
//! rates.set(&ctx, "chf", b"0.94".to_vec(), SetOptions::no_expiry()).await?; // kept forever
//! let eur: Option<Vec<u8>> = rates.get(&ctx, "eur").await?;
//! rates.delete(&ctx, "eur").await?;
//! ```
//!
//! An object handle is its key under the store root, byte for byte what a
//! Go tier's handle is. A KV key is the caller's own: the companion reads
//! and writes it under the alias's path. Nothing here is part of a storage
//! transaction: an object put inside one that then rolls back stays.

use std::{
    collections::HashMap,
    fmt,
    sync::Arc,
    time::{Duration, UNIX_EPOCH},
};

use bytes::Bytes;
use futures::{StreamExt, stream::BoxStream};
use tonic::Status;

use crate::{
    BootError,
    channel::{BoxError, CompanionChannel},
    ctx::Ctx,
    errors::error_info,
    files::{self, Failure, PutStream},
    manifest::{
        STORES_SERVICE, StoreAlias, StoreKind, StorePlacement, StoreSection, segment_fault,
    },
    pb::{
        google::protobuf::Duration as PbDuration,
        w17::common::{
            files::put_request::Part as FilesPart,
            stores::{
                DeleteRequest, KvDeleteRequest, KvGetRequest, KvSetRequest, OpenRequest, PutEnd,
                PutHeader, PutRequest, StatRequest, put_header::Target, put_request::Part,
                w17_stores_client::W17StoresClient,
            },
        },
    },
};

pub use crate::files::{Body, FileInfo as ObjectInfo};

pub const SERVICE: &str = STORES_SERVICE;
/// The ErrorInfo domain of the companion's store errors.
pub const DOMAIN: &str = "w17.stores";
/// The size of the chunks a put sends.
pub const CHUNK_SIZE: usize = files::CHUNK_SIZE;

/// True for the companion's "no stored object (or key) is there"
/// (`NOT_FOUND`).
pub fn is_not_found(st: &Status) -> bool {
    error_info(st).is_some_and(|i| i.domain == DOMAIN && i.reason == "NOT_FOUND")
}

/// What a store call failed with.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The companion's status (a refusal, `NOT_FOUND`, a transport
    /// failure), unchanged.
    Status(Status),
    /// The body given to a put failed; nothing was stored.
    Body(BoxError),
    /// Refused by the SDK before anything was sent.
    Refused(String),
}

impl Error {
    /// The companion's status, when that is what failed.
    pub fn status(&self) -> Option<&Status> {
        match self {
            Error::Status(s) => Some(s),
            _ => None,
        }
    }

    /// [`is_not_found`] of the companion's status.
    pub fn is_not_found(&self) -> bool {
        self.status().is_some_and(is_not_found)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Status(s) => f.write_str(s.message()),
            Error::Body(e) => write!(f, "{e}"),
            Error::Refused(m) => f.write_str(m),
        }
    }
}

impl std::error::Error for Error {}

impl From<Error> for Status {
    fn from(e: Error) -> Self {
        match e {
            Error::Status(s) => s,
            Error::Refused(m) => Status::failed_precondition(m),
            Error::Body(e) => Status::internal(format!("stores: the body of a put failed: {e}")),
        }
    }
}

impl From<Status> for Error {
    fn from(s: Status) -> Self {
        Error::Status(s)
    }
}

/// The placement of `field` among `placements`: its full proto name, or
/// `Message.field` when that names exactly one placement.
pub fn resolve_field<'a>(
    field: &str,
    placements: &'a [StorePlacement],
) -> Result<&'a StorePlacement, Error> {
    files::resolve_by(
        field,
        placements,
        |p| &p.field,
        "stores",
        "writes to a store",
    )
    .map_err(Error::Refused)
}

/// The aliases of the manifest's `companion.stores`, on the companion's
/// channel.
#[derive(Clone, Default)]
pub(crate) struct Aliases {
    objects: HashMap<String, ObjectAlias>,
    kvs: HashMap<String, KvAlias>,
}

impl Aliases {
    pub(crate) fn new(channel: &CompanionChannel, section: &StoreSection) -> Self {
        let placements = Arc::new(section.placements.clone());
        let mut out = Aliases::default();
        for a in &section.aliases {
            let client = W17StoresClient::new(channel.with_peer(&a.key));
            match a.kind {
                StoreKind::Object => {
                    out.objects.insert(
                        a.key.clone(),
                        ObjectAlias {
                            client,
                            alias: a.clone(),
                            placements: placements.clone(),
                        },
                    );
                }
                StoreKind::Kv => {
                    out.kvs.insert(
                        a.key.clone(),
                        KvAlias {
                            client,
                            alias: a.clone(),
                        },
                    );
                }
            }
        }
        out
    }

    fn known(&self) -> String {
        let mut have: Vec<String> = self
            .objects
            .keys()
            .map(|k| format!("{k} (object)"))
            .chain(self.kvs.keys().map(|k| format!("{k} (KV)")))
            .collect();
        have.sort();
        if have.is_empty() {
            "none".into()
        } else {
            have.join(", ")
        }
    }

    pub(crate) fn object(&self, key: &str) -> Result<ObjectAlias, BootError> {
        if let Some(a) = self.objects.get(key) {
            return Ok(a.clone());
        }
        if self.kvs.contains_key(key) {
            return Err(BootError::new(format!(
                "clients: store alias {key:?} is a KV alias, not an object alias — open it with kv_alias (have: {})",
                self.known()
            )));
        }
        Err(BootError::new(format!(
            "clients: no store alias {key:?} (have: {})",
            self.known()
        )))
    }

    pub(crate) fn kv(&self, key: &str) -> Result<KvAlias, BootError> {
        if let Some(a) = self.kvs.get(key) {
            return Ok(a.clone());
        }
        if self.objects.contains_key(key) {
            return Err(BootError::new(format!(
                "clients: store alias {key:?} is an object alias, not a KV alias — open it with object_alias \
                 (have: {})",
                self.known()
            )));
        }
        Err(BootError::new(format!(
            "clients: no store alias {key:?} (have: {})",
            self.known()
        )))
    }
}

/// Refuses an object name or handle the companion would refuse: one with a
/// backslash or a control character (a byte below 0x20, or DEL) — what the
/// manifest refuses in a placement's bucket path too.
fn plain_key(alias: &StoreAlias, op: &str, what: &str, value: &str) -> Result<(), Error> {
    if segment_fault(value).is_some() {
        return Err(Error::Refused(format!(
            "stores: {op} on {}: {what} {value:?} has a backslash or a control character",
            alias.key
        )));
    }
    Ok(())
}

fn read_only(alias: &StoreAlias, what: &str) -> Result<(), Error> {
    if alias.writable {
        return Ok(());
    }
    Err(Error::Refused(format!(
        "stores: {what} on {}: this tier only reads this alias",
        alias.key
    )))
}

/// An object alias: objects addressed by handle.
#[derive(Clone)]
pub struct ObjectAlias {
    client: W17StoresClient<CompanionChannel>,
    alias: StoreAlias,
    placements: Arc<Vec<StorePlacement>>,
}

impl ObjectAlias {
    /// The alias's key.
    pub fn key(&self) -> &str {
        &self.alias.key
    }

    /// The alias's path under its store: every handle starts with it.
    pub fn path(&self) -> &str {
        &self.alias.path
    }

    /// True when this tier writes the alias; otherwise it only reads it.
    pub fn writable(&self) -> bool {
        self.alias.writable
    }

    /// Store `body` as a new object of the table field `field` (full proto
    /// name, or `Message.field` when unambiguous), laid out by its placement
    /// on this alias, and return its handle.
    pub async fn put_field(
        &self,
        ctx: &Ctx,
        field: &str,
        body: impl Into<Body>,
    ) -> Result<String, Error> {
        let p = resolve_field(field, &self.placements)?;
        if p.alias != self.alias.key {
            return Err(Error::Refused(format!(
                "stores: {} is stored on alias {}, not on {}",
                p.field, p.alias, self.alias.key
            )));
        }
        read_only(&self.alias, &format!("put {}", p.field))?;
        self.send(ctx, Target::Field(p.field.clone()), body.into())
            .await
    }

    /// Store `body` at `name`, relative to the alias's path
    /// ("2026/12/report.pdf"), replacing an object already there, and
    /// return its handle.
    pub async fn put(&self, ctx: &Ctx, name: &str, body: impl Into<Body>) -> Result<String, Error> {
        read_only(&self.alias, &format!("put {name:?}"))?;
        if name.is_empty() {
            return Err(Error::Refused(format!(
                "stores: put on {}: the name is empty",
                self.alias.key
            )));
        }
        plain_key(&self.alias, "put", "name", name)?;
        self.send(ctx, Target::Name(name.to_string()), body.into())
            .await
    }

    /// The put protocol of `files::FileStore::put`: the header, 64 KiB
    /// chunks, and the end marker that alone commits. A body that fails
    /// (its error is returned as it is, [`Error::Body`]), a cancelled
    /// context or one past its deadline leaves no object behind.
    async fn send(&self, ctx: &Ctx, target: Target, body: Body) -> Result<String, Error> {
        let failed = Arc::new(Failure::default());
        let alias = self.alias.key.clone();
        let mut target = Some(target);
        let requests = PutStream::new(String::new(), body, failed.clone()).map(move |r| {
            let part = match r.part {
                Some(FilesPart::Header(_)) => Part::Header(PutHeader {
                    alias: alias.clone(),
                    target: target.take(),
                }),
                Some(FilesPart::Chunk(c)) => Part::Chunk(c),
                Some(FilesPart::End(e)) => Part::End(PutEnd { size: e.size }),
                None => Part::Chunk(Vec::new()),
            };
            PutRequest { part: Some(part) }
        });
        let mut client = self.client.clone();
        let call = client.put(ctx.request(requests));
        tokio::select! {
            biased;
            _ = failed.notify.notified() => Err(Error::Body(failed.take())),
            r = call => match failed.error.lock().unwrap_or_else(|e| e.into_inner()).take() {
                Some(e) => Err(Error::Body(e)),
                None => r.map(|resp| resp.into_inner().handle).map_err(Error::Status),
            },
        }
    }

    /// The stored object's bytes, as chunks of at most 64 KiB.
    pub async fn open(
        &self,
        ctx: &Ctx,
        handle: &str,
    ) -> Result<BoxStream<'static, Result<Bytes, Status>>, Error> {
        self.open_as(ctx, "open", handle).await
    }

    async fn open_as(
        &self,
        ctx: &Ctx,
        op: &str,
        handle: &str,
    ) -> Result<BoxStream<'static, Result<Bytes, Status>>, Error> {
        plain_key(&self.alias, op, "handle", handle)?;
        let req = OpenRequest {
            alias: self.alias.key.clone(),
            handle: handle.to_string(),
        };
        let stream = self
            .client
            .clone()
            .open(ctx.request(req))
            .await?
            .into_inner();
        Ok(stream
            .filter_map(|r| async move {
                match r {
                    Ok(m) if m.chunk.is_empty() => None,
                    Ok(m) => Some(Ok(Bytes::from(m.chunk))),
                    Err(e) => Some(Err(e)),
                }
            })
            .boxed())
    }

    /// The whole stored object, in memory.
    pub async fn read(&self, ctx: &Ctx, handle: &str) -> Result<Vec<u8>, Error> {
        let mut s = self.open_as(ctx, "read", handle).await?;
        let mut out = Vec::new();
        while let Some(c) = s.next().await {
            out.extend_from_slice(&c?);
        }
        Ok(out)
    }

    /// The stored object's size and modification time.
    pub async fn stat(&self, ctx: &Ctx, handle: &str) -> Result<ObjectInfo, Error> {
        plain_key(&self.alias, "stat", "handle", handle)?;
        let req = StatRequest {
            alias: self.alias.key.clone(),
            handle: handle.to_string(),
        };
        let r = self
            .client
            .clone()
            .stat(ctx.request(req))
            .await?
            .into_inner();
        let mod_time = r
            .mod_time
            .map(|t| {
                UNIX_EPOCH
                    + Duration::from_secs(t.seconds.max(0) as u64)
                    + Duration::from_nanos(t.nanos.max(0) as u64)
            })
            .unwrap_or(UNIX_EPOCH);
        Ok(ObjectInfo {
            size: r.size.max(0) as u64,
            mod_time,
        })
    }

    /// Remove a stored object; a missing one is not an error.
    pub async fn delete(&self, ctx: &Ctx, handle: &str) -> Result<(), Error> {
        read_only(&self.alias, "delete")?;
        plain_key(&self.alias, "delete", "handle", handle)?;
        let req = DeleteRequest {
            alias: self.alias.key.clone(),
            handle: handle.to_string(),
        };
        self.client.clone().delete(ctx.request(req)).await?;
        Ok(())
    }
}

/// How [`KvAlias::set`] expires a key. The default is the alias's
/// `default_ttl` (the companion answers `TTL_REQUIRED` when it has none);
/// [`SetOptions::ttl`] gives the key its own expiry, which must be
/// positive; [`SetOptions::no_expiry`] keeps it forever. A ttl together
/// with `no_expiry` is refused before anything is sent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetOptions {
    /// The key's own expiry, instead of the alias's default.
    pub ttl: Option<Duration>,
    /// Keep the key forever.
    pub no_expiry: bool,
}

impl SetOptions {
    /// The key expires after `d` (positive).
    pub fn ttl(d: Duration) -> Self {
        SetOptions {
            ttl: Some(d),
            no_expiry: false,
        }
    }

    /// The key never expires.
    pub fn no_expiry() -> Self {
        SetOptions {
            ttl: None,
            no_expiry: true,
        }
    }
}

/// A KV alias: keys with values and expiries.
#[derive(Clone)]
pub struct KvAlias {
    client: W17StoresClient<CompanionChannel>,
    alias: StoreAlias,
}

impl KvAlias {
    /// The alias's key.
    pub fn key(&self) -> &str {
        &self.alias.key
    }

    /// True when this tier writes the alias; otherwise it only reads it.
    pub fn writable(&self) -> bool {
        self.alias.writable
    }

    /// The expiry a [`KvAlias::set`] with [`SetOptions::default`] gets;
    /// `None` when the alias has none (such a set needs a ttl or
    /// `no_expiry`).
    pub fn default_ttl(&self) -> Option<Duration> {
        (self.alias.default_ttl_ms != 0).then(|| Duration::from_millis(self.alias.default_ttl_ms))
    }

    /// The value of `key`; `None` when it is not there (or expired).
    pub async fn get(&self, ctx: &Ctx, key: &str) -> Result<Option<Vec<u8>>, Error> {
        let req = KvGetRequest {
            alias: self.alias.key.clone(),
            key: key.to_string(),
        };
        let r = self
            .client
            .clone()
            .kv_get(ctx.request(req))
            .await?
            .into_inner();
        Ok(r.found.then_some(r.value))
    }

    /// Write `value` at `key`, expiring as `opts` says:
    /// [`SetOptions::default()`] applies the alias's default (the companion
    /// answers `TTL_REQUIRED` when it has none), [`SetOptions::ttl`] the
    /// key's own, [`SetOptions::no_expiry`] keeps it forever. A ttl together
    /// with `no_expiry`, or a zero ttl, is refused before anything is sent.
    pub async fn set(
        &self,
        ctx: &Ctx,
        key: &str,
        value: impl Into<Vec<u8>>,
        opts: SetOptions,
    ) -> Result<(), Error> {
        let SetOptions { ttl, no_expiry } = opts;
        read_only(&self.alias, "set")?;
        if ttl.is_some() && no_expiry {
            return Err(Error::Refused(format!(
                "stores: set on {}: a ttl and no_expiry exclude each other",
                self.alias.key
            )));
        }
        let ttl = match ttl {
            None => None,
            Some(d) if d.is_zero() => {
                return Err(Error::Refused(format!(
                    "stores: set on {}: the ttl must be positive",
                    self.alias.key
                )));
            }
            Some(d) => Some(PbDuration {
                seconds: i64::try_from(d.as_secs()).map_err(|_| {
                    Error::Refused(format!(
                        "stores: set on {}: the ttl {d:?} is too long",
                        self.alias.key
                    ))
                })?,
                nanos: d.subsec_nanos() as i32,
            }),
        };
        let req = KvSetRequest {
            alias: self.alias.key.clone(),
            key: key.to_string(),
            value: value.into(),
            ttl,
            no_expiry,
        };
        self.client.clone().kv_set(ctx.request(req)).await?;
        Ok(())
    }

    /// Remove `key`; a missing one is not an error.
    pub async fn delete(&self, ctx: &Ctx, key: &str) -> Result<(), Error> {
        read_only(&self.alias, "delete")?;
        let req = KvDeleteRequest {
            alias: self.alias.key.clone(),
            key: key.to_string(),
        };
        self.client.clone().kv_delete(ctx.request(req)).await?;
        Ok(())
    }
}
