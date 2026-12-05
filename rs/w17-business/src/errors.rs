//! Errors that say one thing to an operator and another to a person.
//!
//! The Rust twin of `grpcerr.User` (sdk/go/core/grpcerr): the gRPC status
//! carries the OPERATOR's copy, prefixed with the method (`Svc.Method:
//! <dev>`) when it leaves the handler, and a `w17.ErrorDetail{code, message,
//! field, msgid, params}` carries the caller's sentence — its msgid, and the
//! message translated into the caller's language as it leaves the handler
//! (see [`crate::i18n`]) — which the gateway renders. Encoded
//! as Go encodes it: a `google.rpc.Status` in `grpc-status-details-bin` with
//! the detail packed as `type.googleapis.com/w17.ErrorDetail`.
//!
//! How the runtime answers what a handler returns:
//!
//! - a `Status` goes out as it is, details included — [`user_error`]'s (with
//!   the method prefix), or one a storage or companion call returned that
//!   the handler let through, as a Go handler returns `err` unchanged;
//! - the SDK's own errors ([`crate::distx::Error`],
//!   [`crate::principal::NoPrincipalError`], [`crate::config::ConfigError`])
//!   convert into `UNKNOWN` with their message — a Go *returned* error;
//! - a panic is a Go panic: reported, and answered `INTERNAL`
//!   `"<method>: internal error"`; its text never reaches the caller.

use bytes::Bytes;
use prost::Message as _;
use tonic::{Code, Status, metadata::MetadataMap};

use crate::pb::{google::protobuf::Any, w17::ErrorDetail};

const TYPE_PREFIX: &str = "type.googleapis.com/";

/// The status metadata key that marks a [`user_error`] status for the server
/// middleware, which prefixes its message with the method and drops the
/// key. Never sent on the wire.
pub(crate) const FOR_USER_MARKER: &str = "x-w17-sdk-for-user";

/// `google.rpc.Status` bytes.
pub(crate) fn encode_rpc_status(code: Code, message: &str, details: Vec<Any>) -> Bytes {
    tonic_types::pb::Status {
        code: code as i32,
        message: message.to_string(),
        details,
    }
    .encode_to_vec()
    .into()
}

/// The packed details a status carries, decoded from
/// `grpc-status-details-bin`; empty when there are none or they do not
/// decode.
pub(crate) fn status_details(st: &Status) -> Vec<Any> {
    if st.details().is_empty() {
        return Vec::new();
    }
    tonic_types::pb::Status::decode(st.details())
        .map(|s| s.details)
        .unwrap_or_default()
}

/// The detail code of [`organization_required`]: the request names no
/// organization while the permission it needs is held inside one (Go's
/// `grpcerr.CodeOrganizationRequired`).
pub const CODE_ORGANIZATION_REQUIRED: &str = "ORGANIZATION_REQUIRED";

/// The sentence of [`organization_required`] (Go's
/// `grpcerr.MsgidOrganizationRequired`, harvested into every project's
/// catalogs with the rest of the SDK's vocabulary).
pub const MSGID_ORGANIZATION_REQUIRED: &str = "Choose the organization to act in: name it in the W17-Org header (the organization's slug) and try again.";

/// A refusal for a person, built by [`user_error`]: the status a handler
/// returns, once converted (`.into()`, `?`, or [`UserError::into_status`]).
///
/// ```ignore
/// return Err(user_error(Code::FailedPrecondition, "PERIOD_LOCKED",
///                       "Period {period} is already locked.")
///     .param("period", &period)
///     .field("period")
///     .into());
/// ```
///
/// `detail_code` is what a client dispatches on; `msgid` the sentence it
/// shows — the runtime translates it into the caller's language
/// (`w17-language`) from the project's catalogs when the status leaves the
/// handler, falling back to the sentence as written. A value the sentence
/// names goes in a `{placeholder}` filled by [`UserError::param`] /
/// [`UserError::params`] after translation, so one catalog entry serves every
/// value. [`UserError::field`] names the request field it is about;
/// [`UserError::dev`] the operator's copy for logs and Sentry, which defaults
/// to the msgid with its params filled in. Write the msgid as a literal or a
/// `const`, so `w17-business-extract` can put it in the catalogs.
///
/// The same shape as Go's `grpcerr.User(ctx, code, detailCode, msgid,
/// WithParams(…), WithField(…), WithDev(…))`, Python's
/// `user_error(code, detail_code, msgid, params=, field=, dev=)` and
/// TypeScript's `userError(code, detailCode, msgid, { params, field, dev })`.
#[derive(Clone, Debug)]
#[must_use = "a UserError does nothing until it is returned as a Status"]
pub struct UserError {
    code: Code,
    detail_code: String,
    msgid: String,
    params: Vec<(String, String)>,
    field: String,
    dev: Option<String>,
}

/// A refusal for a person: see [`UserError`].
pub fn user_error(code: Code, detail_code: &str, msgid: &str) -> UserError {
    UserError {
        code,
        detail_code: detail_code.to_string(),
        msgid: msgid.to_string(),
        params: Vec::new(),
        field: String::new(),
        dev: None,
    }
}

/// The gate's refusal of a request that names no organization while the
/// permission it needs is held inside one: `FAILED_PRECONDITION`,
/// [`CODE_ORGANIZATION_REQUIRED`], [`MSGID_ORGANIZATION_REQUIRED`]. Go's
/// `grpcerr.OrganizationRequired`; `.dev(…)` may name the permission for the
/// operator.
pub fn organization_required() -> UserError {
    user_error(
        Code::FailedPrecondition,
        CODE_ORGANIZATION_REQUIRED,
        MSGID_ORGANIZATION_REQUIRED,
    )
}

impl UserError {
    /// The value of the msgid's `{name}` placeholder.
    pub fn param(mut self, name: &str, value: impl Into<String>) -> Self {
        let value = value.into();
        match self.params.iter_mut().find(|(k, _)| k == name) {
            Some(p) => p.1 = value,
            None => self.params.push((name.to_string(), value)),
        }
        self
    }

    /// Several placeholder values at once.
    pub fn params(mut self, params: &[(&str, &str)]) -> Self {
        for (k, v) in params {
            self = self.param(k, *v);
        }
        self
    }

    /// The request field the refusal is about.
    pub fn field(mut self, field: &str) -> Self {
        self.field = field.to_string();
        self
    }

    /// The operator's copy (the status message), apart from the sentence.
    pub fn dev(mut self, dev: impl Into<String>) -> Self {
        self.dev = Some(dev.into());
        self
    }

    /// The status a handler returns.
    pub fn into_status(self) -> Status {
        let params: Vec<(&str, &str)> = self
            .params
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        let dev = match &self.dev {
            Some(d) => d.clone(),
            None => crate::i18n::substitute(&self.msgid, &params),
        };
        for_caller(
            self.code,
            &self.detail_code,
            &self.msgid,
            &params,
            &self.field,
            &dev,
        )
    }
}

impl From<UserError> for Status {
    fn from(e: UserError) -> Self {
        e.into_status()
    }
}

/// The status a handler returns to refuse with a sentence for a person;
/// the operator's copy is `message`.
#[deprecated(
    since = "0.3.0",
    note = "use user_error(code, detail_code, msgid).field(field).into()"
)]
pub fn for_user(code: Code, detail_code: &str, message: &str, field: &str) -> Status {
    user_error(code, detail_code, message).field(field).into()
}

/// `for_user` with the operator's copy `dev`.
#[deprecated(
    since = "0.3.0",
    note = "use user_error(code, detail_code, msgid).field(field).dev(dev).into()"
)]
pub fn for_user_dev(
    code: Code,
    detail_code: &str,
    message: &str,
    field: &str,
    dev: &str,
) -> Status {
    user_error(code, detail_code, message)
        .field(field)
        .dev(dev)
        .into()
}

/// `for_user` for a sentence with `{placeholder}` values.
#[deprecated(
    since = "0.3.0",
    note = "use user_error(code, detail_code, msgid).params(params).field(field).into()"
)]
pub fn for_user_with(
    code: Code,
    detail_code: &str,
    msgid: &str,
    params: &[(&str, &str)],
    field: &str,
) -> Status {
    user_error(code, detail_code, msgid)
        .params(params)
        .field(field)
        .into()
}

/// The status of a refusal for a person: `w17.ErrorDetail{code, message,
/// field, msgid, params}`, `message` untranslated until the server
/// translates it for the caller ([`finish_for_user`]).
fn for_caller(
    code: Code,
    detail_code: &str,
    msgid: &str,
    params: &[(&str, &str)],
    field: &str,
    dev: &str,
) -> Status {
    let detail = ErrorDetail {
        code: detail_code.to_string(),
        message: crate::i18n::substitute(msgid, params),
        field: field.to_string(),
        msgid: msgid.to_string(),
        params: params
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
    };
    let any = Any {
        type_url: format!("{TYPE_PREFIX}w17.ErrorDetail"),
        value: detail.encode_to_vec(),
    };
    let mut md = MetadataMap::new();
    md.insert(
        FOR_USER_MARKER,
        tonic::metadata::MetadataValue::from_static("1"),
    );
    Status::with_details_and_metadata(code, dev, encode_rpc_status(code, dev, vec![any]), md)
}

/// The `w17.ErrorDetail` a status carries, if any.
pub fn error_detail(st: &Status) -> Option<ErrorDetail> {
    status_details(st)
        .into_iter()
        .find(|d| d.type_url.ends_with("/w17.ErrorDetail"))
        .and_then(|d| ErrorDetail::decode(d.value.as_slice()).ok())
}

/// A `google.rpc.ErrorInfo`: why a call failed, machine-readable. The
/// companion's errors (egress, file storage) carry one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ErrorInfo {
    pub domain: String,
    pub reason: String,
    pub metadata: std::collections::BTreeMap<String, String>,
}

/// Every `google.rpc.ErrorInfo` a status carries, in order; one that does
/// not decode is skipped.
pub(crate) fn error_infos(st: &Status) -> Vec<ErrorInfo> {
    status_details(st)
        .into_iter()
        .filter(|d| d.type_url.rsplit('/').next() == Some("google.rpc.ErrorInfo"))
        .filter_map(|d| tonic_types::pb::ErrorInfo::decode(d.value.as_slice()).ok())
        .map(|i| ErrorInfo {
            domain: i.domain,
            reason: i.reason,
            metadata: i.metadata.into_iter().collect(),
        })
        .collect()
}

/// The `google.rpc.ErrorInfo` a status carries, if any.
pub fn error_info(st: &Status) -> Option<ErrorInfo> {
    status_details(st)
        .into_iter()
        .find(|d| d.type_url.rsplit('/').next() == Some("google.rpc.ErrorInfo"))
        .and_then(|d| tonic_types::pb::ErrorInfo::decode(d.value.as_slice()).ok())
        .map(|i| ErrorInfo {
            domain: i.domain,
            reason: i.reason,
            metadata: i.metadata.into_iter().collect(),
        })
}

/// "/pkg.Svc/Method" → "Svc.Method", Go's `method` prefix.
pub(crate) fn short_method(path: &str) -> String {
    let p = path.trim_start_matches('/');
    let (svc, method) = p.split_once('/').unwrap_or((p, ""));
    let svc = svc.rsplit('.').next().unwrap_or(svc);
    if method.is_empty() {
        svc.to_string()
    } else {
        format!("{svc}.{method}")
    }
}

/// A [`user_error`] status as it leaves `path`'s handler for a caller whose
/// language is `language` (a `w17-language` value): the message prefixed
/// with the method (also inside its details), the `w17.ErrorDetail`'s
/// message translated from its msgid, the marker dropped. `None` for any
/// other status.
pub(crate) fn finish_for_user(st: &Status, path: &str, language: &str) -> Option<Status> {
    st.metadata().get(FOR_USER_MARKER)?;
    let prefix = format!("{}: ", short_method(path));
    let msg = if st.message().starts_with(&prefix) {
        st.message().to_string()
    } else {
        format!("{prefix}{}", st.message())
    };
    let mut md = st.metadata().clone();
    md.remove(FOR_USER_MARKER);
    let details = status_details(st)
        .into_iter()
        .map(|d| translate_detail(d, language))
        .collect();
    let details = encode_rpc_status(st.code(), &msg, details);
    Some(Status::with_details_and_metadata(
        st.code(),
        msg,
        details,
        md,
    ))
}

/// A packed `w17.ErrorDetail` with its message translated from its msgid;
/// any other detail, or one with no msgid, as it is.
fn translate_detail(d: Any, language: &str) -> Any {
    if !d.type_url.ends_with("/w17.ErrorDetail") {
        return d;
    }
    let Ok(mut detail) = ErrorDetail::decode(d.value.as_slice()) else {
        return d;
    };
    if detail.msgid.is_empty() {
        return d;
    }
    let params: Vec<(&str, &str)> = detail
        .params
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    detail.message = crate::i18n::t_in(language, &detail.msgid, &params);
    Any {
        type_url: d.type_url,
        value: detail.encode_to_vec(),
    }
}
