/**
 * Errors that say one thing to an operator and another to a person.
 *
 * The TypeScript twin of `grpcerr.ForUser` (sdk/go/core/grpcerr): the gRPC
 * status carries the OPERATOR's copy, prefixed with the method
 * (`Svc.Method: <dev>`), and a `w17.ErrorDetail{code, message, field}` carries
 * the caller's sentence, which the gateway renders. Encoded as Go encodes it:
 * a `google.rpc.Status` in `grpc-status-details-bin` with the detail packed as
 * `type.googleapis.com/w17.ErrorDetail`.
 *
 * The sentence is a msgid: the English source text, with `{placeholder}`
 * holes the `params` of {@link userError} fill. The detail carries it as `msgid` (and the
 * values as `params`); its `message` is translated for the caller (the
 * request's `w17-language`) against the project's catalogs when the error
 * leaves the handler — see `t` in ./i18n.ts.
 *
 * How the runtime answers an error a handler throws:
 *
 * - a `StatusError` (`userError`'s, or one a storage call threw and the handler
 *   let through) goes out as it is, details included — Go returns a storage
 *   status unchanged too;
 * - an SDK error (`DistxError`, `NoPrincipalError`, `ConfigError`) is a Go
 *   *returned* error: `UNKNOWN` with its message;
 * - anything else is a Go *panic*: reported, and answered `INTERNAL`
 *   `"<method>: internal error"` — the error text never reaches the caller.
 */

import { status as grpcStatus } from "@grpc/grpc-js";
import { create, fromBinary, toBinary, type Message } from "@bufbuild/protobuf";
import { BinaryReader, BinaryWriter, WireType } from "@bufbuild/protobuf/wire";
import { type AnyMessage, getDefaultPool } from "./descriptors.js";
import { substitute } from "./i18n.js";

/** gRPC status codes (grpc-js's enum): `Code.FAILED_PRECONDITION`, … */
export const Code = grpcStatus;
export type Code = grpcStatus;

/**
 * The gRPC status codes under their old name.
 *
 * @deprecated Use {@link Code}. `Status` stays until w17 0.4.
 */
export const Status = Code;
/** @deprecated Use {@link Code}. */
export type Status = Code;

export const STATUS_DETAILS_KEY = "grpc-status-details-bin";
const TYPE_PREFIX = "type.googleapis.com/";

/** One `google.protobuf.Any`. */
export interface PackedAny {
  readonly typeUrl: string;
  readonly value: Uint8Array;
}

/** `google.rpc.Status`, decoded. */
export interface RpcStatus {
  readonly code: number;
  readonly message: string;
  readonly details: readonly PackedAny[];
}

export function encodeRpcStatus(st: RpcStatus): Uint8Array {
  const w = new BinaryWriter();
  if (st.code !== 0) w.tag(1, WireType.Varint).int32(st.code);
  if (st.message) w.tag(2, WireType.LengthDelimited).string(st.message);
  for (const d of st.details) {
    w.tag(3, WireType.LengthDelimited).fork();
    if (d.typeUrl) w.tag(1, WireType.LengthDelimited).string(d.typeUrl);
    if (d.value.length) w.tag(2, WireType.LengthDelimited).bytes(d.value);
    w.join();
  }
  return w.finish();
}

export function decodeRpcStatus(bytes: Uint8Array): RpcStatus {
  const r = new BinaryReader(bytes);
  let code = 0;
  let message = "";
  const details: PackedAny[] = [];
  while (r.pos < r.len) {
    const [no, wt] = r.tag();
    if (no === 1 && wt === WireType.Varint) code = r.int32();
    else if (no === 2 && wt === WireType.LengthDelimited) message = r.string();
    else if (no === 3 && wt === WireType.LengthDelimited) {
      const sub = new BinaryReader(r.bytes());
      let typeUrl = "";
      let value: Uint8Array = new Uint8Array();
      while (sub.pos < sub.len) {
        const [n2, w2] = sub.tag();
        if (n2 === 1 && w2 === WireType.LengthDelimited) typeUrl = sub.string();
        else if (n2 === 2 && w2 === WireType.LengthDelimited) value = sub.bytes();
        else sub.skip(w2);
      }
      details.push({ typeUrl, value });
    } else r.skip(wt);
  }
  return { code, message, details };
}

/** Pack a message as a `google.protobuf.Any`, as Go's `anypb.New`. */
export function pack(msg: Message): PackedAny {
  const schema = getDefaultPool().schema(msg.$typeName);
  return { typeUrl: TYPE_PREFIX + msg.$typeName, value: toBinary(schema, msg) };
}

/** Unpack an Any through the SDK's pool; undefined when its type is unknown here. */
export function unpack(any: PackedAny): AnyMessage | undefined {
  const name = any.typeUrl.slice(any.typeUrl.lastIndexOf("/") + 1);
  const schema = getDefaultPool().registry.getMessage(name);
  if (schema === undefined) return undefined;
  return fromBinary(schema, any.value) as AnyMessage;
}

/**
 * A gRPC status as an error. `message` is the status message; `statusDetails`
 * the raw `google.rpc.Status` from `grpc-status-details-bin`, relayed as
 * received (a detail unknown here may be known downstream).
 */
export class StatusError extends Error {
  override name = "StatusError";
  readonly code: Code;
  readonly statusDetails: Uint8Array | undefined;

  constructor(code: Code, message: string, statusDetails?: Uint8Array) {
    super(message);
    this.code = code;
    this.statusDetails = statusDetails;
  }

  /** The code's name ("FAILED_PRECONDITION"). */
  get codeName(): string {
    return Code[this.code] ?? String(this.code);
  }

  /** The packed details, decoded from `statusDetails`. */
  get details(): readonly PackedAny[] {
    return this.statusDetails ? decodeRpcStatus(this.statusDetails).details : [];
  }
}

/** The `w17.ErrorDetail` (`code`, `message`, `field`, `msgid`, `params`) of `forUser`. */
export function ErrorDetail(init: {
  code?: string;
  message?: string;
  field?: string;
  msgid?: string;
  params?: Record<string, string>;
}): AnyMessage {
  return create(getDefaultPool().schema("w17.ErrorDetail"), init) as AnyMessage;
}

/**
 * A status with a `w17.ErrorDetail`. Build it with {@link userError}.
 *
 * `dev` is the operator's copy; the runtime prefixes it with the method being
 * served (`Svc.Method: dev`) when the error leaves the handler, as Go's
 * `method` argument does.
 */
export class UserError extends StatusError {
  override name = "UserError";
  readonly dev: string;
  readonly detail: AnyMessage;

  constructor(code: Code, dev: string, detail: AnyMessage) {
    super(code, dev, encodeRpcStatus({ code, message: dev, details: [pack(detail)] }));
    this.dev = dev;
    this.detail = detail;
  }
}

function toStatus(code: Code | number | string): Code {
  if (typeof code === "string") {
    const v = (Code as unknown as Record<string, number>)[code.toUpperCase()];
    if (typeof v !== "number") throw new RangeError(`userError: unknown status code ${JSON.stringify(code)}`);
    return v;
  }
  if (Code[code] === undefined) throw new RangeError(`userError: unknown status code ${code}`);
  return code;
}

/** The options of {@link userError}. */
export interface UserErrorOptions {
  /** Values for the msgid's `{placeholder}` holes, substituted after translation. */
  readonly params?: Readonly<Record<string, string>>;
  /** The request field the refusal is about; none when absent. */
  readonly field?: string;
  /** The operator's copy for logs and Sentry; defaults to the msgid with `params` filled in. */
  readonly dev?: string;
}

/**
 * The error a handler throws to refuse with a sentence for a person — one
 * shape in the four SDKs (Go `grpcerr.User`, Python `user_error`, Rust
 * `user_error`):
 *
 *     throw userError(Code.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE",
 *                     "This subscription is not active.");
 *     throw userError(Code.FAILED_PRECONDITION, "PERIOD_LOCKED",
 *                     "Period {period} is already locked.", { params: { period }, field: "period" });
 *
 * `detailCode` is what a client dispatches on, `msgid` the sentence it shows —
 * translated for the caller when the error leaves the handler (write it as a
 * constant, so `w17-business extract` finds it). A value goes in a
 * `{placeholder}` hole filled from `params`, never into the msgid: a new msgid
 * per value is one no catalog can hold. `field` names the request field it is
 * about; `dev`, the operator's copy (the status message, prefixed with the
 * method as it leaves the handler), defaults to the msgid with its params
 * filled in.
 */
export function userError(code: Code | number | string, detailCode: string, msgid: string, opts: UserErrorOptions = {}): UserError {
  const st = toStatus(code);
  const params = { ...(opts.params ?? {}) };
  const sentence = substitute(msgid, params);
  return new UserError(
    st,
    opts.dev ?? sentence,
    ErrorDetail({ code: detailCode, message: sentence, field: opts.field ?? "", msgid, params }),
  );
}

/** The detail code of {@link organizationRequired} (Go's `grpcerr.CodeOrganizationRequired`). */
export const CODE_ORGANIZATION_REQUIRED = "ORGANIZATION_REQUIRED";

/** The sentence of {@link organizationRequired} (Go's `grpcerr.MsgidOrganizationRequired`). */
export const MSGID_ORGANIZATION_REQUIRED =
  "Choose the organization to act in: name it in the W17-Org header (the organization's slug) and try again.";

/**
 * The refusal of a request that names no organization while the permission
 * it needs is held inside one: `FAILED_PRECONDITION` with the detail code
 * `ORGANIZATION_REQUIRED` and its sentence, as Go's
 * `grpcerr.OrganizationRequired`. `dev` is the operator's copy and may name the
 * permission; it defaults to the sentence.
 */
export function organizationRequired(dev?: string): UserError {
  return userError(Code.FAILED_PRECONDITION, CODE_ORGANIZATION_REQUIRED, MSGID_ORGANIZATION_REQUIRED, dev === undefined ? {} : { dev });
}

/**
 * {@link userError} in its 0.2 shape.
 *
 * @deprecated Use `userError(code, detailCode, msgid, { field, dev })`; w17 0.4 removes `forUser`.
 */
export function forUser(
  code: Code | number | string,
  detailCode: string,
  message: string,
  field = "",
  dev?: string,
): UserError {
  return userError(code, detailCode, message, { field, ...(dev === undefined ? {} : { dev }) });
}

/**
 * {@link userError} with `params`, in its 0.2 shape. Since w17 0.3 an absent
 * `dev` is the msgid with its params filled in (it was the bare msgid), as in
 * the other SDKs.
 *
 * @deprecated Use `userError(code, detailCode, msgid, { params, field, dev })`; w17 0.4 removes `forUserWith`.
 */
export function forUserWith(
  code: Code | number | string,
  detailCode: string,
  msgid: string,
  params: Readonly<Record<string, string>>,
  field = "",
  dev?: string,
): UserError {
  return userError(code, detailCode, msgid, { params, field, ...(dev === undefined ? {} : { dev }) });
}

/** The `w17.ErrorDetail` an error carries, or undefined. */
export function errorDetail(err: unknown): AnyMessage | undefined {
  if (err instanceof UserError) return err.detail;
  if (!(err instanceof StatusError)) return undefined;
  for (const d of err.details) {
    if (d.typeUrl.endsWith("/w17.ErrorDetail")) return unpack(d);
  }
  return undefined;
}

// --- google.rpc.ErrorInfo, decoded by hand -----------------------------------
//
// The companion's errors (egress, file storage) carry a google.rpc.ErrorInfo.
// The SDK's descriptor set does not import google/rpc, so it is read here
// from the packed detail: reason = 1, domain = 2, metadata = 3
// (map<string, string>).

export const ERROR_INFO_TYPE = "google.rpc.ErrorInfo";

/** A `google.rpc.ErrorInfo`: why a call failed, machine-readable. */
export interface ErrorInfo {
  readonly domain: string;
  readonly reason: string;
  readonly metadata: Readonly<Record<string, string>>;
}

/** The `google.rpc.ErrorInfo` a `StatusError` carries, or undefined (also for anything that is not one). */
export function errorInfo(err: unknown): ErrorInfo | undefined {
  return errorInfos(err)[0];
}

/**
 * Every `google.rpc.ErrorInfo` a `StatusError` carries, in order (none for
 * anything that is not one). Details that do not decode carry none, and end
 * the walk.
 */
export function errorInfos(err: unknown): ErrorInfo[] {
  const out: ErrorInfo[] = [];
  if (!(err instanceof StatusError)) return out;
  try {
    for (const d of err.details) {
      if (d.typeUrl.slice(d.typeUrl.lastIndexOf("/") + 1) === ERROR_INFO_TYPE) out.push(decodeErrorInfo(d.value));
    }
  } catch {
    // details that do not decode carry no (further) ErrorInfo
  }
  return out;
}

function decodeErrorInfo(bytes: Uint8Array): ErrorInfo {
  const r = new BinaryReader(bytes);
  let reason = "";
  let domain = "";
  const meta: [string, string][] = [];
  while (r.pos < r.len) {
    const [no, wt] = r.tag();
    if (no === 1 && wt === WireType.LengthDelimited) reason = r.string();
    else if (no === 2 && wt === WireType.LengthDelimited) domain = r.string();
    else if (no === 3 && wt === WireType.LengthDelimited) {
      const e = new BinaryReader(r.bytes());
      let k = "";
      let v = "";
      while (e.pos < e.len) {
        const [n2, w2] = e.tag();
        if (n2 === 1 && w2 === WireType.LengthDelimited) k = e.string();
        else if (n2 === 2 && w2 === WireType.LengthDelimited) v = e.string();
        else e.skip(w2);
      }
      meta.push([k, v]);
    } else r.skip(wt);
  }
  return { domain, reason, metadata: Object.fromEntries(meta) };
}
