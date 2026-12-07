/**
 * w17 business SDK for TypeScript (Node 24).
 *
 * Serves a domain's business tier from what codegen wrote — `descriptors.binpb`
 * and `w17-business.json` — with sdk/go's semantics: header forwarding,
 * distributed transactions, events after commit, `w17.ErrorDetail` errors.
 *
 * The project provides one function, in `<register.path>/w17.ts`:
 *
 *     export function registerBusiness(cfg, registry, clients) {
 *       registry.register("notes.v1.NoteService", new NoteService(cfg, registry, clients));
 *     }
 *
 * and the handler methods, named exactly as the RPCs, each taking the context
 * first: `async CreateNote(ctx, req)`. Pass `ctx` on to every call.
 */

// The namespaces are curated (./api/): the runtime's own wiring — event
// publishers, the transaction scope, the status codec, test hooks — is not
// part of the API.
export * as distx from "./api/distx.js";
export * as egress from "./egress.js";
export * as files from "./api/files.js";
export * as i18n from "./api/i18n.js";
export * as paging from "./api/paging.js";
export * as principal from "./principal.js";
export * as stores from "./api/stores.js";
export * as sysevents from "./api/sysevents.js";
export * as observability from "./api/observability.js";

export { Clients, App, BootError } from "./runtime.js";
export { CompanionConn, Conn, ServiceClient, TxCoordinator, TxOutcome, type CallOptions } from "./client.js";
export { Config, ConfigError } from "./config.js";
export { Context, CtxError, Metadata, background, type ContextInit, type MetadataInit } from "./context.js";
export { Pool, getDefaultPool, type AnyMessage, type MessageType, type MethodInfo } from "./descriptors.js";
export { Outcome, onCommit } from "./distx.js";
export {
  CODE_ORGANIZATION_REQUIRED,
  Code,
  ErrorDetail,
  MSGID_ORGANIZATION_REQUIRED,
  Status,
  StatusError,
  UserError,
  type UserErrorOptions,
  errorDetail,
  errorInfo,
  forUser,
  forUserWith,
  organizationRequired,
  userError,
  type ErrorInfo,
} from "./errors.js";
export { t } from "./i18n.js";
export { FileRefusedError, FileStore, type FileInfo } from "./files.js";
export { KvAlias, ObjectAlias, StoreRefusedError, type SetOptions } from "./stores.js";
export { Secret } from "./secrets.js";
export { Registry, RegistrationError, Served, type ShutdownHook } from "./server.js";
export { load as loadManifest, type Manifest, ManifestError } from "./manifest.js";
