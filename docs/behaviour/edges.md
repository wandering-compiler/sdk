# Edges and traffic

Everything between a caller and a generated service's handlers, plus the outgoing side of a
service: the REST gateway runtime, the per-client rate limiter, the MCP proxy runtime, the
w17 JSON dialect, the gRPC dial helpers, the database-error mapper, the egress JSON codec and
DPoP proof of possession.
Packages: `go/lib/restgw` (with `go/lib/restgw/dpopgw`), `go/lib/ratelimit`, `go/lib/mcp`, `go/lib/protojsonx`,
`go/lib/grpcclient` (dial side; server TLS is in [server.md](server.md)), `go/lib/egress/wire`,
`go/core/grpcerr` (with `go/core/grpcerr/dialect`), `go/core/grpcx`, `go/lib/dpop` (with
`go/lib/dpop/dpopclient` and `go/lib/dpop/dpopstore`), `go/lib/oauthas` (the OAuth authorization-server
wire), `go/lib/egress` (the egress client runtime), `go/lib/frontendserve` (a static frontend's
bundle, served by its gateway), `go/lib/ssr` and `go/lib/ssr/moejs` (its pages rendered for bots);
the TypeScript DPoP client is `ts/dpop` (`@w17/dpop`), the admin runtime's use of it is in
`ts/admin-runtime`, and the server-rendering packages are `ts/ssr`, `ts/ssr-react`, `ts/ssr-vue` and `ts/ssr-svelte`.

Much of the gateway's behaviour is decided by the generated code that calls these helpers:
which middleware is mounted and in which order, which routes skip authentication, and whether a
stream is wrapped in the re-authentication watchdog. Where a guarantee depends on that wiring it
is stated as a contract the caller must honour.

## Request path

The middleware order the helpers are designed for, outermost first. Generated `main.go`
assembles this chain; the SDK does not.

```
http.Server
 └─ secheaders.Middleware                     security response headers on every answer (E45)
  └─ envgate.MiddlewareScope                  the environment's basic auth, off unless set (E47)
     ├─ /healthz: HealthHandler                outside the API chain
     ├─ OAuth authorization-server wire        outside the API chain (E43)
     └─ RecoverPanicMiddleware
         └─ ClientAddrMiddleware              client address + host behind the trusted proxies
             └─ AudienceContextMiddleware     gateway stamps on outgoing metadata (outside the scrub)
                 └─ StripReservedHeadersMiddleware    drops X-W17-Credential
                     └─ CORSMiddleware                preflight answered here (204)
                         └─ ObservabilityMiddleware   otelhttp span + request id
                             └─ MetadataPropagation → MetadataRename → MetadataDefaultStamp
                                 └─ API router (lib/httproute)
                                     ├─ per-RPC handler: [AdmitPublic (Methods.For)] → [WithURLCredential / WithOrgFromPath]
                                     │      → [dpopgw.Gate.Middleware] → AuthFunc (optionally CachedAuthFunc,
                                     │        or dpopgw.CachedAuthFunc behind the gate) → SetUserMetadata
                                     │        [+ SetDeviceMetadata] → scopes
                                     │      → DecodeRequest → backend gRPC (grpcclient.Dial conn)
                                     │      → WriteResponse / WriteGRPCErrorCtx
                                     ├─ SSE / WS handlers: [AdmitPublicStreamOf] → auth → WatchStreamAuth
                                     │      (DPoP: dpopgw.NewWSAuth → dpopgw.WatchStreamBinding)
                                     ├─ /w17-events: RequireAuth(NewWSAuth(...)) → WatchStreamAuth → HandleW17Events
                                     ├─ ticket issuer (POST): NewTicketIssuer (per-address share, E16.11)
                                     └─ downloads: auth → ServeDownload
```

Outgoing: `grpcclient.Dial` (gateway → backend) and `grpcx.DialOpts` + `grpcx.Pool` (business
tier → storage or other domains; adds the principal relay interceptors).

## Features

| ID | Feature | Code |
|---|---|---|
| E1 | Request decoding and wire-format negotiation | `go/lib/restgw/json.go`, `go/lib/restgw/negotiate.go` — `DecodeRequest`, `WriteResponse` |
| E2 | The w17 JSON dialect | `go/lib/restgw/json.go`, `aliases.go`, `jsoncodec.go` — `Marshaller`, `RegisterJSONMarshaler` |
| E3 | Error envelope and gRPC → HTTP mapping | `go/lib/restgw/errors.go` — `WriteGRPCErrorCtx` |
| E4 | Gateway-own refusals | `go/lib/restgw/refusal.go` — `WriteRefusal`, `WriteBadInput` |
| E5 | Authentication hook and principal threading | `go/lib/restgw/auth.go` — `MakeAuthFunc`, `RequireAuth`, `SetUserMetadata`; `authcontext.go` — `ClientAddrMiddleware`, `WithAuthMethod`, `AudienceContextMiddleware` |
| E6 | Auth result cache | `go/lib/restgw/auth.go`, `authlookupcache.go` — `CachedAuthFunc`, `AuthLookupCache` |
| E7 | URL-carried credentials and reserved-header scrub | `go/lib/restgw/url_credential.go` — `WithURLCredential`, `StripReservedHeadersMiddleware` |
| E8 | Organization from the path | `go/lib/restgw/org_from_path.go` — `WithOrgFromPath` |
| E9 | Data-scope key helpers | `go/lib/restgw/scope.go` — `ScopeKey` |
| E10 | Header → metadata propagation, rename, default stamp | `go/lib/restgw/metadata_propagation.go`, `metadata_rename.go` |
| E11 | Request id, tracing, metrics | `go/lib/restgw/request_id.go`, `otel.go` — `ObservabilityMiddleware` |
| E12 | CORS | `go/lib/restgw/cors.go` — `CORSMiddleware` |
| E13 | HTTP panic recovery | `go/lib/restgw/recover.go` — `RecoverPanicMiddleware` |
| E14 | Per-RPC SSE helpers | `go/lib/restgw/streaming.go` — `WriteSSEHeaders`, `WriteSSEEvent` |
| E15 | WebSocket helpers | `go/lib/restgw/streaming.go` — `AcceptWebSocket`, `WSReadProto` |
| E16 | Browser stream auth: tickets | `go/lib/restgw/ws_auth.go`, `ticket.go` — `NewWSAuth`, `NewTicketIssuer`, `MemoryTicketStore` |
| E17 | Stream re-authentication watchdog | `go/lib/restgw/stream_reauth.go` — `WatchStreamAuth` |
| E18 | The reserved `w17-events` channel | `go/lib/restgw/w17events.go`, `w17events_eventbus.go` — `HandleW17Events`, `EventbusEventSource` |
| E19 | Public-method rate-limit adapters | `go/lib/restgw/publiclimit.go` — `AdmitPublic`, `AdmitPublicStream`, `AdmitPublicStreamOf`, `NonceChallenge` |
| E20 | Multipart uploads | `go/lib/restgw/upload.go` — `ProcessFilePart`, `RollbackUploads` |
| E21 | Downloads | `go/lib/restgw/download.go` — `ServeDownload`, `BuildDownloadURL`; `variant_render.go`, `variant_queue.go` — image variants |
| E22 | Browser redirects | `go/lib/restgw/browserredirect.go` — `WriteBrowserRedirect` |
| E23 | Pagination links | `go/lib/restgw/pagination.go` |
| E24 | Query-string enum parsing | `go/lib/restgw/queryenum.go` — `SetEnumField` |
| E25 | Health handler | `go/lib/restgw` — `HealthHandler` |
| E26 | Per-client rate limiter | `go/lib/ratelimit/ratelimit.go` — `Limiter`, `FromEnv`, `FromEnvScope`; `methods.go` — `NewMethods`, `Methods` |
| E27 | MCP server and transports | `go/lib/mcp/server.go` — `NewServer`, `ServeStreamableHTTP`, `CallUnary`; `sessions.go` — `SetSessionLimits` |
| E28 | MCP auth translation, permission gating and protected resource | `go/lib/mcp/auth.go`, `server.go`, `resource.go` — `DefaultAuthFunc`, `SetPermResolver`, `SetToolPerm`, `SetResourceServer` |
| E29 | Oneof collapse and expand | `go/lib/protojsonx/oneof.go` — `ExpandOneofs` |
| E30 | Client dial | `go/lib/grpcclient/grpcclient.go` — `Dial`, `TLSDialOption` |
| E31 | Inter-tier dial options and principal relay | `go/core/grpcx/dial.go` — `DialOpts`, `InternalTLSEnabled` |
| E32 | Connection pool | `go/core/grpcx/pool.go` — `Pool`, `Connect`, `ConnectScaled` |
| E33 | Database error → gRPC status | `go/core/grpcerr/gen/wrap.go`, `go/core/grpcerr/dialect` — `Wrap`, `RecoverPanic`; `go/core/grpcerr/grpcerr.go` — `User` |
| E34 | Egress JSON and form codec | `go/lib/egress/wire` — `plan.go`, `marshal.go`, `unmarshal.go`, `form.go`, `union.go` |
| E35 | DPoP proofs and verifier | `go/lib/dpop` — `Verifier`, `NewProof`, `Thumbprint`, `HMACNonces`, `MemoryJTIStore` |
| E36 | DPoP client helpers | `go/lib/dpop/dpopclient` — `Transport`, `Credentials`, `Refusal` |
| E37 | DPoP at the REST edge | `go/lib/restgw/dpopgw` — `Gate`, `CachedAuthFunc`, `CachedAuthFuncWithPossession`, `NewWSAuth`, `WatchStreamBinding`; `go/lib/restgw` — `CachedAuthFuncWithDecision`, `WithDPoPCORS` |
| E38 | Shared DPoP replay stores | `go/lib/dpop/dpopstore` — `CompactRedisJTIStore` (codegen 0.3), `RedisJTIStore` (before 0.3), `SQLJTIStore`, `NewCompactRedisJTIStoreOnAlias` / `NewRedisJTIStoreOnAlias` (on a store alias, D19) |
| E39 | DPoP TypeScript client | `ts/dpop` — `createDpopFetch`, `createProof`, `jwkThumbprint`, `IndexedDBKeyStore`, `issueStreamTicket` |
| E40 | DPoP in the admin runtime | `ts/admin-runtime/src` — `auth.ts` (`configureAuth`, `deviceFetch`), `api.ts`, `oauth.ts`, `Login.tsx`, `App.tsx` |
| E41 | Captcha verification | `go/lib/captcha` — `Verifier`, `New`, `NewFromEnv`; `go/lib/restgw` — `RequireCaptcha` |
| E42 | Raw responses | `go/lib/restgw/rawresponse.go` — `WriteRawResponse` |
| E43 | OAuth 2.1 authorization-server wire | `go/lib/oauthas` — `Mount`, `Config`, `Backend`, `Error`, `CodePath` |
| E44 | Egress client runtime | `go/lib/egress` — `Register`, `RegisterFromEnv`, `ParseDSN`, `BeforeRequest`, `AfterResponse` |
| E45 | Security response headers | `go/lib/secheaders` — `Middleware`, `Defaults` |
| E46 | Static frontend serving | `go/lib/frontendserve` — `New`, `FromEnv`, `Config`, `HostOnlyHSTS` |
| E47 | Environment basic auth | `go/lib/envgate` — `MiddlewareScope`, `FromEnvScope`, `Config` |
| E48 | Server-side rendering for bots | `go/lib/ssr` — `New`, `Handler`, `Bridge`, `RenderOnce`, `PageCache`, `Stamps`, `OpenStore`; `go/lib/ssr/procengine` — `New`; `go/lib/ssr/cmd/w17-ssr-worker`; `go/lib/ssr/cmd/w17-ssrcheck` (the build check); `go/lib/ssr/moejs` — `New`; `ts/ssr`, `ts/ssr-react`, `ts/ssr-vue`, `ts/ssr-svelte` |

---

## E1. Request decoding and wire-format negotiation

**Code.** `go/lib/restgw/json.go` — `DecodeRequest`, `DecodeRequestRewrite`, `WriteResponse`, `WriteResponseFiltered`, `MaxRequestBodyBytes`, `addVary`; `go/lib/restgw/negotiate.go` — response format selection.

**Purpose.** Reads a request body into a proto message, choosing JSON or binary protobuf from
`Content-Type`, and writes responses in the format the `Accept` header prefers.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `MaxRequestBodyBytes` (package var) | 10 MiB | Process-global, not synchronised: set before serving |
| `Content-Type` | JSON | `application/protobuf` or `application/x-protobuf` → binary; anything else or absent → JSON |
| `Accept` | JSON | q-values, specificity and order decide; no recognised entry → JSON; `*/*` and `application/*` count as JSON |
| `WriteResponse(w, status, msg, r)` | — | `r` optional; without it the response is always JSON and carries no `Vary: Accept` |
| `WriteResponseFiltered(..., omitFields, r)` | — | Clears the named top-level fields on a clone |
| `DecodeRequestRewrite(r, msg, fn)` | — | Raw-JSON key rewrite before decode, JSON only |

**Shares.** The JSON dialect (E2), the error envelope (E3), and buffer pools with the SSE and WS
writers.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E1.1 | A body longer than `MaxRequestBodyBytes` MUST be refused without reading more than limit + 1 bytes | `TestDecodeRequest_BodyTooLarge` |
| E1.2 | Empty, whitespace-only and `null` JSON bodies MUST leave the message untouched and succeed | `TestDecodeRequest_EmptyNoop` |
| E1.3 | An empty protobuf body MUST succeed; a malformed one MUST be an error | `TestDecodeRequest_ProtobufEmptyAndBad` |
| E1.4 | An unknown JSON key MUST be refused (`UNKNOWN_FIELD`, E2.9); an HTML form's unknown field MUST be dropped | `TestDecodeRequest_RefusesUnknownFields`, `TestDecodeRequest_FormBody` |
| E1.5 | The response format MUST follow the highest-q, most specific, earliest `Accept` entry | `TestResponseFormat`, `TestNegotiation_HTTPRoundTrip` |
| E1.6 | A marshal failure MUST be a JSON 500 envelope, never a partial body, in either format | `TestWriteResponse_MarshalErrorIs500` |
| E1.7 | `WriteResponseFiltered` MUST NOT mutate the caller's message | `TestWriteResponseFiltered_ClearsNamedFields` |
| E1.8 | A JSON key rewrite hook MUST NOT be called for protobuf or empty bodies | `TestDecodeRequestRewrite` |
| E1.9 | Decode errors MUST NOT reach the client as decoder prose; callers route them through `WriteInvalidRequest` (E4) | `TestWriteInvalidRequest_KeepsDecoderProseFromTheClient` |
| E1.10 | A negotiated response (a request passed to `WriteResponse`) MUST carry `Vary: Accept`, whichever format won, so a shared cache never serves one format to a request for the other | `TestWriteResponse_NegotiatedResponseVariesOnAccept` |
| E1.11 | An `application/x-www-form-urlencoded` body MUST decode as the JSON object of its fields: each value a JSON string (a string, an integer or an enum name field takes it), a key given more than once a list, an undeclared key dropped as an unknown JSON key; a body `url.ParseQuery` refuses MUST be a decode error (`invalid form body`), never decoded as something else | `TestDecodeRequest_FormBody`, `TestDecodeRequest_FormBodyRepeatedKey`, `TestDecodeRequest_FormBodyMalformed` |

**Deliberate limits.**
- The protobuf input path skips alias and oneof normalisation (binary keys on field numbers).
- A form body cannot express a bool or a message field. The decoder reads no cookie and does not
  guard against cross-site form posts: the SDK treats no cookie as a credential, and an auth method
  that accepted one would make a cross-site form POST act as the user.

---

## E2. The w17 JSON dialect

**Code.** `go/lib/restgw/json.go` — `Marshaller`, `Unmarshaller`; `go/lib/restgw/aliases.go` — alias rewrite; `go/lib/protojsonx/oneof.go` — `DecodeTree`; `go/lib/restgw/jsoncodec.go`, `jsoncodec_wkt.go` — `RegisterJSONMarshaler`, `MarshalProtoAppend`.

**Purpose.** One JSON shape for every surface: proto field names, enum numbers, 64-bit
integers as strings, zero values omitted, oneofs collapsed (E29), optional per-field
`rest_alias` renames, and a zero-allocation fast path when codegen registered a marshaler.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `Marshaller` / `Unmarshaller` (package vars) | dialect options | Exported but not an operator knob: changing them makes the fast path and the reflective path disagree |
| `RegisterJSONMarshaler(fullName, fn)` | none | Called from generated `init()` |
| `(w17.field).rest_alias` | none | Descriptor option, read at runtime |

**Shares.** `protojsonx` (E29) for the oneof reshape. MCP (E27) uses the same options without
the alias rewrite. SSE and WS writers use `MarshalProtoAppend`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E2.1 | Enums MUST be written as integers; names and numbers MUST both be accepted on input | `oneof_test.go`, `queryenum_test.go`, `TestWriteResponse_EnumsAreNumbers` |
| E2.2 | A message with no alias and no oneof MUST be byte-identical to protojson | `TestOneof_NoOneof_ByteIdenticalToProtojson`, `TestMarshalProto_NoAliasFastPath` |
| E2.3 | Aliased fields MUST be written under the alias; input MUST accept the alias or the proto name | `TestMarshalProto_AliasedFieldRenamesKey`, `TestRestoreAliasesOnRequestJSON_AcceptsBoth` |
| E2.4 | A body giving the same field under both alias and canonical name MUST be refused | `TestUnmarshalProto_AliasAndCanonicalCollision_Rejected` |
| E2.5 | A registered generated marshaler MUST be preferred over protojson | `TestMarshalProto_PrefersRegisteredMarshaler` |
| E2.6 | Invalid UTF-8 in a string field MUST be a marshal error, not mangled output — on the reflective path and on a registered generated marshaler's (whose output is validated and answered with protojson's error) | `TestMarshalProto_InvalidUTF8Errors`, `TestMarshalProto_InvalidUTF8ErrorsOnTheFastPath` |
| E2.7 | Decoding MUST NOT lose numeric precision on input: a 64-bit integer sent as a JSON number keeps its value on every message, including messages reshaped for a oneof or a `rest_alias` | `TestUnmarshalProto_KeepsSixtyFourBitNumbersExact`, `TestDecodeRequest_KeepsSixtyFourBitNumbersExact`, `TestRestoreAliasesOnRequestJSON_KeepsNumbersExact` |
| E2.8 | The fast path and the reflective path MUST produce the same JSON value for the same message, and the float leaves MUST be byte-identical to protojson (`'f'` form unless the magnitude is below `1e-6` or at least `1e21`, then `'e'` with `e-07` written `e-7`) | `TestFastPathEncoders_MatchTheReflectivePath`, `TestFastPathFloatLeaves_AreByteIdenticalToProtojson` (the well-known-type and scalar encoders; per-message marshalers are generated and not covered here) |
| E2.9 | JSON input MUST be strict (`protojsonx.CheckInput`, one streaming pass over what the client sent, no tree, no allocation for a body it takes), on REST bodies, WS text frames, MCP tool arguments and the admin: a key MUST be a field's proto name, a genuine oneof's name, `w17_discriminator` inside a collapsed message arm, or (REST) a `rest_alias`. A lowerCamel JSON name, at any depth, MUST be refused as `*protojsonx.JSONNameError` (`unknown field "checkInDay": use "check_in_day"`, detail `USE_PROTO_NAME` with `params.proto_name`); any other unknown key as `*protojsonx.InputError` `UNKNOWN_FIELD`; an enum string that is neither a value name exactly nor a decimal int32 as `INVALID_VALUE` (`params.enum`); a collapsed oneof value that is no single arm — an object without a discriminator where the oneof has no one object arm, a discriminator naming no message arm, a bare value no arm takes — as `INVALID_VALUE` (`params.oneof`); a key given twice in any object, or a field given twice under two spellings (a `rest_alias` and its proto name, a collapsed oneof and its arm), as `DUPLICATE_FIELD`. Map keys and Struct/Value/ListValue/Any contents are data, checked only for a key given twice. The first refusal in document order is answered; a body that is not JSON is left to the decoder. `WriteDecodeError` MUST answer each as 400 `INVALID_ARGUMENT` with one `details[]` entry `{field, code, params}`. An HTML form's POST (`CheckFormInput`) drops an unknown field instead — an OAuth `form_post` callback carries the provider's own fields — and is otherwise as strict. MCP's paged tools keep their `cursor`/`limit` arguments out of the decode. The accepted input forms are pinned by a golden | `TestJSONInputGolden` (`testdata/json_input_golden.txt`), `TestCheckInput_MatchesReference`, `TestCheckInput_RandomMatchesReference`, `TestCheckInput_Refusals`, `TestCheckInput_NoAllocs`, `TestUnmarshalProto_ProtoNamesOnly`, `TestWriteDecodeError_ALowerCamelKeyIsNamedToTheCaller`, `TestWriteDecodeError_AnInputErrorIsNamedToTheCaller`, `TestWriteDecodeError_AnyOtherFailureKeepsTheParserToTheOperator` |

**Deliberate limits.**
- The reflective alias and oneof rewrite re-encodes through `encoding/json`, which HTML-escapes
  `<`, `>` and `&`; the fast path does not. The JSON value is the same, the bytes differ.
- The reshape decodes with `UseNumber` (`protojsonx.DecodeTree`) and only renames keys; numbers
  are carried as their original text.

---

## E3. Error envelope and gRPC → HTTP mapping

**Code.** `go/lib/restgw/errors.go` — `WriteGRPCError`, `WriteGRPCErrorCtx`, `ClientError`, `HTTPStatusFromGRPCCode`; `go/lib/restgw/json.go` — envelope writer.

**Purpose.** Every error leaves the gateway as
`{"error":{"code":"<GRPC_CODE_NAME>","message":"<sentence>","details":[...]}}` with an HTTP
status derived from the gRPC code. The backend's `status.Message()` is operator-only. The client
sees a request-level `w17.ErrorDetail` sentence if the backend attached one, otherwise the
code's generic, translated sentence.

**Configuration.** None. The `...Ctx` variants translate with the request context's locale
(`go/lib/i18n`); context-free variants answer in the source locale.

**Shares.** `grpcerr.UserMsgid` (E33), the single source of fallback sentences; SSE and WS error
writers (E14, E15); refusal writers (E4); `observx` reporting. `ClientError` returns the code,
sentence and field details the envelope carries without writing it; the MCP proxy (E27) builds its
tool errors from it.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E3.1 | Status mapping MUST be: Canceled→499; InvalidArgument, FailedPrecondition, OutOfRange→400; NotFound→404; AlreadyExists, Aborted→409; PermissionDenied→403; Unauthenticated→401; ResourceExhausted→429; Unimplemented→501; Unavailable→503; DeadlineExceeded→504; everything else→500 | `TestHTTPStatusFromGRPCCode` |
| E3.2 | `code` MUST always be the canonical UPPER_SNAKE gRPC name, never a detail code | `TestGRPCCodeName_Canonical`, `TestClientFacing_RequestLevelDetailStillWins` |
| E3.3 | `status.Message()` MUST NOT reach the client | `TestWriteGRPCError_StatusMessageNeverReachesTheClient` |
| E3.4 | A non-status error (dial failure, transport) MUST become a generic 500 "internal error" without backend addresses | `TestWriteGRPCError_DialFailureDoesNotLeakBackendAddress`, `TestWriteGRPCError_PlainErr` |
| E3.5 | Field-level `ErrorDetail`s MUST be forwarded as `details[]` | `TestWriteGRPCError_ForwardsFieldViolationDetails` |
| E3.6 | A nil error MUST still produce a valid 500 envelope | `TestWriteGRPCError_NilErr` |
| E3.7 | A client error MUST NOT be reported as a server fault: `WriteGRPCErrorCtx` classifies by code as the SSE and WS writers do, refusals going to the non-exception channel and faults to the exception channel; the faults are `Internal`, `Unknown`, `DataLoss`, `Unavailable`, `DeadlineExceeded` and `Unimplemented` (`IsServerFault`), every other code is a refusal; reports MUST carry the request's trace context | `TestWriteGRPCErrorCtx_ReportsByCodeOnTheRequestsTrace` |

**Deliberate limits.**
- Request-level and field-level detail messages written by a backend are shown verbatim; the
  backend is trusted to have written them for a person.

---

## E4. Gateway-own refusals

**Code.** `go/lib/restgw/refusal.go` — `WriteRefusal`, `WriteBadInput`, `WriteInvalidRequest`, `WriteInternal`, `PreflightSentence`, `ClientSentence`, `Vocabulary`; `go/lib/restgw/auth.go` — `WriteForbidden(Ctx)`, `WriteUnauthorized(Ctx)`; `go/lib/restgw/scope.go` — `WriteMissingScope(Ctx)`; `go/lib/restgw/upload.go` — `WriteUploadErrorCtx`, `MsgidUploadMissing`, `MsgidUploadTooLarge`, `MsgidUploadBadType`; `go/lib/restgw/publiclimit.go` — `WriteTooManyRequestsCtx`.

**Purpose.** Refusals decided by the gateway itself (missing permission, unreadable path
parameter, malformed body, no auth method for a scheme) follow the same two-audience rule as E3:
the operator string goes to observability, the client gets a code and a catalog sentence.

**Configuration.** None. The `...Ctx` writers translate with the request locale; the
context-free ones keep their signatures and answer in the source locale.

**Shares.** `grpcerr.UserMsgid`, `grpcerr.CodeMissingPermission`; `Vocabulary()` (harvests the
upload msgids); `observx.ReportRefusal`
(non-exception channel) versus `ReportError` (server faults).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E4.1 | A 403 for a missing permission MUST NOT name the permission to the client; it carries `details[0].code = MISSING_PERMISSION` | `TestWriteForbiddenCtx_NamesThePermissionOnBothChannels`, `TestWriteForbiddenCtx_NoPermissionStaysGeneric` |
| E4.2 | A 401 for an unsupported credential scheme MUST NOT name the scheme | `TestWriteUnauthorized` |
| E4.3 | `WriteBadInput` MUST name the caller-facing field in `details[].field` with code `INVALID_VALUE`, never the parser's prose | `TestWriteBadInput` |
| E4.4 | Refusals MUST reach the operator channel with no environment knob set | `TestWriteRefusal_ReachesTheOperatorWithNoKnobSet` |
| E4.5 | Gateway pre-flight validation and backend InvalidArgument MUST produce the same sentence | `TestPreflightSentence_IsTheCatalogueSentenceForInvalidArgument`, `TestPreflightSentence_AgreesWithTheDemotionUnderALocale`, `TestPreflightSentence_IsNotTheOperatorsPhrasing`, `TestClientFacing_AgreesWithPreflightWhenNothingWasAttached`, `TestClientFacing_RequestLevelDetailStillWins` |
| E4.6 | Every gateway-written envelope MUST carry a catalog sentence, never an operator or configuration string (a scope name, the extension allowlist, a size limit); the detail goes to the operator channel | `TestWriteMissingScopeCtx_NameReachesTheOperatorOnly`, `TestWriteMissingScope`, `TestWriteUploadErrorCtx_RefusalsAreCatalogSentences`, `TestVocabulary_CarriesTheUploadSentences`, `TestAdmitPublic_RefusalIsTheCatalogSentence`, `TestWriteBrowserRedirect_RefusalIsTheCatalogSentence`, `TestTicketIssuer_ErrorsAreTheEnvelope`, `TestServeDownload_ErrorsAreTheEnvelope` |
| E4.7 | A missing permission the auth response reports as held inside an organization the request did not name (`scopes[org_permissions]`, `acllock.HeldInAnOrganization`) MUST answer 400 `FAILED_PRECONDITION` with `details[0].code = ORGANIZATION_REQUIRED` and the sentence naming `W17-Org` — on REST/SSE/WS (`WriteDeniedCtx`), MCP tools/call and the rpc gate alike; without that report it stays the 403 `MISSING_PERMISSION` | `TestWriteDeniedCtx_UnnamedOrganizationIsOrganizationRequired`, `TestWriteDeniedCtx_OtherwiseMissingPermission`, `TestCallUnary_Gate_UnnamedOrganizationIsOrganizationRequired`, `TestCallUnary_Gate_WithoutTheHintStaysPermissionDenied`, `TestHeldInAnOrganization`, `TestOrgPermissionsOfProductRoles`, `TestOrganizationRequired_IsDistinctFromEveryDenial` |
| E4.8 | An auth method's `PERMISSION_DENIED` — a credential it accepted but will not let act where the request asks, like the auth plugin's `ORG_NOT_MEMBER` — MUST reach the client as 403 with its detail, never 401: `WriteAuthError` on REST/SSE/WS, 403 with the refusal's envelope and NO `WWW-Authenticate` challenge at the MCP resource gate (`insufficient_scope` stays for a token holding no permission there) | `TestWriteAuthError_OrgNotMemberIsForbiddenNotUnauthorized`, `TestResourceServer_AcceptedButDeniedIsNoChallenge` |

---

## E5. Authentication hook and principal threading

**Code.** `go/lib/restgw/auth.go` — `MakeAuthFunc`, `NoAuth`, `ClassifyAuthScheme`, `RequireAuth`, `SetUserMetadata`, `GetUserMetadata`, `WriteAuthError`; `go/lib/restgw/authresp_state.go` — `DecodedAuth`, `AuthRespOf`; `go/lib/restgw/stamp.go` — `MDStamp`; `go/lib/restgw/authcontext.go` — `ClientAddrMiddleware`, `ClientAddrFrom`, `RequestHostFrom`, `WithAuthMethod`, `AuthMethodFrom`, `AudienceContextMiddleware`.

**Purpose.** Runs the surface's auth RPC with all request headers and stores the marshalled
auth response in outgoing metadata (`x-w17-user`, base64) and on the request context.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `MakeAuthFunc(caller)` | — | Forwards the first value of every header, keyed by lower-case name; gateway-owned keys (`principal.IsEdgeReservedKey`) are dropped except the URL-credential slot `x-w17-credential` (E7) |
| `NoAuth()` | — | Always succeeds with nil user data |
| `ClassifyAuthScheme(r)` | `""` | `Bearer` / `Basic`, ignoring ASCII case only (`AuthSchemeIs`: an auth scheme is an ASCII token, RFC 9110 §11.1 — a scheme with any non-ASCII byte is none: not `EqualFold`'s `ſ` → `s`, not `ToLower`'s `İ` → `i`, so `BASİC x` is not Basic) |
| `RequireAuth(authFn, next)` | — | Gate for routes mounted outside per-RPC handlers (SSE, WS) |
| `DecodedAuth(authFn, newT)` | — | The auth step: every answer `authFn` accepts is decoded once (`AuthRespOf`) into the request's state; an answer that does not decode passes on unchanged, for its readers to refuse |
| `AuthRespOf(ctx, data, newT)` | — | The one decode of an auth response: the request state's decode of exactly `data` (keyed by the bytes, so a re-auth's new answer replaces it), else `DecodeAuthResp`, recorded in the state; without a state it is `DecodeAuthResp`. The message is READ-ONLY: getters only, `proto.Clone` to change it |
| `NewOutgoingStamp(ctx, n)` | — | The gateway's keys on a backend call's outgoing metadata (`User`, `Device`, `Set`, `Scopes`, `Labels`), each single-value list carved from one backing of `n`; the same keys, values and order as `md.Set` / `AppendToOutgoingContext` |
| `ClientAddrMiddleware(trusted)` | — | Records the client address (`ratelimit.HTTPClientAddr` behind `trusted`) and the request host: the first `X-Forwarded-Host` only from a trusted peer, else `Host`; lower-case, without port or trailing dot. Without it both read `""` |
| `WithAuthMethod(ctx, fullMethod)` | — | The backing RPC a route calls, for the auth method (`AuthMethodFrom`); carried in the context, not a header |
| `AudienceContextMiddleware(stamps, withHost)` | — | An audience gateway's constant `x-w17-*` stamps (and, with `withHost`, the recorded host) on every request's outgoing metadata; must run inside `ClientAddrMiddleware` |

**Shares.** Auth cache (E6), URL credentials (E7), org from path (E8), WS tickets (E16), stream
re-auth (E17), `w17-events` label filtering (E18), and `go/lib/principal`, which reads
`x-w17-user` on the backend.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E5.1 | Empty user data MUST NOT write `x-w17-user` | `TestAuth_SetUserMetadata_NilNoOp` |
| E5.2 | `SetUserMetadata` MUST overwrite (not append) `x-w17-user` and preserve other outgoing metadata | `TestSetUserMetadata_PreservesExistingOutgoing`, `TestSetUserMetadata_ReplacesAPreexistingValue` |
| E5.3 | `RequireAuth` MUST map a missing or invalid ticket to 401 and other failures through `WriteAuthError` (status → mapped, non-status → 500) | `TestRequireAuth_TicketSentinel401`, `TestRequireAuth_TransportError500` |
| E5.4 | `RequireAuth` MUST stash user data on the context for streaming handlers | `TestRequireAuth_StashesPrincipal` |
| E5.5 | `GetUserMetadata` MUST treat absent, empty and non-base64 values as "no principal" | `TestAuth_GetUserMetadata_AbsentOrBad`, `TestGetUserMetadata_EmptyValueIsAbsent` |
| E5.6 | A handler MUST NOT run after a failed auth (per-RPC routes: generated handler; mounted streams: `RequireAuth`) | `TestRequireAuth_TicketSentinel401`, `TestRequireAuth_TransportError500` (mounted streams; per-RPC routes are generated and not covered here) |
| E5.7 | A client MUST NOT be able to set `x-w17-user` through the REST surface, on any route | `TestEdge_ClientCannotSetReservedMetadataOnAnySurface`, `TestMetadataMiddlewares_RefuseReservedKeysWithoutTheScrub` |
| E5.8 | `ClientAddrMiddleware` MUST record the caller resolved behind the trusted proxies, never the proxy; without it `ClientAddrFrom` is empty | `TestClientAddrMiddleware_ResolvesTheCaller` |
| E5.9 | The recorded host MUST be the first `X-Forwarded-Host` only when the peer is a trusted proxy, else `Host`, normalised (lower case, no port, no trailing dot); an untrusted peer's `X-Forwarded-Host` MUST be ignored | `TestClientAddrMiddleware_RecordsTheHost` |
| E5.10 | `AudienceContextMiddleware` MUST put the gateway's stamps — and, inside `ClientAddrMiddleware` with `withHost`, the recorded host under `principal.HostKey` — on the outgoing metadata of every request, auth-excluded ones included, whatever the client sent | `TestAudienceContextMiddleware` |
| E5.11 | `WithAuthMethod` MUST round-trip the method through the context | `TestAuthMethod_RoundTrips` |
| E5.12 | `MakeAuthFunc` MUST hand the auth caller lower-case keys and no gateway-owned key a client sent (`x-w17-*`, `w17-label-*`, `w17-tx-id`, `w17-conn-id`, `grpcgateway-*`, the `Grpc-Metadata-` form), keeping only the URL-credential slot | `TestAuth_MakeAuthFunc_KeysAreLowerCaseAndReservedFree`, `TestAuth_MakeAuthFunc_HeadersForwarded` |
| E5.13 | A request MUST decode its auth response at most once per distinct answer: every reader of the same bytes on that request gets the message `DecodedAuth` / `AuthRespOf` recorded, with the same getters' values as a decode of its own | `TestAuthRespOf_DecodesOncePerRequest`, `TestAuthRespOf_SameAnswersAsADecode` |
| E5.14 | A new answer on the same request (a stream's re-auth, a fresh step-up call) MUST be decoded afresh and replace the recorded one; a reader of the earlier bytes MUST NOT get the newer message | `TestAuthRespOf_NewAnswerIsDecodedAfresh` |
| E5.15 | `MDStamp` MUST leave the same metadata as `md.Set` per key and `AppendToOutgoingContext` per scope and label, and no write through one carved list may reach another | `TestMDStamp_SameMetadataAsSetAndAppend`, `TestMDStamp_ListsDoNotAlias` |

**Deliberate limits.**
- `RequireAuth`'s non-ticket errors use the context-free writer (source locale).
- Multi-valued headers reach the auth method as their first value only.
- The host is the client's to state (`Host`, or `X-Forwarded-Host` through a trusted proxy): what it
  chooses is an organization it must be a member of anyway, as with `W17-Org`.

---

## E6. Auth result cache

**Code.** `go/lib/restgw/auth.go` — `CachedAuthFunc`, `hashHeaders`; `go/lib/restgw/authlookupcache.go` — `NewAuthLookupCache`.

**Purpose.** An optional TTL cache of successful auth results keyed on credential headers, so
that not every request costs an auth RPC.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `<PREFIX>_AUTH_CACHE_TTL_SECONDS` | off | Unset, 0, negative or unparseable → off |
| `<PREFIX>_AUTH_CACHE_CRED_HEADERS` | none | Extra credential headers folded into the key |
| Key | A struct (in memory only): the recorded host and client address (E5.8, E5.9), the decision's namespace and subject (E37), and the SHA-256 of the credential headers `Authorization`, `Cookie`, `X-Api-Key`, `X-W17-Credential` — each part a field of its own, so no two different keys compare equal | Without `ClientAddrMiddleware` the key is the credential headers alone |
| Size ceiling | 8192 entries, swept to 4096 | Not configurable |
| `NewAuthLookupCache(ttl)` | — | Same key rule for a typed lookup; nil (off) when `ttl <= 0` |

**Shares.** Key derivation (`hashHeaders`) between both caches; E17 (revocation latency becomes
`max(reauth interval, TTL)`); E7 (credential slot in the key); E8 (`W17-Org` forces a bypass).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E6.1 | Two requests MUST share a slot only if every credential header value is identical | `TestAuth_CachedAuthFunc_DistinctHeadersDistinctSlots`, `TestAuthLookupCache_TwoCredentialsNeverShareASlot` |
| E6.2 | A request carrying any header outside the credential set and the curated non-credential list MUST bypass the cache | `TestAuth_CachedAuthFunc_UnknownHeaderBypassesCache`, `TestAuth_CachedAuthFunc_CustomCredentialHeader_NoCrossPrincipal` |
| E6.3 | A request with no credential header MUST NOT be cached | `TestAuthLookupCache_UncredentialedRequestIsNotCached` |
| E6.4 | Errors MUST NOT be cached | `TestAuth_CachedAuthFunc_ErrorsNotCached` |
| E6.5 | Every hit MUST return a private copy | `TestAuth_CachedAuthFunc_HitsDoNotShareABackingArray`, `TestAuthLookupCache_HitsDoNotAlias` |
| E6.6 | The entry count MUST stay bounded under distinct valid credentials; expired entries MUST be reaped without a same-key get | `TestAuthCache_BoundedUnderDistinctValidCredentials`, `TestAuthCache_ReapsExpiredWithoutASameKeyGet` |
| E6.7 | TTL expiry MUST force a fresh auth call | `TestAuth_CachedAuthFunc_TTLExpiry`, `TestAuthLookupCache_Expires` |
| E6.8 | A result MUST NOT be answered to another client address than the one it was made for — in the key-header cache, the decision cache (E37) and the lookup cache alike: an auth method may decide by address | `TestAuthCaches_KeyByClientAddress` |
| E6.9 | A result MUST NOT be answered to another request host than the one it was made for, for the same caller and address, in every cache: an audience may take the organization from the host | `TestAuthCaches_KeyByHost` |

**Deliberate limits.**
- Revocation is invisible for up to the TTL.
- Eviction past the ceiling is arbitrary, not LRU.

---

## E7. URL-carried credentials and reserved-header scrub

**Code.** `go/lib/restgw/url_credential.go` — `CredentialHeader`, `URLCredentialFromPath`, `URLCredentialFromQuery`, `WithURLCredential`, `HasURLCredential`, `StripReservedHeadersMiddleware`.

**Purpose.** Capability links (`/public/invoices/{token}`, `?t=…`) authenticate through the
normal auth path by copying the URL value into a reserved header slot that clients can never set.

**Configuration.** None. `CredentialHeader = "X-W17-Credential"` is fixed.

**Shares.** E6 (key header), E5, E17 (the watchdog re-probes the request carrying the slot).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E7.1 | Any inbound `X-W17-Credential`, in any case variant, MUST be removed before the next handler runs, without mutating the caller's header map | `TestStripReservedHeadersMiddleware_ForgedCredentialNeverReachesHandler`, `..._CanonicalisationVariants`, `..._DoesNotMutateCallersHeaders` |
| E7.2 | An empty URL credential MUST count as absent and answer 401, not 400 | `TestHasURLCredential_EmptyValueIsNotACredential`, `TestMissingURLCredentialIsUnauthenticated` |
| E7.3 | Injection MUST return a clone and leave the original request unchanged | `TestWithURLCredential_RoundTrip` |
| E7.4 | `StripReservedHeadersMiddleware` MUST be mounted outside every header reader (caller contract); in that chain a forged `X-W17-Credential` (any case) MUST NOT reach the URL_TOKEN method from an ordinary route, and on a capability route the method sees the URL's value | `TestURLCredential_ForgedSlotNeverReachesTheURLTokenMethod` (the SDK chain: scrub → `WithURLCredential` → auth; the mount order in a gateway is generated) |
| E7.5 | A URL credential MUST NOT reach the trace or a panic report: once injected, the span's `url.path` and the reported path name it `{credential}` | `TestURLCredential_NeverReachesTheTrace`, `TestURLCredential_NeverReachesAPanicReport` |
| E7.6 | A next-page link MUST keep the capability path and query, and a browser redirect MUST NOT copy them into `Location` | `TestURLCredential_NextPageLinkKeepsIt`, `TestURLCredential_NeverReachesARedirect` |

**Deliberate limits.**
- The scrub list contains only `X-W17-Credential`; other gateway-internal markers (such as the
  ticket promotion header, E16) are protected by unguessable values instead.

---

## E8. Organization from the path

**Code.** `go/lib/restgw/org_from_path.go` — `WithOrgFromPath`, `ErrOrgPathConflict`.

**Purpose.** Makes an `{org}` path segment the active organization by writing it into the
`W17-Org` header before authentication.

**Configuration.** The path parameter name, from generated code.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E8.1 | The path org MUST be set as the `W17-Org` header on a clone | `TestWithOrgFromPath_SetsTheHeader` |
| E8.2 | A conflicting `W17-Org` header MUST be refused (`ErrOrgPathConflict`) | `TestWithOrgFromPath_RefusesAConflictingHeader` |
| E8.3 | An empty path value MUST be an error | `TestWithOrgFromPath_EmptySegmentIsRefused` |

**Deliberate limits.**
- The returned errors contain both values; callers must not echo them. The HTTP answer is left
  to generated code.

---

## E9. Data-scope key helpers

**Code.** `go/lib/restgw/scope.go` — `ScopeKey`, `WriteMissingScope`.

**Purpose.** One owner for the `x-w17-scope-<name>` metadata key convention.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E9.1 | `ScopeKey(name)` MUST equal `x-w17-scope-` + name verbatim | `TestScopeKey` |

**Deliberate limits.**
- `name` is not validated here; the parser validates it upstream.

---

## E10. Header → metadata propagation, rename, default stamp

**Code.** `go/lib/restgw/metadata_propagation.go` — `MetadataPropagationMiddleware`, `DeferredMetadataPropagationMiddleware`, `WithPropagatedMetadata`; `go/lib/restgw/stamp.go` — `NewOutgoingStamp`; `go/lib/restgw/metadata_rename.go` — `MetadataRenameMiddleware`, `MetadataDefaultStampMiddleware`; `go/lib/reqmd` (the request-metadata library), `go/internal/reqstate/md.go`.

**Purpose.** Forwards a configured header set to the backend as gRPC metadata, renames headers
to other keys (for example `Accept-Language` → `w17-language`), and stamps defaults only where
nothing set the key.

**Configuration.** Lists generated from the surface definition; no environment. An empty list
returns `next` unchanged. `Host` travels as `x-forwarded-host`, `User-Agent` as
`x-forwarded-user-agent`.

**Deferred form.** The generated REST chain uses `DeferredMetadataPropagationMiddleware`: the
forwarded pairs stay in the request's per-request state instead of a context value and a
request copy, and every backend call builds its metadata through `restgw` (the route's one
build with `NewOutgoingStamp`, `WithPropagatedMetadata` for an auth call
or a record gate); the default stamp's guard, the system-events HTTP edge and the i18n locale
readers see them too. A context that received them is marked, so no later build adds them
twice. Without the state, or for a second propagation layer, the pairs are appended to the
context as before.

**The request-metadata library.** Under `RequestMetadataMiddleware` (`go/lib/reqmd`, mounted
by the generated REST chain right inside the client-address layer) every layer keeps its
writes in that state too — the audience's context, the propagation, the renames, the default
stamps, the gateway stamps — and no layer copies the context's metadata or the request. The
system-events HTTP edge puts its trace and chain on the context only. Each backend call builds
its metadata once (`NewOutgoingStamp` … `Attach`, sized exactly): the request's pairs by key in
the order written, the context's own outgoing metadata after them, and the call-scoped keys —
`traceparent` and `w17-origins` — written from the context of that call, so a call made under
a nested span names that span and each callee makes its own. A chain without the middleware
(a hand-made chain) writes the context exactly as before. The OAuth authorization server's
backend calls, outside the API chain, build theirs through the same builder
(`oauthas.BackendContext`, E43.14). Business-side helpers
(`principal.ActAs`, the scope and user setters) are not part of it: they write the context.
A build's attached map is final (a builder write after `Attach` goes to a copy) and the
context `Attach` returns names it, so a composed binary's in-process hop handed exactly that
context hands the map to the callee as the incoming metadata without copying it (S21).

**Shares.** i18n locale resolution (the last value of `w17-language` wins), E5,
`go/lib/principal`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E10.1 | Absent or empty headers MUST produce no metadata | `TestMetadataPropagationMiddleware_NoHeadersPresent_NoMetadataAttached`, `TestMetadataRenameMiddleware_SkipsAbsentHeader` |
| E10.2 | Existing outgoing metadata MUST be preserved (append, never overwrite) | `TestMetadataPropagationMiddleware_PreservesIncomingMetadata` |
| E10.3 | The default stamp MUST write only keys nobody wrote | `TestMetadataDefaultStampMiddleware_SkipsAlreadySetKey` |
| E10.4 | Host and User-Agent MUST reach the backend under their forwarded names | `TestMetadataPropagationMiddleware_HostAndUserAgentTravelForwarded` |
| E10.5 | A gateway-owned key (`x-w17-*`, `w17-label-*`, `w17-tx-id`, `w17-conn-id`, `grpcgateway-*`, also in the `Grpc-Metadata-` form) MUST NOT be forwarded from a client header on any edge (REST, MCP, rpc gateway), including through a configured propagation, rename or default-stamp entry | `TestEdge_ClientCannotSetReservedMetadataOnAnySurface`, `TestMetadataMiddlewares_RefuseReservedKeysWithoutTheScrub`, `TestServeStreamableHTTP_ClientCannotSetReservedMetadata`, `TestCollectAuthHeaders_DropsReservedKeysFromEverySource`, `TestIsEdgeReservedKey`, `TestSanitizeGatewayMD_StripsTransactionKeys`, `TestHeaderName_IsGatewayOwned`, `TestConnIDHeader_IsGatewayOwned` |
| E10.6 | The deferred form MUST give the backend the same metadata (keys, values, per-key order, precedence against renames, the default stamp and the gateway's own keys) as appending to the context, in process and over the wire, for the route's call and for an auth call before and after its build | `TestDeferredPropagation_BackendMetadataUnchanged`, `TestDeferredPropagation_WithoutStateAppendsToContext`, `TestDeferredPropagation_AttachedOnce`, `TestDeferredPropagation_LocaleFromForwardedHeader`, `TestHTTP_EdgeAttachesPropagatedHeaders` |
| E10.8 | A credential header (`authorization`, `proxy-authorization`, `cookie`, `set-cookie`, `dpop`) and a transport key (`content-type`, `te`, `grpc-*`; `:authority` and a client's `user-agent` over the wire) MUST NOT reach a backend through any surface (rpc, REST — propagation, a rename's source or target, a default stamp —, MCP over HTTP and stdio), in process or over the wire, whatever the configuration names | `TestSecurity_RPCForwardsNoCredentialOrTransportKey`, `TestSecurity_RESTForwardsNoCredentialOrTransportKey`, `TestSecurity_MCPForwardsNoCredentialOrTransportKey` (`go/internal/mdcontract`) |
| E10.9 | A single-valued header the gateway reads into metadata (propagation, a rename's source, a generated header binding) sent more than once MUST refuse the request with 400 `INVALID_ARGUMENT` and `details[] = {field: <Header>, code: REPEATED_HEADER}`, the backend not called; a list-valued header (`restgw.ListHeader`) MUST be read from its first line as before; the rpc surface MUST refuse a repeated `w17-org` or `x-request-id`, and MCP over HTTP a repeated forwarded single-valued header | `TestREST_RepeatedSingleValuedHeaderRefused`, `TestRPC_RepeatedSingleValuedKeyRefused`, `TestPropagation_HeaderNamesAnyCase` |
| E10.10 | A `traceparent` sent more than once MUST NOT refuse the request on any edge (REST, rpc, MCP over HTTP): it is dropped together with `tracestate` (W3C Trace Context: a traceparent the receiver cannot use starts a new trace), no backend receives either client value, and the edge starts a new trace | `TestREST_RepeatedTraceparentStartsANewTrace`, `TestRPC_RepeatedTraceparentStartsANewTrace`, `TestMCP_RepeatedTraceparentDropped` |
| E10.11 | A metadata binding's value MUST NOT be written under a gateway-reserved, credential or transport key, whatever the generated code names (`restgw.MDStamp.Bind`); the generator refuses such a declaration | `TestSecurity_RESTForwardsNoCredentialOrTransportKey` |
| E10.7 | Under the request-metadata library every backend call (REST: route, stream and its re-auth probe, an auth call at the route and at the DPoP edge's position, a record gate; MCP: a tool call's auth call and backend call, paged or not; admin: the identity lookup, a list and a detail call; rpc: the auth call, the forwarded call and the incoming side the gateway-tier emit reads) MUST carry exactly the metadata the surface made when every layer wrote the context; every call MUST name the span it is made under (siblings get their own callee spans, a nested call names its enclosing span), composed and split; a stream's re-auth probe MUST carry of the route's own keys only the identity it authenticates (the device, the principal kind, `x-w17-user`) — never the caller's scopes and labels nor the route's data scope, bindings or paging keys, as before 0.4 | `TestReqMD_WireIdentity`, `TestReqMD_WireIdentityPinned`, `TestReqMD_ReauthProbePinned`, `TestToolCall_WireIdentityPinned`, `TestReqMD_AdminWireIdentity`, `TestReqMD_AdminWireIdentityPinned`, `TestReqMD_RPCWireIdentity`, `TestReqMD_RPCWireIdentityPinned`, `TestReqMD_EveryCallIsItsOwnSpan` (and its `_MCP`, `_Admin`, `_RPC` surfaces), `TestHTTP_EdgeAttachesPropagatedHeaders`, `TestBuild`, `TestAttachCopy` |

**Deliberate limits.**
- A list-valued header sent on several lines is forwarded as its first line only.

---

## E11. Request id, tracing, metrics

**Code.** `go/lib/restgw/request_id.go` — request id validation; `go/lib/restgw/otel.go` — `ObservabilityMiddleware`, `MountMetricsListener`.

**Purpose.** Attaches a request id (client-supplied if well-formed, else a UUIDv4), echoes it,
tags the OTel span, and serves Prometheus metrics on an optional side port.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `<PREFIX>_REQUEST_ID_HEADER` | `X-Request-ID` | — |
| `<PREFIX>_REQUEST_ID_DISABLED` | false | `true` (any case) disables the id; any other value leaves it on |
| `<PREFIX>_METRICS_PORT` | unset → no listener | A bind failure is logged and metrics are off |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E11.1 | A client id MUST be used only if it is 1–128 characters of `[A-Za-z0-9-_.:]`; otherwise it is replaced | `TestObservabilityMiddleware_RejectsMalformedRequestID_*` |
| E11.2 | The chosen id MUST be echoed in the response header | `TestObservabilityMiddleware_EchoesIncomingID`, `TestRequestIDMiddleware_PropagatesIncoming` |
| E11.3 | Disabled MUST mean no response header written and no context value; the request is passed on with a well-formed request-id header unchanged and a malformed, over-long or repeated one removed (the span is still created) | `TestObservabilityMiddleware_DisabledSkipsRequestID`, `TestRequestID_DisabledHandsOnOnlyAWellFormedHeader` |
| E11.4 | A metrics listener failure MUST NOT fail startup | `TestMountMetricsListener_UnsetAndBindError` |
| E11.5 | The request handed on MUST carry the chosen id as the only value of the request-id header, so header propagation (E10) forwards the validated or generated id, never the raw client value; the caller's header map MUST NOT be modified | `TestObservabilityMiddleware_BackendReceivesTheValidatedID` |

**Deliberate limits.**
- With the id disabled the gateway neither validates nor rewrites the request-id header; the
  fronting layer that injects ids owns its value, and header propagation forwards it as received.

---

## E12. CORS

**Code.** `go/lib/restgw/cors.go` — `CORSMiddleware`, `matchOrigin`, `CORSConfig.ExposedHeaders`, `WithDPoPCORS`.

**Purpose.** Opt-in CORS for browser frontends on another origin.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `<PREFIX>_CORS_ORIGINS` (CSV) | unset → middleware disabled | — |
| `<PREFIX>_CORS_METHODS` | `GET, POST, PUT, PATCH, DELETE, OPTIONS` | — |
| `<PREFIX>_CORS_HEADERS` | `Content-Type, Authorization, W17-Org, W17-Captcha-Token` | — |
| `<PREFIX>_CORS_ALLOW_CREDENTIALS` | false | `1/true/yes/on` → true |
| `<PREFIX>_CORS_MAX_AGE` | 600 | `0` → header omitted; negative or invalid → 600 |
| `CORSConfig.ExposedHeaders` | empty → no `Access-Control-Expose-Headers` | Set in code (no env var); `WithDPoPCORS` (E37) adds the DPoP response headers |

**Shares.** Preflight is answered before auth, rate limiting and routing.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E12.1 | `*` combined with credentials MUST be refused: credentials are dropped and a warning logged | `TestCORSMiddleware_Wildcard_WithCredentials_DropsCredentials` |
| E12.2 | Only exact origin matches MUST be echoed | `TestCORSMiddleware_SimpleRequest_DisallowedOrigin`, `TestMatchOrigin` |
| E12.3 | A preflight (OPTIONS + `Access-Control-Request-Method`) MUST answer 204 without calling `next`; a plain OPTIONS MUST pass through | `TestCORSMiddleware_Preflight`, `TestCORSMiddleware_PlainOptions_NotSwallowed` |
| E12.4 | The org header MUST be in the default allowed headers | `TestPreflightAdvertisesOrgScopeHeaderByDefault` |
| E12.5 | Every response the middleware handles MUST carry `Vary: Origin`: with no `Origin`, a disallowed one, a match, and preflights | `TestCORSMiddleware_EveryResponseVariesOnOrigin` |
| E12.6 | The default configuration MUST NOT allow `DPoP` nor send `Access-Control-Expose-Headers` | `TestWithDPoPCORS` |
| E12.7 | `ExposedHeaders` MUST be sent on non-preflight responses to an allowed origin only | `TestWithDPoPCORS` |

**Deliberate limits.**
- Disallowed origins are still served; the browser enforces CORS.
- The WebSocket upgrade follows the allowlist's explicit origins only (same origin plus every
  listed origin; `*` opens no socket to other sites — matrix CORS × WebSocket, E15.10).

---

## E13. HTTP panic recovery

**Code.** `go/lib/restgw/recover.go` — `RecoverPanicMiddleware`, `RecoverWSPump`.

**Purpose.** Converts a handler panic into a 500 envelope and an observability report, gives
each request its own error-reporting scope (`observx.WithRequestScope`), and protects WS pump
goroutines.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E13.1 | A panic MUST become 500 `INTERNAL` / "internal error"; the panic value MUST NOT appear in the body | `TestRecoverPanicMiddleware_CatchesPanic` |
| E13.2 | `http.ErrAbortHandler` MUST be re-panicked | `TestRecoverPanicMiddleware_RepanicsAbortHandler` |
| E13.3 | A pump panic MUST close the socket with `StatusInternalError` instead of crashing the process | `TestRecoverWSPump_ClosesWithInternalError`, `TestRecoverWSPump_NilContextFallback` |
| E13.4 | Each request MUST run with its own reporting scope, so breadcrumbs recorded by one request never reach another request's report | `TestRecoverPanicMiddleware_GivesEachRequestItsOwnScope`, `TestRequestScope_KeepsBreadcrumbsPerRequest` |

**Deliberate limits.**
- A panic after headers were sent (for example mid-SSE) appends a JSON envelope to the stream.

---

## E14. Per-RPC SSE helpers

**Code.** `go/lib/restgw/streaming.go` — `WriteSSEHeaders`, `WriteSSEEvent`, `WriteSSEEventWithTimeout`, `WriteSSEGRPCErrorCtx`.

**Purpose.** Server-stream RPCs over Server-Sent Events: headers, one `data:` frame per message,
error frames carrying the same envelope as unary responses, per-write deadlines.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `<PREFIX>_STREAM_WRITE_TIMEOUT_SECONDS` | 30 s | Unparseable → 30 s; `<= 0` → no deadline |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E14.1 | Headers MUST be flushed before the first event; a writer without `http.Flusher` is reported (false) | `TestWriteSSEHeaders_AndEvent`, `TestWriteSSEHeaders_NoFlusher` |
| E14.2 | Each event MUST be exactly one `data: <single-line json>\n\n` frame | `TestWriteSSEEvent_MultipleFrames` |
| E14.3 | A backend status mid-stream MUST become `event: error` with the E3 envelope including `details[]`; a non-status error MUST become a generic INTERNAL frame | `TestWriteSSEGRPCErrorCtx_ForwardsDetails`, `TestWriteSSEGRPCError_NonStatusInternal` |
| E14.4 | With a timeout, each write MUST have a deadline that is cleared afterwards; writers without deadline support fall back to none. The deadline MUST reach the connection through the wrappers the generated chain puts in front of a stream (security headers, CORS, observability, panic recovery) | `streaming_timeout_test.go` (all), `TestWriteSSEEventWithTimeout_DeadlineInstalled`, `TestWriteSSEEventWithTimeout_StalledClientEndsTheStreamThroughTheGeneratedChain` |
| E14.5 | A half-open client MUST NOT pin a goroutine when the `WithTimeout` variants are used: a write to a client that stopped reading MUST fail within the deadline and the handler return | `TestWriteSSEEventWithTimeout_StalledClientEndsTheStream` |

**Deliberate limits.**
- Per-RPC streams have no heartbeat (only `w17-events` has one); idle streams can be cut by
  proxies.
- A client disconnect is noticed only through request-context cancellation or a failed write.

---

## E15. WebSocket helpers

**Code.** `go/lib/restgw/streaming.go` — `AcceptWebSocket`, `WSReadProto`, `WSReadProtoOrEOF`, `WSWriteProtoWithTimeout`, `WSWriteGRPCError`, `WSWatchClientClose`; `go/lib/restgw/json.go` — frame discriminator.

**Purpose.** Server-, client- and bidi-stream RPCs over WebSocket with negotiated JSON or
protobuf frames, a mandatory JSON frame discriminator, a client-stream half-close sentinel, and
close detection for write-only sockets.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| Subprotocol | JSON | `w17.pb` → protobuf, `w17.json` → JSON |
| Write timeout | from `<PREFIX>_STREAM_WRITE_TIMEOUT_SECONDS` (E14) | — |
| `MaxWebSocketMessageBytes` (package var) | 0 → same as `MaxRequestBodyBytes` (10 MiB) | Zero or negative → `MaxRequestBodyBytes`; process-global, set before serving |
| Close reason | the client sentence | Cut on a UTF-8 boundary with an ellipsis to fit the 123-byte close-frame limit |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E15.1 | Every JSON frame the server writes MUST carry `"w17":"d"` (data) or `"w17":"e"` (error); inbound JSON frames without the discriminator MUST be refused | `ws_frame_discriminator_test.go` (all) |
| E15.2 | `{"w17":"f"}` as a TEXT frame MUST be the client-stream EOF regardless of wire format | `TestWSReadProtoOrEOF_Sentinel`, `TestWSClientStreamEOFIsDiscriminated` |
| E15.3 | Protobuf mode MUST require binary frames, JSON mode text frames | `TestWSReadProto_ExpectedBinaryGotText` |
| E15.4 | A graceful client close on a write-only socket MUST cancel the stream context | `TestWSWatchClientClose_GracefulCloseReleasesTheStream` |
| E15.5 | Error frames MUST forward `details[]` and close the socket | `TestWSWriteGRPCError_ForwardsFieldViolations` |
| E15.6 | Each write MUST be bounded by the timeout when the `WithTimeout` variant is used: a write to a client that stopped reading MUST fail within the timeout and the handler return | `TestWSWriteProtoWithTimeout_StalledClientEndsTheStream`, `TestWSWriteProtoWithTimeout_PassesTimeoutThrough` |
| E15.7 | One inbound message MUST be accepted up to `MaxWebSocketMessageBytes`, by default the REST body cap, so a frame that is a valid REST body is a valid stream message | `TestAcceptWebSocket_ReadLimitIsTheRequestBodyCap`, `TestAcceptWebSocket_ReadLimitIsConfigurable` |
| E15.8 | An error close MUST always send a close frame (1008 for a refusal): the close reason is cut to fit and stays valid UTF-8, and the full sentence arrives in the error frame | `TestWSWriteErrorWithDetails_LongSentenceStillClosesCleanly`, `TestWSCloseReason_FitsAndStaysValidUTF8` |
| E15.9 | The bounded terminal writers (`WSWriteGRPCErrorWithTimeout`, `WSWriteErrorWithDetailsWithTimeout`, timeout > 0) MUST write the error frame and then close even when the caller's context is already cancelled (the re-auth watchdog's way of ending a socket): the write is detached from that cancellation, keeps its values, and is bounded by the timeout | `TestWSTerminalFrame_IsWrittenOnACancelledContext` |
| E15.10 | `AcceptWebSocket` MUST accept an upgrade from the gateway's own origin and from every origin the CORS allowlist names explicitly, and refuse any other browser origin; `*` opens no socket to other sites | `TestAcceptWebSocket_HonoursTheCORSAllowlist`, `TestAcceptWebSocket_SameOriginBehindCORS` |

**Deliberate limits.**
- A cross-origin browser client is refused unless the CORS allowlist (E12) names its origin
  explicitly (E15.10); the `*` wildcard does not open sockets.
- With a timeout of 0 the terminal writers use the caller's context as is: a cancelled
  context then sends only the close frame.

---

## E16. Browser stream auth: tickets

**Code.** `go/lib/restgw/ws_auth.go` — `NewWSAuth`, `WSAuthConfig`, `WSAuthTicketPrincipal`, `MaxTicketAuthorizationBytes`; `go/lib/restgw/ticket.go` — `MemoryTicketStore`, `NewMemoryTicketStore`, `WithMaxTickets`, `WithMaxTicketBytes`, `WithMaxTicketsPerAddress`, `ErrTicketStoreFull`, `ErrTicketAddressFull`, `NewTicketIssuer`, `TicketIssuerConfig`.

**Purpose.** Browsers cannot set `Authorization` on `EventSource` or `WebSocket`; they trade it
for a one-shot ticket and pass `?ticket=`.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `WSAuthConfig.Modes` | `header` | `ticket` or both; an unknown mode, nil `Inner`, or ticket mode without a store → panic at construction |
| `TicketParam` | `ticket` | — |
| `TicketIssuerConfig.TTL` | 30 s | — |
| `MemoryTicketStore` janitor | every 60 s | A store at a limit also sweeps expired tickets itself before refusing |
| `WithMaxTickets(n)` | `DefaultMaxTickets` = 10 000 outstanding tickets | `n <= 0` keeps the default |
| `WithMaxTicketBytes(n)` | `DefaultMaxTicketBytes` = 16 MiB (ticket id, label keys and values, plus a fixed per-entry overhead) | `n <= 0` keeps the default |
| `WithMaxTicketsPerAddress(n)` | `DefaultMaxTicketsPerAddress` = 64 outstanding tickets per client address | `n <= 0` keeps the default. The address is `ClientAddrFrom` of `Issue`'s context: the one `ClientAddrMiddleware` resolved behind the trusted proxies, else the connection's peer (the issuer puts it there). `Issue` with no address in its context is bounded by the store limits only |
| `MaxTicketAuthorizationBytes` | 8 KiB, fixed | A longer `Authorization` value is refused by `WSAuthTicketPrincipal` with `ErrWSAuthTicketHeaderTooLarge` |
| Issuer method | POST | Anything else → 405 with `Allow`, code `UNIMPLEMENTED` |
| Issuer statuses | 200 with the ticket | Principal failure → 401; oversized `Authorization` → 431 with code `INVALID_ARGUMENT`; address at its cap → 429 `RESOURCE_EXHAUSTED` with `Retry-After: 1`; full store → 503 with `Retry-After: 1`; any other store failure → 500. Every refusal is the JSON error envelope (E3) |

**Shares.** E5 (`RequireAuth`), E17 (the promoted header keeps re-auth working), E6 (the
promotion marker header forces a cache bypass on probes).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E16.1 | Tickets MUST be one-shot and expire; unknown, expired and spent tickets MUST be indistinguishable (all `ErrTicketInvalid`); of concurrent redemptions of one ticket exactly one MUST succeed | `TestTicket_OneShot`, `TestTicket_TTLExpiry`, `TestTicket_UnknownInvalid`, `TestTicket_EmptyInvalid`, `TestTicket_ConcurrentRedeemsAdmitOne` |
| E16.2 | Ticket-only mode MUST refuse a request without a ticket even if it carries `Authorization` | `TestWSAuth_TicketOnly_NoTicket_FailsFast`, `TestWSAuth_TicketOnlyStillRefusesAClientSuppliedBearer` |
| E16.3 | In header-and-ticket mode a header MUST win | `TestWSAuth_HeaderAndTicket_HeaderWins` |
| E16.4 | A redeemed ticket MUST be promoted to `Authorization` on the caller's request so later re-auth probes work, in both modes | `TestWatchStreamAuth_TicketStreamSurvivesTheTick`, `TestWatchStreamAuth_TicketOnlyModeSurvivesTheTick` |
| E16.5 | Issuer responses MUST be `no-store` with `Vary: Authorization, Cookie` | `TestTicketIssuer_HappyPOST` |
| E16.6 | A client MUST NOT be able to present the promotion marker (a per-instance 256-bit random value, compared in constant time here and in `dpopgw`) | `TestWSAuth_TicketOnly_ClientCannotPresentThePromotionMarker`, `TestWSAuth_PromotionMarkerIsPerInstance`, `TestWSAuth_TicketOnlyStillRefusesAClientSuppliedBearer` |
| E16.7 | The default store MUST NOT grow memory without bound: outstanding tickets and the bytes they hold are both capped, and a redeemed or expired ticket frees its share. The sweep a full store runs before refusing MUST cost what expired (tickets are kept in expiry order), not a walk over every live ticket | `TestTicketIssuer_FloodIsBounded`, `TestTicketStore_ByteBudget`, `TestTicketStore_RedeemFreesCapacity`, `TestMemoryTicketStore_FullStoreSweepsExpired`, `TestMemoryTicketStore_FullStoreSweepCostsOnlyWhatExpired` |
| E16.8 | A full store MUST refuse a new ticket with `ErrTicketStoreFull`, answered by the issuer as 503 with `Retry-After`; it MUST NOT evict a ticket already handed out | `TestTicketIssuer_FloodIsBounded`, `TestTicketStore_RedeemFreesCapacity` |
| E16.9 | An `Authorization` value longer than `MaxTicketAuthorizationBytes` MUST be answered 431 and store nothing; a value at the limit is accepted | `TestTicketIssuer_OversizedAuthorization` |
| E16.10 | Every issuer refusal MUST be the JSON error envelope with a catalog sentence; the detail goes to observability | `TestTicketIssuer_ErrorsAreTheEnvelope` |
| E16.11 | One client address MUST NOT be able to fill the default store: it holds at most `DefaultMaxTicketsPerAddress` outstanding tickets, the next is refused 429 with `Retry-After` while other addresses keep getting tickets, and a redeemed or expired ticket gives its slot back. The address is the resolved client behind trusted proxies; an untrusted peer cannot choose one by `X-Forwarded-For`. A refusal at the cap looks at that address's own tickets only, never sweeps the store | `TestTicketIssuer_OneAddressCannotFillTheStore`, `TestTicketIssuer_PerAddressCapUsesTheResolvedClient` |

**Deliberate limits.**
- `MemoryTicketStore` is per process: issuer and redeemer must be the same replica.
- `WSAuthTicketPrincipal` records only `Authorization`; cookie-only sessions cannot obtain
  tickets.
- The issuer does not validate the credential (redeem does), so tickets are minted for any
  request that carries one; the store limits, not validation, bound what that costs, and the
  per-address share (E16.11) keeps one address from spending them all. Many addresses together
  can still fill the store until the TTL frees it.
- A full store delays new tickets until redeems or the TTL free room; it does not make room by
  evicting.

---

## E17. Stream re-authentication watchdog

**Code.** `go/lib/restgw/stream_reauth.go` — `WatchStreamAuth`.

**Purpose.** Re-runs the surface auth function against the stream's original request every
interval and cancels the stream context when auth definitely refuses. A definite refusal is
`UNAUTHENTICATED` or `PERMISSION_DENIED` from the auth method, or the ticket sentinels
`ErrTicketInvalid` / `ErrWSAuthNoTicket`. Any other result (a timeout, `UNAVAILABLE`, a non-status
error) is "no verdict". After each answered probe the watchdog publishes the latest verdict on
the stream context, which the `w17-events` hub reads (E18).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `<PREFIX>_STREAM_REAUTH_SECONDS` | 5 min | Unparseable → 5 min; `<= 0` → off |
| Probe timeout | 10 s | Fixed |
| Retry after "no verdict" | 5 s, growing up to the interval | Fixed |
| Report of "no verdict" | exception channel, at most once per minute per process | Fixed |
| `authFn == nil` or `r == nil` | — | Off |

**Shares.** E6 (a cached verdict delays revocation), E7, E16, E18.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E17.1 | A definite refusal MUST cancel the returned context | `TestWatchStreamAuth_CancelsWhenAuthStartsFailing`, `TestWatchStreamAuth_DefiniteRefusalsCancel` |
| E17.2 | A probe that times out MUST NOT be treated as revocation | `TestWatchStreamAuth_ProbeTimeoutIsNotARevocation` |
| E17.3 | The probe MUST be independent of the stream's own cancellation | `TestWatchStreamAuth_ProbeDoesNotInheritStreamCancellation` |
| E17.4 | Disabled MUST return the input context and a no-op stop: an interval `<= 0`, a nil `authFn`, and `NoAuth()` itself (recognised by `IsNoAuth`; a wrapper around it is polled) | `TestWatchStreamAuth_DisabledIsAPassThrough`, `TestWatchStreamAuth_NilAuthIsAPassThrough`, `TestWatchStreamAuth_NoAuthStartsNoWatchdog` |
| E17.5 | The watchdog goroutine MUST exit when the stream ends (stop or parent cancel) | `TestWatchStreamAuth_EndsWithTheStream` |
| E17.6 | An auth-backend outage of any kind MUST NOT disconnect every stream: only a definite refusal revokes | `TestWatchStreamAuth_FastBackendFailureIsNotARevocation`, `TestW17Events_AuthOutageKeepsTheStream` |
| E17.7 | A probe without a verdict MUST be reported (throttled to one report per minute per process) and retried with a backoff from 5 s up to the interval | `TestReportUnansweredReauth_ReportedAndThrottled`, `TestStreamReauthRetryDelay` |
| E17.8 | A revocation during an outage MUST take effect at the first answer after the backend recovers | `TestWatchStreamAuth_RevocationLandsAfterTheOutage` |

**Deliberate limits.**
- An auth function revokes only by returning `UNAUTHENTICATED` or `PERMISSION_DENIED` (or a
  ticket sentinel); a plain error is read as "no verdict". Generated auth functions return those
  codes; a hand-written one must too.

---

## E18. The reserved `w17-events` channel

**Code.** `go/lib/restgw/w17events.go` — `HandleW17Events`; `go/lib/restgw/w17events_eventbus.go` — `EventbusEventSource`.

**Purpose.** One SSE endpoint per surface that fans out bus events by topic, with per-principal
label isolation.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `?topics=A,B` | — | Empty → heartbeat only |
| Heartbeat argument | 30 s | `<= 0` → 30 s |
| Per-write deadline | 30 s | Fixed |
| Per-client queue | 64 frames | A full queue drops frames |
| Subscribe failure | 503 `UNAVAILABLE` | JSON error envelope, sent before any SSE header |
| Channels, transcode, principal-labels functions | from generated main | — |

**Shares.** `go/lib/eventbus` subscribers; E5 and E16 (`RequireAuth` and tickets);
`go/core/lifecycle` drain signal; `go/lib/principal` labels.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E18.1 | Only subscribed topics MUST be delivered | `TestHandleW17Events_FramesFilteredByTopic`, `TestEventbusEventSource_ForwardsMatchingTopic` |
| E18.2 | With isolation on (a labels deriver set), an unlabelled event MUST reach nobody and a labelled event MUST reach only principals holding every label | `TestEventbusEventSource_LabelFiltering`, `TestEventbusEventSource_UnlabelledEventNoCrossOrg`, `TestEventbusEventSource_UnlabelledEventDeniedToUnresolvedPrincipal` |
| E18.3 | There MUST be one bus subscription per channel regardless of client count | `TestEventbusEventSource_SharedHubSingleSubscriber` |
| E18.4 | A failed lazy open MUST NOT wedge the hub and MUST drain what it opened | `w17events_ensureopen_test.go` (all four) |
| E18.5 | A slow client MAY lose frames but MUST NOT block other clients | `TestEventbusEventSource_SlowClientLosesOnlyItsOwnFrames` |
| E18.6 | The handler MUST return on client disconnect, on drain, and on a write error or deadline | `w17events_drain_test.go` (both), `TestHandleW17Events_CtxCancelEndsHandler`, `TestHandleW17Events_StalledClientEndsWithinTheWriteDeadline` |
| E18.7 | Every replica MUST receive every event | `w17events_replicas_test.go` |
| E18.8 | A subscribe failure MUST NOT reveal internal detail to the client: it answers 503 `UNAVAILABLE` in the envelope, without broker channel names or broker error text | `TestHandleW17Events_SubscribeError`, `TestHandleW17Events_NoSource` |
| E18.9 | A revoked credential or removed membership MUST stop delivery on an open connection: under the re-auth watchdog (E17), a refusal ends the stream, and `EventbusEventSource` ends a client whose labels, derived again from the latest verdict, differ from those at connect | `TestW17Events_RevokedCredentialEndsTheStream`, `TestW17Events_ChangedMembershipEndsTheStream` |
| E18.10 | A verdict with the same labels MUST keep the stream, even when the auth response bytes differ | `TestW17Events_SameLabelsKeepTheStream` |
| E18.11 | An envelope the hub cannot transcode MUST be logged with channel, topic and cause and reported; the event is dropped. The log line and the report MUST be throttled to one per topic per minute, the next one counting the failures suppressed since | `TestEventbusEventSource_TranscodeErrorIsLogged`, `TestEventbusEventSource_TranscodeReportIsThrottledPerTopic` |

**Deliberate limits.**
- E18.9 holds only when the route runs `HandleW17Events` on the context `WatchStreamAuth`
  returns; generated code must mount it that way.
- Only `EventbusEventSource` acts on changed labels; a custom `EventSource` sees revocation only.
- A client ended for changed labels reconnects and is admitted on its current principal; frames
  are never filtered by a mix of old and new labels.

---

## E19. Public-method rate-limit adapters

**Code.** `go/lib/restgw/publiclimit.go` — `AdmitPublic`, `AdmitPublicStream`, `AdmitPublicStreamOf`, `NonceChallenge`, `WriteTooManyRequests`, `WriteTooManyRequestsCtx`.

**Purpose.** Applies the per-client limiter (E26) to REST methods excluded from auth: a unary
method holds a token while it runs and keeps it charged only on failure (status ≥ 400 except a
DPoP nonce challenge, or nothing written); streams are charged on every open. With per-method
limits (`ratelimit.Methods`, E26) a unary method passes its own limiter (`Methods.For(key)`) and a
stream passes the transport's stream cap and its method's limiter (`AdmitPublicStreamOf`).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| Limiter | from generated main: `Methods.For(<KEY>)` per public method, `Methods.Streams()` for the stream cap | nil admits everything (an unlisted or switched-off method) |
| `Retry-After` | 60 | Fixed |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E19.1 | A drained bucket MUST answer 429 `RESOURCE_EXHAUSTED` before the handler runs, with the catalog sentence in the request's locale | `TestAdmitPublic_ChargesFailuresPerClient`, `TestAdmitPublic_RefusalIsTheCatalogSentence` |
| E19.2 | Only responses with status ≥ 400 (except a DPoP nonce challenge, E19.5), and handlers that wrote nothing, MUST stay charged; a success (including an implicit 200) MUST return its token | `TestAdmitPublic_ImplicitOKAndUnwrap`, `TestAdmitPublic_SuccessReturnsItsToken`, `TestAdmitPublic_NothingWrittenIsCharged` |
| E19.3 | Each stream open MUST be charged; the writer MUST NOT be wrapped (flush and hijack keep working) | `TestAdmitPublicStream_ChargesEveryStream` |
| E19.4 | Concurrent requests MUST NOT exceed the configured budget: each request in flight holds its own token | `TestAdmitPublic_ConcurrentFailuresStayWithinTheBurst` |
| E19.5 | A DPoP nonce challenge (401 with `WWW-Authenticate: DPoP error="use_dpop_nonce"`) MUST give its token back: nothing was checked, and a new device's first sign-in must not spend the address's guess budget. `NonceChallenge` MUST agree with the DPoP package's own reading of the header. The only writer of that header on a REST surface is the DPoP gate (E37) | `TestAdmitPublic_ANonceChallengeIsNotCharged`, `TestNonceChallenge_AgreesWithDPoP` |
| E19.6 | `AdmitPublicStreamOf(streams, l)` MUST refuse, without spending a token, a client at the stream cap of `streams`, charge one token of `l` per opened stream, and stop counting the stream when its request ends; a stream `l` refuses MUST give its cap slot back; both nil admit everything | `TestAdmitPublicStreamOf_CapOnStreamsTokenOnTheMethod`, `TestAdmitPublicStream_CapsOpenStreamsAndFreesAClosedOne`, `TestAdmitPublicStream_NoCapByDefault`, `TestOpenStream_CapHoldsWhileTheRateIsOff` |

**Deliberate limits.**
- The bound on nonce-challenge churn is the DPoP mint limiter in front of unbound proofs, not this
  limiter.

---

## E20. Multipart uploads

**Code.** `go/lib/restgw/upload.go` — `ProcessFilePart`, `FilePartConfig`, `WriteUploadError`, `WriteUploadErrorCtx`, `RollbackUploads`.

**Purpose.** Streams one multipart part to a staging file with a per-file size cap and an
extension allowlist, publishes it to a KV driver under a key of its own (the body's sha256 plus a
random 128-bit suffix), and rolls back on a later failure.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `FormName`, `Driver` | — | Required |
| `TmpDir` | driver's staging dir, else `os.TempDir()` | — |
| `BucketPath`, `ExpectedObjects`, `MaxPerBucket` | — | — |
| `MaxSizeBytes` | — | `0` = unlimited (generated code never uses 0); `>= math.MaxInt64` cannot be an `int64` limit and is no cap either (the whole body is stored, never an empty object) |
| `AllowedExtensions` | — | `*` = any; empty = reject all |

**Shares.** `go/lib/kvfs` (`BuildKey`, drivers); E21 (downloads read the same keys). The
request-wide body cap is the generated prelude's `http.MaxBytesReader`, not this package.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E20.1 | A part over `MaxSizeBytes` MUST be refused with `ErrUploadTooLarge` and its staging file removed | `TestProcessFilePart_TooLarge`, `TestProcessFilePart_TooLargeLeavesNoStagingFile` |
| E20.2 | A missing part MUST give `ErrFilePartMissing`; a wrong or absent extension `ErrUploadBadExt` | `TestProcessFilePart_MissingPart`, `TestProcessFilePart_BadExtension`, `TestProcessFilePart_NoExtensionRejected` |
| E20.3 | Every upload MUST be stored under its own object key, `<sha256>-<random 128-bit suffix>`; identical bodies MUST get distinct objects | `TestProcessFilePart_IdenticalBodiesGetDistinctObjects` |
| E20.4 | The staging file MUST be removed after a copy-style publish | `TestProcessFilePart_RemovesTempFileOnCopyDriver` |
| E20.5 | Non-sentinel errors MUST be logged and answered as a generic 500 | `TestWriteUploadError_MasksInternalError` |
| E20.6 | `RollbackUploads` MUST be best-effort and idempotent | `TestRollbackUploads_BestEffortAndIdempotent` |
| E20.7 | An unbounded request body MUST NOT be spilled to disk (relies on the generated `MaxBytesReader`) | no test |
| E20.8 | Rollback MUST NOT delete an object another request references, including one with identical bytes that committed earlier or is still in flight | `TestRollbackUploads_KeepsAnotherRequestsIdenticalObject`, `TestRollbackUploads_ConcurrentIdenticalUploads` |
| E20.9 | Upload refusals MUST NOT show developer prose or configuration to the client: each sentinel answers one of the upload msgids (`MsgidUploadMissing`, `MsgidUploadTooLarge`, `MsgidUploadBadType`), and the allowlist and size limit go to the operator channel | `TestWriteUploadErrorCtx_RefusalsAreCatalogSentences`, `TestVocabulary_CarriesTheUploadSentences` |
| E20.10 | A `MaxSizeBytes` at or past `math.MaxInt64` MUST be no cap: the whole body is stored | `TestProcessFilePart_MaxSizeAtTheInt64CeilingIsNoCap` |

**Deliberate limits.**
- Content is not sniffed; only the filename extension is checked.
- Uploads are not deduplicated: identical bodies are stored once per upload.

---

## E21. Downloads

**Code.** `go/lib/restgw/download.go` — `NewDownloadConfig`, `ServeDownload`, `BuildDownloadURL`, `VariantKey`; `go/lib/restgw/variant_render.go` — `SetMaxConcurrentVariantRenders`; `go/lib/restgw/variant_queue.go` — `StartVariantWorkers`, `VariantWorkersFromEnv`.

**Purpose.** Serves stored objects by URL with longest-prefix bucket matching, ETag, ranges and a
forced non-renderable content type; serves an image field's declared variants
(`?variant=<name>`), rendering one on its first request and storing it beside the original.

**Configuration.** `NewDownloadConfig(prefix, fields, cacheControl, asAttachment, disableETag,
disableRange)`.

| Setting | Default | Invalid or edge values |
|---|---|---|
| `SetMaxConcurrentVariantRenders(n)` | `DefaultMaxConcurrentVariantRenders` = 2 per process | `n <= 0` restores the default. Bounds the renders download requests run at once; the background workers are bounded by their own count |
| Render slot wait | 10 s | Fixed; past it the request is answered 503 `UNAVAILABLE` with `Retry-After: 1` |
| `<PREFIX>_VARIANT_WORKERS` (`VariantWorkersFromEnv`) | 2 | `0` turns background rendering off; not a whole number `>= 0` → error |
| Variant queue | 1024 jobs | Fixed. A full queue drops the job instead of blocking the request that queued it; `Dropped()` counts the drops and is the only signal (nothing is reported); a dropped variant is rendered on its first request |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E21.1 | Any `.` or `..` segment (either slash) MUST answer 404 | `TestServeDownload_PathTraversal404`, `TestServeDownload_BackslashTraversal404` |
| E21.2 | An unknown bucket and a missing object MUST both answer 404 | `TestServeDownload_UnknownBucket_404`, `TestServeDownload_NotFound` |
| E21.3 | Responses MUST be `Content-Type: application/octet-stream` with `nosniff`, except an image field's original and its variants whose bytes sniff as PNG, JPEG, GIF or WebP, which carry that type (never SVG or HTML); `nosniff` always | `TestServeDownload_NoContentSniffXSS`, `TestServeDownload_AnImageFieldsOriginalCarriesItsRasterType` |
| E21.4 | Driver errors MUST become a generic 500 envelope, the driver's text reported to the operator as a fault | `TestServeDownload_StatError500`, `TestServeDownload_OpenErrors`, `TestServeDownload_ErrorsAreTheEnvelope` (driver failure) |
| E21.5 | URLs from `BuildDownloadURL` MUST resolve through `ServeDownload` | `TestDownloadURLRoundTrip` |
| E21.6 | Only GET and HEAD MUST be served | `TestServeDownload_DELETE_405`, `TestServeDownload_HEAD` |
| E21.7 | Every refusal, 404 included, MUST be the JSON error envelope; the detail goes to observability | `TestServeDownload_ErrorsAreTheEnvelope` |
| E21.8 | Only declared variant names MUST be served (400 otherwise); a variant MUST be rendered once and stored under `<key>~<name>`; a missing original → 404, a non-image or an oversized source → 415 | `TestServeDownload_VariantIsRenderedOnceAndStored`, `TestServeDownload_VariantRefusals` |
| E21.9 | Concurrent first requests of one variant in a process MUST render it once and share the outcome | `TestServeDownload_ConcurrentRequestsOfOneVariantRenderOnce` |
| E21.10 | Renders for download requests MUST NOT run more than the process bound at once (each decodes a whole original, up to ~200 MB); a request that gets no slot within the wait MUST be answered 503 with `Retry-After`, not queued without bound | `TestServeDownload_ConcurrentVariantRendersAreBounded`, `TestServeDownload_VariantRenderBusyIs503` |
| E21.11 | A variant MUST live and die with its original: when the original is gone (deleted by any writer, the business tier's file server included) a variant request MUST answer 404 and the stored variant MUST be removed | `TestServeDownload_VariantIsRenderedOnceAndStored` |
| E21.12 | A store that must ask for an object's size before it can seek (S3) MUST NOT be asked twice per download, and the bytes read to sniff an image's type MUST NOT be fetched again after the rewind: one HEAD and one GET per download of an original; ranges stay exact | `TestServeDownload_AnS3ImageIsOneHeadAndOneGet`, `TestServeDownload_S3RangesAreExact` |
| E21.13 | Variants MUST be queued for the background workers only after the request succeeded, rendered by them into the store, and a full queue MUST drop rather than block; an upload rollback MUST delete the object's `<handle>~<name>` variants with it | `TestVariantWorkers_RenderWhatASucceededRequestQueued`, `TestVariantWorkers_AFullQueueDropsRatherThanBlocks`, `TestRollbackUploads_DeletesTheVariantsToo` |

**Deliberate limits.**
- Authorization is per endpoint, not per object.
- The render bound and the sharing are per process: N replicas may render the same variant N
  times, and the store's atomic put keeps one copy.
- A busy refusal (503) is not reported to observability: it is the bound working, and a burst would
  be a burst of reports.
- A variant of a deleted original stays stored until it is next requested (E21.11): only the upload
  rollback knows the variant names, the business tier's file server deletes the original alone.

---

## E22. Browser redirects

**Code.** `go/lib/restgw/browserredirect.go` — `WriteBrowserRedirect`, `WriteBrowserRedirectExternal`, `IsSiteRelativeRedirect`.

**Purpose.** Redirects a browser (for example after sign-in), optionally with a token placed in
the URL fragment, never the query.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E22.1 | Site-only mode MUST accept only `/path` (not `//`, `/\`, `://`, control characters) | `TestIsSiteRelativeRedirect`, `TestWriteBrowserRedirect_RefusesATargetThatLeavesTheSite` |
| E22.2 | External mode MUST accept only absolute `http(s)` URLs | `TestWriteBrowserRedirectExternal_StillRefusesAScriptTarget` |
| E22.3 | The token MUST travel in the fragment and the response MUST be `no-store` | `TestWriteBrowserRedirect_SendsTheBrowserOnWithTheTokenInTheFragment`, `TestWriteBrowserRedirect_IsNotCacheable` |
| E22.4 | The token MUST own the fragment: a target that already carries a `#` MUST be refused (reported, 502) when a token is to be appended, and sent unchanged when none is | `TestWriteBrowserRedirect_TheTokenOwnsTheFragment` |

**Deliberate limits.**
- External mode allows plain `http`.

---

## E23. Pagination links

**Code.** `go/lib/restgw/pagination.go`.

**Purpose.** Builds `Link: <…>; rel="next"|"prev"` headers from the current URL, as
origin-relative references (`</path?cursor=…>`, RFC 8288 §3.2).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E23.1 | Existing query parameters MUST be kept and `cursor` replaced | `pagination_test.go` (all), `TestNextPageURL` |
| E23.2 | Link targets MUST be origin-relative: `Host`, `X-Forwarded-Proto` and the connection's TLS state MUST NOT shape them | `TestSetNextPageLink_IgnoresCallerSuppliedOrigin`, `TestSetNextPageLink_IgnoresXForwardedProto`, `TestSetNextPageLink_TLSStaysRelative`, `TestSetNextPageLink_BasicHeader` |
| E23.3 | A link target MUST stay on the origin whatever the path: a leading `//` is written as `/.//` and a backslash is percent-encoded | `TestSetNextPageLink_PathNeverReadsAsAHost` |

**Deliberate limits.**
- Clients resolve the reference against the request URL (as browsers and RFC 8288 clients do);
  a client that needs an absolute URL builds it itself.

---

## E24. Query-string enum parsing

**Code.** `go/lib/restgw/queryenum.go` — `SetEnumField`.

**Purpose.** Accepts an enum query parameter by name or number.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E24.1 | A name or declared number MUST be accepted; anything else MUST be an error listing the accepted values | `queryenum_test.go` (all) |

**Deliberate limits.**
- The error text names the proto enum's full name; callers must route it through
  `WriteBadInput` (operator-only). The SDK does not enforce this.

---

## E25. Health handler

**Code.** `go/lib/restgw` — `HealthHandler`.

`HealthHandler()` delegates to `go/core/healthz` (see the HTTP liveness endpoint in
[server.md](server.md)).

| ID | Guarantee | Test |
|---|---|---|
| E25.1 | The gateway health route MUST answer as `core/healthz` does | `health_test.go` (both) |

---

## E26. Per-client rate limiter

**Code.** `go/lib/ratelimit/ratelimit.go` — `Limiter`, `FromEnv`, `FromEnvScope`, `Allow`, `Reserve`, `ReserveRequest`, `AllowChargeable`, `OpenStream`, `TrustPrivateRanges`; `go/lib/ratelimit/methods.go` — `NewMethods`, `Method`, `Methods.For`, `Methods.Streams`, `Methods.TrustedProxies`; `go/lib/restgw/publiclimit.go` — `AdmitPublic`, `AdmitPublicStream`, `AdmitPublicStreamOf`.

**Purpose.** A token bucket per client address for methods that take no credential, so guessing
is bounded without a global cap.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `<PREFIX>_RATELIMIT_PER_MINUTE` | 30 | float; `<= 0` disables |
| `<PREFIX>_RATELIMIT_BURST` | 10 | int > 0 |
| `<PREFIX>_RATELIMIT_TRUSTED_PROXIES` | none: every caller is keyed by its connection's address | Comma-separated CIDRs or bare addresses; `private` adds the loopback, RFC 1918 and IPv6 unique local (`fc00::/7`) ranges — every range the untrusted-forwarder warning calls private (combinable with CIDRs); `none` states the default; any other entry is logged once and skipped. List exactly the hops that terminate HTTP and append to `X-Forwarded-For` |
| `<PREFIX>_RATELIMIT_MAX_STREAMS` | 0: no cap | Opt-in cap on the public streams one client holds open at once; a value that is not a whole number `>= 0` is logged once and caps nothing. Too many streams is an overload, not a breach, so nothing is capped unasked. Independent of the rate: with `PER_MINUTE <= 0` (the scope's or the transport's) and a cap set, `New` builds a limiter that spends no token and still caps streams |
| `FromEnvScope(prefix, scope, transport)` | `<PREFIX>_<SCOPE>_RATELIMIT_*` | The unscoped `<PREFIX>_RATELIMIT_*` form is read with a one-time warning; `_<TRANSPORT>_PER_MINUTE` / `_BURST` override per transport; an off limiter is logged once |
| `NewMethods(prefix, scope, transport, methods...)` | one limiter per listed method, each with its own bucket per address | Precedence per method, most specific first: (1) `<PREFIX>_<SCOPE>_RATELIMIT_<KEY>_PER_MINUTE` / `_BURST` (`<= 0` switches the method off, logged once); (2) the scope or transport switched off (`PER_MINUTE <= 0`) switches every method off, a declared threshold included; (3) the threshold the method declares (`public_rate` / `public_limits[].rate`); (4) the scope's values. Trusted proxies, TTL and the key ceiling are the scope's for every method. `<KEY>` is `<SERVICE>_<METHOD>` in upper snake case |
| `TTL` | 10 min | Struct field only |
| `MaxKeys` | 10 000 | Struct field only; reaching it evicts the least recently seen bucket |
| Malformed `PER_MINUTE` / `BURST` | — | Ignored silently; the previous value stands. `NaN` and infinities are malformed (scope, transport and `<KEY>` variables alike) |
| `RequireTrustedProxies(prefix, scope)` | — | Boot check the generated main runs: outside `W17_ENV=dev` it returns an error naming `<PREFIX>_<SCOPE>_RATELIMIT_TRUSTED_PROXIES` and the fix unless that variable or the bare `<PREFIX>_RATELIMIT_TRUSTED_PROXIES` is non-blank. Presence is all it checks: a value whose every entry is skipped as malformed passes and trusts nobody |

**Shares.** E19 (REST adapters); the gRPC transport through `Allow(ctx)` (`peer` and
`x-forwarded-for` metadata); admin sign-in.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E26.1 | Unset environment MUST mean on, at the defaults | `TestFromEnvDefaultsAreOn` |
| E26.2 | Burst then deny; keys MUST be independent | `TestBurstThenDeny`, `TestKeysAreIndependent` |
| E26.3 | `X-Forwarded-For` MUST be believed only from a configured proxy and read right-to-left, taking the first untrusted hop; a hop that is not an address MUST end the walk; an IPv4-mapped peer MUST match IPv4 prefixes | `TestForwardedIgnoredFromUntrustedPeer`, `TestForwardedPicksRightmostUntrusted`, `TestRequestKey_ForwardedRules`, `TestForwardedUnparseableHopStopsTheWalk`, `TestTrustedProxyMatchesMappedPeer` |
| E26.4 | IPv6 MUST be bucketed per /64 | `TestLimiter_IPv6BucketsByPrefixNotByAddress` |
| E26.5 | A trusted peer that forwarded no address MUST log a collapse warning (at most hourly) and keep limiting | `TestLimiter_WarnsWhenEveryCallerCollapsesIntoOneBucket` |
| E26.6 | The key count MUST stay ≤ `MaxKeys`; eviction MUST remove the least recently seen bucket (an idle one whenever one exists) and never the bucket just created | `TestEvictionRespectsMaxKeys`, `TestLimiter_EvictsTheLeastRecentlySeen`, `TestLimiter_EvictsIdleKeysFirst` |
| E26.7 | `AllowChargeable` MUST take the token at admission and give it back when the call's context ends without `charge`; `charge` MUST be idempotent; a nil limiter admits | `TestAllowChargeable_ChargesOnlyFailures`, `TestAllowChargeable_ChargeIsIdempotentAndNilSafe`, `TestAllowChargeable_RefundFollowsTheContext`, `TestAllowChargeableRequest_ChargesOnlyFailures` |
| E26.8 | An unparseable peer MUST share one `unknown` bucket | `TestUnknownPeerSharesOneBucket` |
| E26.9 | A client MUST NOT be able to choose its own bucket: with the default configuration a forwarded header is ignored, whatever the peer's range | `TestForwardedFromUnconfiguredPrivatePeerIsIgnored`, `TestForwardedIgnoredFromUntrustedPeer` |
| E26.10 | Concurrency MUST NOT multiply the per-client budget: every attempt in flight holds its own token | `TestChargeable_ConcurrentFailuresStayWithinTheBudget`, `TestAdmitPublic_ConcurrentFailuresStayWithinTheBurst` |
| E26.11 | The limiter MUST NOT become a CPU sink under a stream of fresh keys: eviction at the ceiling is constant time (buckets sit on a recency list) | `TestLimiter_FreshKeysAtTheCeilingStayCheap`, `BenchmarkLimiter_FreshKeyAtTheCeiling`, `BenchmarkLimiter_KnownKey` |
| E26.12 | Unset `TRUSTED_PROXIES` MUST trust no proxy; `private` MUST trust the loopback, RFC 1918 and IPv6 unique local (`fc00::/7`) ranges only when set, together with any listed CIDRs; a bare address MUST trust exactly that host | `TestFromEnvDefaultsAreOn`, `TestTrustedProxiesPrivateKeywordIsOptIn` |
| E26.13 | A private-range peer that sends `X-Forwarded-For` without being a configured proxy MUST be keyed by its own address and produce a warning (at most hourly) naming `_RATELIMIT_TRUSTED_PROXIES` | `TestForwardedFromUnconfiguredPrivatePeerIsIgnored`, `TestUntrustedForwarderWarningIsHourly` |
| E26.14 | `Reserve` MUST take the token at admission; `done(false)` MUST give it back, `done(true)` MUST keep it, and only the first call counts | `TestReserve_SettlesOnce` |
| E26.15 | Without `MAX_STREAMS` no stream is capped. With it, a client already holding that many open public streams (SSE and WebSocket together) MUST be refused with 429 without spending a token, other clients MUST be unaffected, and a stream MUST stop counting once its handler returned; a release frees exactly one slot. The cap MUST hold while the per-minute rate is off — the scope's, the transport's or a plain config's — and such a limiter MUST spend no token | `TestOpenStream_CapHoldsWhileTheRateIsOff`, `TestFromEnv_MaxStreamsIsOffUnlessSet`, `TestOpenStream_NoCapAdmitsEveryStream`, `TestOpenStream_CapsOpenStreamsPerClient`, `TestAdmitPublicStream_CapsOpenStreamsAndFreesAClosedOne`, `TestAdmitPublicStream_NoCapByDefault` |
| E26.16 | `ClientIP` MUST read the client as the limiter keys it, as the address itself: the peer, unless it is a trusted proxy — then the right-most untrusted `X-Forwarded-For` hop; an unusable hop leaves the peer. | `TestClientIP` |
| E26.17 | Each listed method MUST have its own bucket per address: spending one method's budget MUST leave another's whole | `TestMethods_EachMethodHasItsOwnBucket` |
| E26.18 | A method that is not listed MUST NOT be limited: `For` answers nil, which admits everything; a nil `Methods` limits nothing | `TestMethods_AnUnlistedMethodIsNotLimited` |
| E26.19 | A method's limiter MUST follow the `NewMethods` precedence: its own variable, then the scope or transport switched off, then its declared threshold, then the scope's values; its own variable revives it under a scope switched off | `TestMethods_ConfigPrecedence` |
| E26.20 | The scope's trusted proxies, TTL, key ceiling and stream cap MUST reach every method (the stream cap through `Streams()` only) | `TestMethods_ScopeSettingsReachEveryMethod`, `TestOpenStream_CapHoldsWhileTheRateIsOff` |
| E26.21 | A `PER_MINUTE` of `NaN` or an infinity MUST NOT switch a limiter on with a bucket that never empties, nor switch it off: like any malformed value it MUST leave the previous value standing, for the scope's and for a method's variable | `TestPerMinute_NotAFiniteNumberIsMalformed` |
| E26.22 | `RequireTrustedProxies` MUST refuse a start outside `W17_ENV=dev` while neither the scoped nor the bare `TRUSTED_PROXIES` variable is set (blank counts as unset, another scope's variable does not count), with an error naming the variable and the fix; `none`, CIDRs, the bare name and a development stack MUST pass | `TestRequireTrustedProxies` |
| E26.23 | `HTTPClientAddr` and `GRPCClientAddr` MUST give the `ClientIP` reading as text: unmapped (an IPv4 peer of a dual-stack listener as IPv4), without an IPv6 zone, and `""` for a peer that is no address (HTTP) or a context without a peer (gRPC) | `TestClientAddr_HTTPAndGRPC` |

**Deliberate limits.**
- The limiter is in-process: N replicas give N times the budget.
- Behind a terminator that is not configured as a trusted proxy, every client shares the
  terminator's bucket; the warning (E26.13) names the setting.
- `AllowChargeable` cannot hear a success, so a call whose context never ends keeps its token
  charged; `Reserve` settles explicitly.
- Which public methods are listed, and with which declared threshold, is the generated gateway's
  (`ratelimit.NewMethods(envPrefix, "PUBLIC", "REST"|"RPC", …)`); an endpoint left out is unlimited.

---

## E27. MCP server and transports

**Code.** `go/lib/mcp/server.go` — `NewServer`, `ServeStreamableHTTP`, `CallUnary`, `RecoverTool`; `go/lib/mcp/errors.go`; `go/lib/mcp/bodylimit.go` — `SetMaxRequestBodyBytes`; `go/lib/mcp/sessions.go` — `SetSessionLimits`, `SessionLimits`; `go/lib/mcp/paged.go` — `CallPaged`, `PagedTool`, `SetCursorKey`.

**Purpose.** Runs generated MCP tool proxies over stdio or streamable HTTP; each tool call is a
unary gRPC call using the w17 JSON dialect.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `W17_MCP_TRANSPORT` | `stdio` | `http` / `streamable` / `streamable_http` → HTTP; anything else → error |
| `W17_MCP_HTTP_ADDR` | `:8081` | — |
| Endpoint path | `/mcp` | Health at the `core/healthz` path |
| `ReadHeaderTimeout` | 10 s | — |
| Allowed browser origins | `SetAllowedOrigins(origins)`, else `W17_MCP_ALLOWED_ORIGINS` (comma-separated), else none | `*` accepts any; entries compare as `scheme://host[:port]`, case-insensitive. A request without `Origin` (every non-browser client) is unaffected; any other `Origin` → 403 before a session, a token check or a body read |
| Shutdown timeout | `W17_MCP_SHUTDOWN_TIMEOUT_SECONDS` via `lifecycle.ShutdownTimeoutFromEnv` | — |
| Request body cap | `SetMaxRequestBodyBytes(n)`, else `W17_MCP_MAX_BODY_BYTES`, else 10 MiB (`DefaultMaxRequestBodyBytes`, the REST default) | `n <= 0` restores the default; a non-numeric or non-positive variable is ignored. A declared `Content-Length` over the cap → 413 with a JSON-RPC error; a body without one is cut at the cap |
| Session idle TTL | `SetSessionLimits(SessionLimits{IdleTTL})`, else `W17_MCP_SESSION_IDLE_SECONDS`, else 30 min (`DefaultSessionIdleTTL`) | Only a positive value is read; a session cannot be kept forever. A session with an open notification stream is never idle |
| Live sessions per process | `SessionLimits.Max`, else `W17_MCP_MAX_SESSIONS`, else 10 000 (`DefaultMaxSessions`) | Only a positive value is read. Past it an `initialize` (or a GET opening a new session) → 503 with `Retry-After` and a JSON-RPC error |
| Live sessions per client address | `SessionLimits.MaxPerAddress`, else `W17_MCP_MAX_SESSIONS_PER_ADDRESS`, else 100 (`DefaultMaxSessionsPerAddress`) | Only a positive value is read. The address is resolved behind `SetTrustedProxies`. Past it → 429 with `Retry-After` |

**Shares.** `protojsonx` (E29), `go/core/lifecycle` drain, `go/core/healthz`, `observx`;
`restgw.ClientError` (E3) for tool errors.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E27.1 | A tool panic MUST become an error result; the process survives | `TestRecoverTool_PanicBecomesErrorResult` |
| E27.2 | Tool results MUST use proto names, integer enums and collapsed oneofs | `TestCallUnary_DecodesArgsAndMergesMetadata`, `TestCallUnary_ResultUsesProtoNamesAndIntegerEnums` |
| E27.3 | Unknown argument fields MUST be ignored | `TestUnmarshalProto_EmptyAndDecode` |
| E27.4 | The long-lived GET stream MUST end at shutdown start; POST and DELETE keep the drain budget | `serve_shutdown_test.go` (both) |
| E27.5 | The health route MUST be answered outside MCP auth | `healthz_test.go` |
| E27.6 | Tool and auth errors MUST NOT return backend or developer prose to the client: no backend status message, auth-backend text, resolver error or decode detail | `TestCallUnary_BackendErrorIsSanitised`, `TestCallUnary_AuthBackendErrorIsSanitised`, `TestCallUnary_NonStatusErrorIsInternal`, `TestCallUnary_DecodeError`, `TestCallUnary_GateResolverError` |
| E27.7 | The HTTP transport MUST NOT read unbounded request bodies: a declared length over the cap MUST be refused with 413 before the handler runs, and an undeclared body MUST stop at the cap | `TestLimitBody`, `TestMaxBodyBytes_DefaultAndOverrides`, `TestServeStreamableHTTP_RefusesOversizedBody` |
| E27.8 | Every `CallUnary` error MUST be a gRPC status carrying the code, the sentence a REST client reads for the same failure, and its field details; a non-status error MUST read as `INTERNAL` | `TestCallUnary_BackendErrorIsSanitised`, `TestCallUnary_PermissionDeniedIsAStatus`, `TestCallUnary_NonStatusErrorIsInternal` |
| E27.9 | Tool arguments MUST keep 64-bit integers exact over HTTP and stdio: the raw arguments are captured before the MCP library decodes them and handed to `CallUnary`; a refused call leaves no captured arguments behind | `TestServeStreamableHTTP_ToolArgumentsKeepSixtyFourBitNumbers`, `TestHandleMessage_ScopedContextKeepsSixtyFourBitNumbers`, `TestHandleMessage_RefusedCallLeavesNoCapture` |
| E27.10 | A backend error MUST be reported by code as E3.7 (the same `IsServerFault` set): refusals to the non-exception channel, faults to the exception channel | `TestCallUnary_BackendErrorsAreReportedByCode` |
| E27.11 | Each tool call MUST run with its own reporting scope (`observx.WithRequestScope`) | `TestAddTool_EachCallRunsInItsOwnReportingScope`, `TestRequestScope_KeepsBreadcrumbsPerRequest` |
| E27.12 | With `SetRequestEvents`, every call of a recorded tool MUST be recorded — a refused one too — with its request once decoded, the caller after auth and its gRPC code; an unknown tool records nothing. | `TestCallUnary_RecordsTheCall` |
| E27.13 | A streamable HTTP session that no request touched for the idle TTL, and that has no open notification stream, MUST be ended with all of its transport state (as a client's DELETE ends it); a session in use MUST be kept, and one whose stream ended goes idle from then | `TestServeStreamableHTTP_IdleSessionIsEnded`, `TestServeStreamableHTTP_OpenStreamKeepsItsSession` |
| E27.14 | The live sessions MUST stay within the per-address and the per-process cap: a request that would open one more is refused (429 per address, 503 in total, both with `Retry-After`) before the MCP library keeps anything; requests on a live session pass at the cap; an ended session frees its slot. On a protected resource (E28) the token check runs first, so a caller without a token takes no slot | `TestServeStreamableHTTP_SessionsAreCapped`, `TestSessionLimits_EnvAndDefaults` |
| E27.15 | The HTTP transport MUST refuse (403) a request whose browser `Origin` is not allowed — by default every one, the endpoint's own included, since a DNS-rebound page is same-origin by its Host — before a session is opened; a request without `Origin` MUST be served; a listed origin is served exactly as written, `*` accepts any, and the environment lists them when the code did not | `TestServeStreamableHTTP_RefusesAForeignOrigin`, `TestServeStreamableHTTP_AllowedOrigins` |
| E27.16 | A paged tool (`CallPaged`) MUST page as the REST endpoint of its method does (E23 and the generated REST handler): the `limit` argument clamped to the maximum and echoed in `paging.limit`, the default when omitted; the keyset boundaries, the limit and a cursor's cached total sent to the backend as paging metadata; `next_cursor` only on a full forward page or a backward one, `previous_cursor` only on a resumed page, a backward page returned in forward order, and an empty resumed page handing back a cursor the way the caller came. A `cursor` restores the request it was minted from; the other arguments are not read while one is given | `TestCallPaged_WalksForwardAndBackLikeREST`, `TestCallPaged_DefaultAndClampedLimit`, `TestCallPaged_AnEmptyResumedPageHandsBackTheWayItCame` |
| E27.17 | A paged tool's cursor MUST be signed (`SetCursorKey`) for the caller it was minted for — the user (`user_id`, field 2 of the auth response), the scopes and the broadcast labels of the call's auth metadata — and presented by another caller MUST be refused `INVALID_ARGUMENT` with a detail naming the argument | `TestCallPaged_ACursorOfAnotherCallerIsRefused` |
| E27.18 | A `cursor` that is not a string or does not decode, and a `limit` that is not a whole non-negative number, MUST be refused `INVALID_ARGUMENT` with a detail naming the argument, before the backend is called. The arguments are read in both shapes a call hands them over: decoded, and the raw JSON the HTTP transport captures | `TestCallPaged_ALimitThatIsNoPageSizeIsRefused`, `TestCallPaged_ReadsTheArgumentsTheHTTPTransportHandsOver` |

**Deliberate limits.**
- Unary tools only.
- A paged tool runs the one ORDER BY of its method (sort selector 0); a cursor minted under
  another one is refused.
- Session bounds are per process. A request naming a session this process does not hold is served
  without one (the transport validates the id's form only, so a session from another replica keeps
  working) and keeps nothing.
- The idle sweep runs every half TTL, so a session ends between 1 and 1.5 TTL after its last request.

---

## E28. MCP auth translation, permission gating and protected resource

**Code.** `go/lib/mcp/auth.go` — `DefaultAuthFunc`, `CollectAuthHeaders`, `SetAuthEnvPrefix`; `go/lib/mcp/server.go` — `SetPermResolver`, `SetPermScopesResolver`, `SetToolPerm`, `SetToolPerms`, `SetToolMethod`, `SetTrustedProxies`, `SetGatewayHeaders`, `WithInstructions`; `go/lib/mcp/resource.go` — `SetResourceServer`, `ResourceServer`, `ResourceServerFromEnv`, `ProtectedResourceMetadataPath`.

**Purpose.** Turns connection identity (HTTP headers, or the environment on stdio) into backend
metadata, and hides or refuses tools whose permission ids the caller's token does not cover. With
`SetResourceServer` the HTTP transport is an OAuth 2.1 protected resource (RFC 9728 metadata,
RFC 6750 challenges): every request to the MCP endpoint needs a bearer token the auth method
accepts for this resource.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `NewServer(name, version, auth)` | — | nil auth → empty metadata |
| `DefaultAuthFunc(keys...)` | — | Resolves each key from the connection's identity; gateway-owned keys dropped. Falls back to the process environment on stdio only |
| `SetAuthEnvPrefix(prefix)` | — | Environment prefix for the stdio identity; not attached to HTTP connections |
| `SetPermResolver(r)` | nil → no gating | — |
| `SetToolPerm(s)` | — | AND of all ids; `0` ignored |
| `SetPermScopesResolver(r)` | — | A resolver that also answers the auth response's scopes, so a caller who must name an organization is told `ORGANIZATION_REQUIRED`; backs the list filter too |
| `SetToolMethod(tool, fullMethod)` | none | The backing RPC the auth method is told as the call's method (`principal.MethodKey`) |
| `SetTrustedProxies(prefixes)` | none: the peer is the caller | Proxies whose `X-Forwarded-For` is believed for the caller's address (`principal.ClientAddrKey`), read right to left as E26 does; also the key of the session caps (E27.14) |
| `SetGatewayHeaders(map)` | none | Only the audience, membership-kinds, org-from and product keys, case-insensitive; any other key, or one given twice, panics at boot |
| `WithInstructions(text)` | none | The `instructions` of the initialize result |
| `SetResourceServer(rs)` | not a protected resource | `Resource` absolute, https (http only on loopback), no query or fragment; at least one authorization server, each https (loopback excepted); scopes default `["mcp"]`; anything else is an error. Serving one needs a resolver (`SetPermResolver`), else `ServeStreamableHTTP` refuses to start |
| `ResourceServerFromEnv(prefix, getenv)` | — | `<PREFIX>_MCP_PUBLIC_URL` and `<PREFIX>_MCP_AUTHORIZATION_SERVER` (comma-separated); either missing → error naming both |

**Shares.** `principal.IsGatewayOwnedKey`; the backend auth service.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E28.1 | With a resolver, `tools/list` MUST show a gated tool only if all its ids are held; a resolver error or panic MUST hide every gated tool | `TestFilterTools_GatedByPerms`, `TestFilterTools_AuthError_FailsClosed`, `TestResolvePermsSafe_PanicFailsClosed`, `TestSetToolPerms_ListHidesToolMissingAnyPerm` |
| E28.2 | `tools/call` MUST re-check permissions before decoding arguments or dialling | `TestCallUnary_Gate_DeniesWithoutPerm`, `TestCallUnary_Gate_DeniesBeforeDecode`, `TestSetToolPerms_CallRequiresEveryPerm` |
| E28.3 | Edge-reserved keys (`principal.IsEdgeReservedKey`: every gateway-owned key — `x-w17-*`, `w17-label-*`, `w17-tx-id`, `w17-conn-id` — plus `grpcgateway-*` and the `Grpc-Metadata-` form of a gateway-owned key) MUST NOT be forwarded from any source, environment, initialize parameters or HTTP headers | `TestDefaultAuthFunc_DropsGatewayOwnedNamespaces`, `TestCollectAuthHeaders_DropsReservedKeysFromEverySource` |
| E28.4 | HTTP headers MUST outrank the environment | `TestDefaultAuthFunc_HTTPWinsOverEnv`, `TestCollectAuthHeaders_Precedence` |
| E28.5 | Over HTTP, a caller's identity MUST come from that request only, never from the process environment; a caller that sends no credential has none | `TestConnInfo_HTTPCallerGetsNoEnvIdentity`, `TestDefaultAuthFunc_HTTPHasNoEnvFallback`, `TestServeStreamableHTTP_AnonymousCallerGetsNoEnvIdentity`, `TestCollectAuthHeaders_MergesAllSources` |
| E28.6 | Over HTTP no environment value MUST be forwarded to the auth backend; on stdio only `<PREFIX>_*` variables are | `TestConnInfo_HTTPCallerGetsNoEnvIdentity`, `TestServeStreamableHTTP_AnonymousCallerGetsNoEnvIdentity`, `TestSetAuthEnvPrefix_ScopesAndStrips` |
| E28.7 | The request context the gateway owns — the surface, the caller's address, the method, the MCP resource and the `SetGatewayHeaders` keys — MUST be written after every client source, so no client header, initialize parameter or environment variable can supply it; the address is never stamped on stdio | `TestCollectAuthHeaders_StampsTheRequestContext`, `TestSetGatewayHeaders_ReachTheAuthMethod`, `TestResourceServer_ResourceReachesTheAuthMethod` |
| E28.8 | Over HTTP the auth method MUST be told the tool's backing RPC (`SetToolMethod`) and the caller's address resolved behind the trusted proxies | `TestServeStreamableHTTP_TellsTheAuthMethodTheToolMethodAndTheResolvedAddress` |
| E28.9 | `SetGatewayHeaders` MUST accept only the gateway auth-context keys and panic on any other key or a duplicate | `TestSetGatewayHeaders_RefusesOtherKeys` |
| E28.10 | With a scopes resolver, a caller without the permission who holds it in some organization MUST be refused `ORGANIZATION_REQUIRED`, not `PERMISSION_DENIED`; the same resolver MUST back the list filter | `TestCallUnary_Gate_UnnamedOrganizationIsOrganizationRequired`, `TestCallUnary_Gate_WithoutTheHintStaysPermissionDenied`, `TestSetPermScopesResolver_BacksTheListFilter` |
| E28.11 | A protected resource MUST serve its RFC 9728 metadata (resource, authorization servers, scopes, `bearer_methods_supported: header`) at the well-known path and at it with the resource's path appended, with `Access-Control-Allow-Origin: *` | `TestResourceServer_Metadata` |
| E28.12 | A request without a bearer token MUST be answered 401 with `WWW-Authenticate: Bearer resource_metadata=…` and no error code, before the auth method or the MCP library is reached | `TestResourceServer_NoTokenIsAChallenge` |
| E28.13 | A token the auth method refuses (`UNAUTHENTICATED`, `NOT_FOUND`, `INVALID_ARGUMENT`) MUST be 401 `invalid_token`; an accepted token holding no permission MUST be 403 `insufficient_scope`; a token accepted but denied where the request asks (`PERMISSION_DENIED`) MUST be 403 with the refusal's envelope and no challenge; any other resolver error or a panic MUST be 503 and never reach the endpoint | `TestResourceServer_TokenOutcomes`, `TestResourceServer_AcceptedButDeniedIsNoChallenge` |
| E28.14 | The token MUST be checked with the auth method on every request, never from an earlier answer, so a revoked token is refused on its next request | `TestResourceServer_RevokedTokenIsRefusedAtOnce` |
| E28.15 | A broken protected-resource configuration MUST be an error before serving: a non-absolute, non-https (loopback excepted), query- or fragment-carrying resource, no or a non-https authorization server, missing environment, or no resolver | `TestSetResourceServer_RefusesABrokenConfiguration`, `TestResourceServerFromEnv` |

**Deliberate limits.**
- With no resolver every tool is open, even when permissions are recorded.
- On stdio every `<PREFIX>_*` variable is forwarded as a header; keep that prefix for identity
  values only.
- The resolver runs on every `tools/list` and every gated `tools/call`; there is no caching.
- The token check of a protected resource has no rate limit of its own in this package: each
  request costs one auth-method call; a limit in front is the deployment's.
- The audience check (a token issued for another resource) is the auth method's: this package
  only tells it the resource.

---

## E29. Oneof collapse and expand

**Code.** `go/lib/protojsonx/oneof.go` — `CollapseOneofs`, `ExpandOneofs`, `DecodeTree`.

**Purpose.** The dialect's oneof shape: one key per genuine oneof, message arms tagged with
`w17_discriminator`, scalar arms bare; expanded back before decode.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E29.1 | proto3 `optional` (synthetic oneof) MUST NOT be collapsed | `TestOneof_Proto3Optional_NotCollapsed` |
| E29.2 | Message, scalar, enum and object-WKT arms MUST round-trip | `TestCollapse_AllArmShapes`, `TestObjectWKT_RoundTrip` |
| E29.3 | Ambiguous bare values MUST be left unresolved by the expand; the strict input check refuses them before it runs (E2.9) | `TestExpand_Ambiguities`, `TestJSONInputGolden` |
| E29.4 | A oneof key MUST be its proto name; a lowerCamel oneof key is refused by the proto-name check before the expand (E2.9) | `TestExpand_CamelCaseOneofKey` (single-word identity), `TestExpand_SnakeCaseOneofKey`, `TestJSONInputGolden` |
| E29.5 | Malformed JSON MUST pass through unchanged so protojson reports it | `TestExpand_NonObjectAndMalformed` |
| E29.6 | Reshaping MUST NOT change any value: numbers are decoded with `UseNumber` and written back as their original text | `TestExpand_KeepsNumbersExact`, `TestCollapse_KeepsNumbersExact`, `TestMarshalProto_ReshapedResponseKeepsValues` |
| E29.7 | `DecodeTree` MUST refuse trailing data after the JSON value | `TestDecodeTree_RejectsTrailingData` |

**Deliberate limits.**
- At most one bare arm per JSON primitive kind.
- An unknown discriminator leaves the oneof key in place in the expand; on a request it never
  gets there, refused by the strict input check (E2.9).

---

## E30. Client dial

**Code.** `go/lib/grpcclient/grpcclient.go` — `Dial`, `TLSDialOption`, `ClientTLSConfig`, `InternalTLSEnabled`, `DefaultServiceConfig`.

**Purpose.** One dial path for gateway → backend: the stack-wide TLS posture, OTel client spans,
retry of `UNAVAILABLE`, keepalive. Full TLS detail is in [server.md](server.md).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `W17_INTERNAL_TLS` | plaintext h2c | `on/true/1/yes` → TLS; `terminated` → TLS against system roots; `off/false/0/no` → plaintext; any other value → error at dial construction |
| `W17_INTERNAL_TLS_CA` | system roots | Unreadable or no PEM → error; ignored in `terminated` mode, with a warning naming it |
| `W17_INTERNAL_TLS_CERT` + `_KEY` | none | Only one set → error; ignored in `terminated` mode, with a warning naming them |
| Retry | 3 attempts, 0.1 s → 1 s backoff, Trailers-Only `UNAVAILABLE` only; throttling 100 tokens, ratio 0.1 | A w17 handler's own `UNAVAILABLE` is not retried (S18.12) |
| Keepalive | 30 s / 10 s, permit without stream | — |
| `lookup` | `os.Getenv` when nil, in every builder | — |
| Caller `opts` | appended last | Override earlier options |
| Per-call deadline | none | — |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E30.1 | Only `UNAVAILABLE` MUST be retried, with throttling, and only when no w17 handler answered it (S18.12) | `TestDefaultServiceConfig_RetriesOnlyUnavailable`, `TestDefaultServiceConfig_HasRetryThrottling`, `TestDial_AHandlersUnavailableIsNotReplayed`, `TestDial_AReplaySafeOrTransportUnavailableIsRetried` |
| E30.2 | Misconfigured TLS environment MUST fail at dial construction, not at the first RPC | `TestTLSDialOption_MissingCAFile_Errors`, `TestTLSDialOption_HalfMTLS_Errors` |
| E30.3 | TLS MUST verify the server; mTLS MUST present the client leaf | `handshake_test.go` (all four) |
| E30.4 | Dial MUST be non-blocking | `TestDial_NonBlocking` |
| E30.5 | Keepalive MUST pair with the server's enforcement policy | `TestDefaultClientKeepalive_PairsWithServerEnforcement` |
| E30.6 | An unrecognised `W17_INTERNAL_TLS` value MUST be refused at dial construction, not read as plaintext | `TestTLSDialOption_UnrecognisedSwitchIsRefused` |
| E30.7 | In `terminated` mode the client MUST verify against the system roots only, whatever the CA and client-pair variables say; with the switch off `ClientTLSConfig` MUST return no TLS config | `TestClientTLSConfig_TerminatedUsesSystemRootsOnly`, `TestClientTLSConfig_OffIsNil`, `TestInternalTLS_Terminated` |
| E30.8 | A nil lookup MUST read the process environment in `Dial`, `TLSDialOption` and `ClientTLSConfig` alike: with the switch on it builds TLS and an unrecognised value is refused, never a silent plaintext | `TestTLSBuilders_NilLookupReadsTheEnvironment`, `TestDial_NilLookupDefaults` |

**Deliberate limits.**
- No circuit breaker beyond retry throttling.

---

## E31. Inter-tier dial options and principal relay

**Code.** `go/core/grpcx/dial.go` — `DialOpts`, `InternalTLSEnabled`, principal forwarding interceptors.

**Purpose.** Dial options for business → storage and domain → domain calls: the same retry and
keepalive as E30, plus interceptors that copy the gateway's principal stamps (`x-w17-user`,
`x-w17-scope-*`, `w17-label-*`) from incoming to outgoing metadata.

**Configuration.** `DialOpts(enabled bool)`. `InternalTLSEnabled()` reads `W17_INTERNAL_TLS`
(`terminated` counts as on). It has no error channel: an unrecognised value is logged and
answers true, so the dial fails closed over TLS. CA, cert and key come from the same variables as
E30, and are ignored the same way in `terminated` mode.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E31.1 | Principal stamps MUST be relayed through `principal.ForwardToOutgoing` and other metadata MUST NOT be; when the incoming side carries a principal, the relayed set replaces any outgoing copy of it (I12) | `TestForwardPrincipalUnaryInterceptor`, `TestForwardToOutgoing_VerifiedPrincipalWins`, `TestDialOpts_StreamRelaysThePrincipalOnly` |
| E31.2 | The retry config MUST parse and retry only `UNAVAILABLE`, and never one a w17 handler returned (S18.12) | `TestDefaultServiceConfig_ParsesAndRetriesOnlyUnavailable`, `TestGRPCComponent_AHandlersUnavailableIsNotReplayed` |
| E31.3 | An unrecognised `W17_INTERNAL_TLS` value MUST make `InternalTLSEnabled` answer true (dial TLS), never plaintext | `TestInternalTLSEnabled_UnrecognisedValueFailsClosed` |
| E31.4 | In `terminated` mode `DialOpts` MUST verify against the system roots only, ignoring a private CA | `TestClientTLSConfig_TerminatedIgnoresPrivateCA` |

---

## E32. Connection pool

**Code.** `go/core/grpcx/pool.go` — `Pool`, `Connect`, `ConnectScaled`, `Reconnect`, `EnableHealthWatch`, `Close`, `ScalingConfig`.

**Purpose.** Caches client connections by address, with optional load-scaled connections per
address and an optional health watch. A pooled connection is replaced only once it is shut
down; a connection in `TransientFailure` is kept and its backoff reset, because it heals itself
when the backend returns. `Reconnect` resets the backoff, moves the channel out of idle and
returns the same connection unless it was closed.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `ScalingConfig.StreamsPerConn` | 100 | — |
| `ScalingConfig.MaxConns` | 1000 | — |
| `EnableHealthWatch(interval)` | off | — |
| Dial options | captured on first use per address | Later options are ignored |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E32.1 | `Connect` MUST keep one connection per address; options of later calls are ignored | `TestPool_Connect_ReusesConnection` |
| E32.2 | `ConnectScaled` MUST pick the least-loaded connection and grow only when all are full, up to `MaxConns` | `TestPool_ConnectScaled_*` |
| E32.3 | After `Close`, every operation MUST fail and the health goroutine MUST stop | `TestPool_Connect_AfterClose`, `TestPool_Close_StopsHealthWatch`, `TestPool_EnableHealthWatch_AfterCloseIsNoop` |
| E32.4 | Concurrent use MUST be race-free | `TestPool_ConcurrentAccess`, `TestPool_Reconnect_Concurrent` |
| E32.5 | The pool MUST NOT close a connection a caller still holds: neither the health watch nor `Reconnect` closes a connection in `TransientFailure`; only a shut-down connection is replaced | `TestPool_HealthWatch_KeepsATransientFailureConnOpen`, `TestPool_Reconnect_KeepsATransientFailureConnOpen`, `TestPool_Reconnect_ReplacesAClosedConnection` |

**Deliberate limits.**
- `Release` must be called exactly once per `ConnectScaled`; nothing detects a missed release.

---

## E33. Database error → gRPC status

**Code.** `go/core/grpcerr/gen/wrap.go` — `Wrap`, `ConstraintRegistry`, `OnEmpty`, `OnPresent`; `go/core/grpcerr/gen/recover.go` — `RecoverPanic`, `RecoverPump`; `go/core/grpcerr/grpcerr.go` — `User`, `UserMsgid`, `Vocabulary`; `go/core/grpcerr/dialect` — per-driver classification. Package `gen` is the generated code's runtime (no LTS promise); `grpcerr` keeps forwarding aliases of its names until 0.4.

**Purpose.** Translates driver errors (Postgres via pgx, and lib/pq for storage generated before 0.2, recognised by shape; MySQL; SQLite) into gRPC
statuses carrying a user-facing `w17.ErrorDetail` and an operator-facing message.

**Configuration.** `ConstraintRegistry` (generated): `ByName`, `ByColumns`, `SoleFKByTable` with
`MultiFKPresent`, `SoleNotNullByColumn`. A `Dialect` constant per service.

**Shares.** E3 (gateway demotion), `go/lib/i18n` (messages translated with the request context),
`observx` (`ReportError` for faults and codegen gaps, `ReportEvent` for mapped constraint hits).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E33.1 | Precedence MUST be: nil → nil; `sql.ErrNoRows` → NotFound; serialization or deadlock → Aborted; a lock the statement would not wait for (Postgres 55P03, MySQL 3572) → Aborted with `ROW_LOCKED`; context canceled or deadline → Canceled or DeadlineExceeded (not reported); a database the call never reached → Unavailable with `DATABASE_UNAVAILABLE` (reported at most once a minute); class-22 caller value errors → InvalidArgument; mapped constraint → InvalidArgument with a field detail; unmapped constraint → FailedPrecondition and a report; anything else → Internal and a report | `wrap_test.go`, `wrap_ctx_test.go`, `wrap_dialect_test.go` (each arm) |
| E33.2 | Every branch MUST attach a detail with a stable code and a translated sentence | `constraint_locale_test.go`, `foruserwith_test.go`, `onempty_test.go` |
| E33.3 | The raw driver error MUST NOT become the status message; Internal says only `<method>: internal error` | `TestWrap_InternalOnUnknownError`, `TestWrap_InternalErrorRoutesViaErrorx` |
| E33.4 | A bare SQLite FK failure MUST be attributed only when the whole service has exactly one FK | `TestWrap_SQLite_FK_SingleFKTableWithMultiFKElsewhere_NoAttribution` |
| E33.5 | Every fallback sentence MUST be in `Vocabulary()` | `vocabulary_completeness_test.go` |
| E33.6 | Panic recovery (`RecoverPanic`, the interceptors, `RecoverPump`) MUST return a generic Internal and report the stack | `recover_test.go`, `recover_interceptor_test.go` |
| E33.7 | `Wrap` MUST NOT retry on its own; Aborted is the caller's signal | holds by construction (`Wrap` takes an error, not an operation it could run again); no test |
| E33.8 | Constraint and table names MUST NOT reach a client on any surface | `TestConstraintFailure_NamesNoConstraintOrTableToTheClient` (REST and the MCP reading; the generated rpc surface is not covered here) |
| E33.9 | A database the call never reached (the dial failed or the connection was refused) MUST answer Unavailable marked `ReplaySafe` (the one handler answer w17 clients retry, S18.12), and an outage MUST be reported at most once a minute rather than once per call; a connection that broke mid-call, or a server that answered (an authentication failure), MUST stay Internal and be reported | `TestWrap_AnUnreachableDatabaseIsUnavailableAndReportedOnce`, `TestWrap_AnOngoingOutageIsReportedAgainAfterTheWindow`, `TestWrap_ABrokenConnectionOrAnAnsweringServerIsNotUnavailable` |

**Deliberate limits.**
- `RecoverPump` blocks if its error channel is unbuffered and nobody reads it.

---

## E34. Egress JSON and form codec

**Code.** `go/lib/egress/wire` — `plan.go`, `marshal.go`, `unmarshal.go` (`UnmarshalOptions`), `form.go`, `union.go`.

**Purpose.** Encodes a proto message the way a third-party HTTP API expects (keys, enum strings,
unions, wrapper bodies, form encoding) and decodes its JSON back, from options the compiler put on
the client proto. It is a codec only: the HTTP client, the call policy and the DSN are the egress runtime
(E44).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `UnmarshalOptions.Report` | nil → issues dropped | Issue sink |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E34.1 | Unknown upstream keys MUST be ignored — in a well-known type (`google.protobuf.Empty`, …) too —, `null` MUST leave a field unset, and wrong JSON types MUST be errors naming the path | `TestUnmarshal_Lenience`, `TestUnmarshal_Refusals`, `TestWellKnownTypeIgnoresUnknownKeys`, `TestEmptyArm` |
| E34.2 | Numbers MUST be decoded exactly (no float64 round trip), quoted numbers accepted, and huge exponents or lengths rejected without big-number work | `TestNumbers`, `TestNumbers_HugeExponentsAreCheap`, `TestNumbers_TinyAndZero` |
| E34.3 | Decode MUST replace, never merge | `TestUnmarshal_Replaces` |
| E34.4 | Unknown enum strings and union tags MUST be reported as issues, not errors | `TestUnmarshal_Lenience` |
| E34.5 | Trailing data after the JSON value MUST be an error | `TestUnmarshal_Refusals` |

**Deliberate limits.**
- No input size cap: the caller bounds the response body.
- Plans are cached per descriptor without eviction (the generated set is fixed).

---

## E35. DPoP proofs and verifier

**Code.** `go/lib/dpop` — `key.go` (`Signer`, `Key`, `GenerateKey`, `NewKey`, `ParseKeyPEM`, `LoadKeyFile`, `Key.SaveFile`, `Thumbprint`, `AccessTokenHash`), `proof.go` (`NewProof`, `SignClaims`, `NormalizeHTU`), `verify.go` (`Verifier`, `Verify`, `VerifyResult`, `Result`, `Config`, `MintFullPolicy`, `Request`, `NonceError`, the `Err*` refusal causes), `nonce.go` (`NonceSource`, `HMACNonces`), `jti.go` (`JTIStore`, `MemoryJTIStore`), `challenge.go` (`SetChallenge`, `HTTPStatus`, `GRPCCode`, `ChallengeMetadata`, `WWWAuthenticate`, `IsUseNonceChallenge`, `AccessToken`), `compactjws.go` (the verifier's own compact-JWS reading: segments, jwk, signature), `keycache.go` (the bounded cache of device keys built from a proof's `jwk`), `htu.go` (the htu fast path). The verifier reads the proof itself, with the standard library's `crypto/ecdsa` and `crypto/ed25519` for the signature; `github.com/go-jose/go-jose/v4` signs proofs (`proof.go`, the clients), computes the RFC 7638 thumbprint (`key.go`), and is the oracle the verifier is tested against.

**Purpose.** Binds a credential to a device key per RFC 9449. The device id is the RFC 7638
thumbprint of the device's public key; every request carries a proof signed with that key, and
the verifier checks it and returns the thumbprint for the caller to compare with the credential's
binding. The REST gateway wires it in opt-in (E37); elsewhere a caller builds a `Request` from
the HTTP request or gRPC metadata and answers refusals itself.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `Config.Origin` | required | The public `scheme://host[:port]` clients address; htu is compared against it plus the request path, never against `Host`. Missing, relative, or with a path → error at construction |
| `Config.Nonces` | nil (nonces off) | nil → `iat` must lie within `IATWindow`; set → `iat` is not checked and every proof needs a valid nonce |
| `Config.JTIs` | `NewMemoryJTIStore(0)` | Records bound proofs. The memory store is per process: correct only with one replica |
| `Config.MintJTIs` | `NewMemoryJTIStore(DefaultMaxMintJTIs)` = 50 000 | Records unbound (mint) proofs, apart from `JTIs`. `JTIs` set without `MintJTIs`, or both the same store → error at construction |
| `Config.MintFull` | `MintFullRefuse` (recommended) | `MintFullAcceptUnrecorded`: an unbound proof the full mint store cannot record (`ErrJTIStoreFull`) is accepted unrecorded and `Result.MintUnrecorded` is set; never for bound proofs or a failing store. Any other value → error at construction |
| `Config.ReuseWindow` | 30 s | Negative → reuse off; above 300 s → error at construction |
| `Config.IATWindow` | 60 s | Negative → error; ignored with nonces |
| `Config.SignatureCacheEntries` | 10 000 | A full cache stops caching; it never refuses |
| `Config.Now` | `time.Now` | — |
| `NewHMACNonces(key, ...)` | bucket 5 min | Key shorter than 32 bytes → error; the key is copied; `WithNonceBucket(d)` below 1 s → 1 s, `d <= 0` keeps the default |
| `NewMemoryJTIStore(n, ...)` | 200 000 entries | `n <= 0` keeps the default; expired entries leave in expiry order (a min-heap, never a scan); a full store refuses with `ErrJTIStoreFull` |
| `WithMaxJTIsPerKey(n)` | 10 000 entries per key thumbprint | `n <= 0` keeps the default; a key at its share is refused with `ErrJTIStoreFull`, other keys are not affected |
| `JTIStore.Record(ctx, key, rec, ttl)` | — | Since 0.4 typed: `key` is `JTIKey{Thumb, JTI}` (was the string thumbprint + NUL + jti, which `JTIKey.AppendBytes` still yields, so stores that hash it keep their keys) and `JTIRecord.ProofSum` is the proof's `[32]byte` SHA-256 (was `ProofHash`, its lowercase hex; the SQL and the 0.2 Redis store still persist the hex). A custom `JTIStore` changes its `Record` signature |
| `MaxProofBytes` / `MaxJTIBytes` | 8 KiB / 256 bytes | Longer → `ErrMalformed` |
| `GenerateKey(kt)` | `KeyEd25519` (since 0.4; was `KeyP256`) | `KeyP256`; anything else → `ErrUnsupportedKey`. A loaded key (`LoadKeyFile`, `ParseKeyPEM`) signs with its own algorithm, P-256 or Ed25519 |
| `Request.AccessToken` / `Request.Binding` / `Request.BindingLookup` | — | Both empty on a mint endpoint; a token with no binding is refused (fail closed). `BindingLookup` answers the binding when `Binding` is empty, called only once the proof's signature, nonce, target and ath checks passed; its error is returned as is. `TokenBindingLookup` is the same lookup handed `AccessToken`, consulted when `BindingLookup` is nil (the gate passes one made once) |
| `Request.Path` | required | Must start with `/`; anything else → `ErrHTUMismatch` |

**Shares.** E37 (the REST wiring), E38 (shared stores). Every replica configured with the same nonce key
shares the nonce space by construction; a `JTIStore` shared between replicas is the caller's.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E35.1 | The thumbprint MUST be RFC 7638's (SHA-256, base64url) and `ath` RFC 9449's, matching the RFCs' example values | `TestThumbprint_RFC7638Vector`, `TestThumbprint_RFC9449KeyMatchesJKT`, `TestAccessTokenHash_RFC9449Vector` |
| E35.2 | The example proofs printed in RFC 9449 MUST verify and yield the RFC's `jkt` | `TestVerify_RFC9449Examples` |
| E35.3 | Only ES256 and EdDSA MUST be accepted; `none`, HS256, RS256 and ES384 MUST be refused with `ErrBadAlg` | `TestVerify_RefusalCauses` |
| E35.4 | `typ` MUST be `dpop+jwt`; the `jwk` MUST be present, hold no private member, and fit `alg`; otherwise `ErrBadType` / `ErrBadKey` | `TestVerify_RefusalCauses` |
| E35.5 | A proof whose signature does not verify with its embedded key MUST be refused with `ErrBadSignature` | `TestVerify_RefusalCauses` |
| E35.6 | Each refusal MUST match exactly one cause: missing, malformed (two headers, oversized, missing or mistyped claims, overlong jti), alg, typ, key, signature, nonce, stale iat, replay, htm, htu, ath, binding | `TestVerify_RefusalCauses` |
| E35.7 | Checks MUST run in the order header, signature, nonce, htm/htu, ath, binding, and the jti last; a proof refused by any earlier check MUST NOT spend its jti | `TestVerify_CheckOrder` |
| E35.8 | With nonces on, a missing, forged, expired or other-key nonce MUST be a `*NonceError` (`ErrUseNonce`) carrying a fresh nonce that then works | `TestVerify_RefusalCauses`, `TestVerify_NonceChallengeCarriesFreshNonce` |
| E35.9 | A nonce MUST be valid in its own and the next bucket only, never before its bucket, bound to its thumbprint, and unforgeable without the key | `TestHMACNonces_RotationAcrossBuckets`, `TestHMACNonces_KeyRequirements` |
| E35.10 | Replicas sharing the nonce key MUST accept each other's nonces with no shared state; a replica with another key MUST NOT | `TestHMACNonces_SharedKeyAcrossReplicas` |
| E35.11 | With nonces on, `iat` MUST NOT be checked (client clock skew is irrelevant); with nonces off, `iat` MUST lie within ±`IATWindow` | `TestVerify_ClockSkewIrrelevantWithNonces`, `TestVerify_IATWindowWithoutNonces` |
| E35.12 | A jti MUST NOT be accepted twice for different proofs, and MUST be remembered for as long as its proof could be accepted (the nonce lifetime, or twice the iat window) | `TestVerify_ReplayRefused`, `TestMemoryJTIStore_RecordAndExpiry` |
| E35.13 | The same proof MUST be accepted again while its reuse window lasts and refused after it, an unbound (mint) proof exactly as a bound one; with reuse off every repeat MUST be a replay | `TestVerify_ReuseWindow`, `TestVerify_ReplayRefused`, `TestVerify_AMintProofHasTheBoundProofsReuseWindow` |
| E35.14 | A reused proof MUST still pass the nonce and target checks: only the signature result is cached | `TestVerify_ReuseStillChecksNonceAndTarget` |
| E35.15 | The signature cache MUST be keyed by the hash of the whole proof: altered claims under a cached proof's signature MUST be verified afresh and refused | `TestVerify_SignatureCacheKeyedByProofHash` |
| E35.16 | Concurrent presentations of one proof with reuse off MUST yield exactly one acceptance | `TestVerify_ConcurrentSameProofOneWinnerWithoutReuse` |
| E35.17 | htu MUST equal the configured origin plus the request path after normalisation (scheme and host case, default port, no query or fragment); a gRPC call MUST be POST to origin + full method name | `TestVerify_HTUNormalisation`, `TestNormalizeHTU`, `TestVerify_GRPCTarget`, `TestVerify_RefusalCauses` |
| E35.18 | `ath` MUST match the presented token, MUST be present when a token is, and MUST be absent when none is; a token presented with no binding to check MUST be refused | `TestVerify_RefusalCauses` |
| E35.19 | A full or failing jti store MUST fail closed with `ErrUnavailable` (wrapping the cause, e.g. `ErrJTIStoreFull`), never accept unrecorded; expired entries MUST free room, in expiry order, without scanning the store | `TestVerify_FullJTIStoreFailsClosed`, `TestMemoryJTIStore_ExpiresInOrder`, `TestExpiryHeap_SameAsContainerHeap`, `TestExpiryHeaps_Allocations` |
| E35.20 | Invalid configuration (no origin, origin with a path, reuse window above 300 s, negative iat window, `JTIs` without `MintJTIs`, one store for both, an unknown `MintFull` policy) MUST be refused at construction | `TestNewVerifier_Config`, `TestVerify_MintFullRefuseIsTheDefault` |
| E35.21 | A refusal MUST map to the RFC 9449 challenge: `use_dpop_nonce` plus `DPoP-Nonce` for a nonce refusal, `invalid_token` for ath and binding, `invalid_dpop_proof` otherwise, `no-store`; gRPC carries the same values in the trailer | `TestChallenge_Headers`, `TestIsUseNonceChallenge`, `TestAccessToken` |
| E35.22 | Keys MUST be P-256 or Ed25519 (others refused); a new key MUST be Ed25519 unless P-256 is asked for (since 0.4); a loaded key MUST keep its type and sign with its own alg; a saved key MUST be mode 0600, replacing any existing file atomically; any `crypto.Signer` (KMS, HSM) MUST be usable as the signer | `TestKey_GenerateBothTypes`, `TestKey_DefaultIsEd25519_SavedKeysKeepTheirAlg`, `TestKey_UnsupportedKeysRefused`, `TestKey_SaveLoadRoundTrip`, `TestSigner_ExternalCryptoSigner` |
| E35.23 | Proofs refused for any reason (wrong htu, ath or binding, signed with the sender's own key and fresh jtis) MUST take no room in the jti store, so they cannot lock out legitimate proofs | `TestVerify_RefusedProofsDoNotFillJTIStore` |
| E35.24 | One key MUST NOT hold more than its share of the jti store; other keys MUST keep working, and the share MUST free as its entries expire | `TestMemoryJTIStore_PerKeyCap` |
| E35.25 | The protected header, the jwk and the claims MUST be decoded strictly: exact member names, no duplicate member, nothing after the object, string members not null; private jwk members are refused in any case | `TestVerify_StrictDecoding` |
| E35.26 | A request path that does not start with `/` MUST be refused (`ErrHTUMismatch`), even where origin + path would normalise to the proof's htu | `TestVerify_StrictDecoding` |
| E35.27 | `Verify` and `NormalizeHTU` MUST NOT panic on any input; a normalised htu MUST normalise to itself, and an htu with an empty host MUST be refused | `FuzzVerify`, `FuzzNormalizeHTU` (seeds and corpus run in `go test`), `TestNormalizeHTU` |
| E35.28 | Unbound (mint) proofs MUST be recorded apart from bound ones: a flood of unbound proofs from throwaway keys can fill only the mint store, bound proofs MUST keep passing, and minting MUST recover as entries expire | `TestVerify_MintFloodCannotStarveBoundProofs` |
| E35.29 | `ErrUnavailable` MUST map to 503 with `Retry-After` and no challenge (gRPC `Unavailable`); every proof refusal to 401 (`Unauthenticated`); anything else to 500 (`Internal`) | `TestHTTPStatusAndGRPCCode`, `TestVerify_FullJTIStoreFailsClosed` |
| E35.30 | For arbitrary header and claims JSON signed with a valid key, an accepted proof MUST carry that key's thumbprint, match the request's method and token, and MUST NOT be accepted a second time with reuse off | `FuzzVerifySigned` (valid-proof seeds run in `go test`) |
| E35.31 | With `MintFullAcceptUnrecorded`, an unbound proof the full mint store cannot record MUST be accepted without being recorded and reported in `Result.MintUnrecorded`; a recorded unbound proof MUST still be a replay | `TestVerify_MintFullAcceptUnrecorded` |
| E35.32 | A bound proof meeting a full store, and any proof meeting a failing store, MUST fail closed whatever `MintFull` says; by default (`MintFullRefuse`) a full mint store MUST refuse and nothing MUST be reported unrecorded | `TestVerify_MintFullAcceptUnrecorded`, `TestVerify_MintFullRefuseIsTheDefault` |
| E35.33 | `Result.Nonce` MUST be the nonce the verified proof carried — the current bucket's or the previous one's — on the full check and on the `WithVerifyOnce` reuse alike, and `""` with nonces off | `TestVerifyResult_ReportsTheProofsNonce` |
| E35.34 | The verifier's own compact-JWS reading MUST NOT accept any proof go-jose (v4.1.9 `ParseSignedCompact` + `Verify`, the reading it replaced) refuses, and MUST refuse every proof with the error class it had then; it MAY refuse more only for the inputs listed under *Deliberate limits* (non-canonical base64url, `x5c`, `b64: false`). Checked over valid proofs of both algorithms and their mutations: bit flips in every segment, swapped, padded, extra and missing segments, alg confusion (`none`, HS256 keyed with the public key, the other alg), wrong `kty`/`crv`, off-curve and zero points, low-order Ed25519 keys, coordinates of the wrong length, foreign key types (RSA, P-384, ML-DSA), high-s and zero-scalar ECDSA, every signature length, an empty and an oversized payload | `TestCompactJWS_DifferentialCorpus`, `TestCompactJWS_RandomMutations`, `TestCompactJWS_Attacks`, `TestCompactJWS_StricterThanGoJOSE`, `FuzzCompactJWS_Differential`, `FuzzCompactJWS_DifferentialRaw` |
| E35.35 | The signature MUST be checked over the proof's own `header.payload` bytes; ES256 MUST be exactly 64 bytes r‖s on a P-256 key whose point is on the curve, EdDSA exactly 64 bytes on an Ed25519 key | `TestCompactJWS_Attacks`, `TestDERSignature` |
| E35.36 | The htu fast path MUST accept only claims the full comparison (both sides `NormalizeHTU`d) accepts; every other claim MUST be decided by the full comparison with its result and message | `TestHTU_FastPathAgreesWithFull`, `TestHTU_FastPathTakesCanonicalClaims`, `FuzzHTU_FastPathAgreesWithFull` |
| E35.37 | The verify path's allocations MUST stay as pinned: the htu comparison of a canonical claim and the ath comparison allocate nothing | `TestVerifyPath_Allocations`, `TestHTUAndATH_Allocations` |
| E35.38 | A proof's key MAY come from the device key cache (`keycache.go`: the exact text of the header's `jwk` → the key and its thumbprint; 4 096 keys, CLOCK eviction, a `jwk` of at most 512 bytes): only a key whose `jwk` passed every check and whose proof's signature verified is cached, never a verdict — every proof's signature, claims and binding are still checked — and a proof MUST get the same verdict with the cache as without it. The header's own thumbprint (`Request.BindingFromProof`) MUST equal the key's for every text of a `jwk` (member order, spacing, escapes, optional members), except a header that also names `jwk` in another letter case, which keeps the legacy computation | `TestCompactJWS_DifferentialCorpus` (cache off and on), `TestDeviceKey_HeaderThumbprintIsTheKeyThumbprint`, `TestDeviceKey_LegacyHeaderOnAHit`, `TestKeyCache_OnlyVerifiedKeys`, `TestKeyCache_BoundedAndKeepsTheKeysInUse`, `TestKeyCache_Concurrent` |

**Deliberate limits.**
- `MemoryJTIStore` is per process. With more than one replica a proof accepted by one can be
  replayed against another until a shared `JTIStore` (Redis, a database: E38) is configured.
- A mint endpoint (no access token, no binding) accepts a proof from any key, and keys cost
  nothing to make: there the per-key share does not bound a flood. Such a flood can only fill
  the mint store (stalling minting, never authenticated requests), but mint endpoints still
  need rate limiting in front of the verifier. `MintFullAcceptUnrecorded` keeps minting up
  through such a flood at the price of best-effort replay protection for unbound proofs: a
  proof accepted unrecorded can be presented again while the store stays full. That replay
  yields only a credential bound to a key the replayer does not hold, but it re-runs the mint
  handler and everything it does: a one-time or MFA code is burned, lockout counters move,
  Device rows are written, events are emitted. `MintFullRefuse` is the default and the
  recommended setting; use `MintFullAcceptUnrecorded` only behind per-address limits on the
  mint endpoints, with an alert on `Result.MintUnrecorded`.
- The reuse window applies to mint proofs too (E35.13): the byte-identical unbound proof is accepted
  again for 30 s by default, and each acceptance re-runs the mint handler. It stays because a
  transport retry (the gRPC retry of `UNAVAILABLE` replays the same metadata) must not turn into a
  replay refusal on sign-in; a replay inside the window is bounded by the per-address limit in front
  of the mint endpoints (E19, E26), and a deployment that wants none sets a negative `ReuseWindow`.
- The verifier does not answer the request; the caller sets the challenge with `SetChallenge` or
  `ChallengeMetadata` and writes its own status and body.
- The verifier refuses, as `ErrMalformed`, some proofs go-jose accepted (E35.34): a segment that is
  not canonical base64url (a CR or LF, which Go's decoder skips, or non-zero trailing bits), a P-256
  or Ed25519 `jwk` coordinate that is not canonical, and a certificate chain (`x5c`) in the header
  or the `jwk`; and, as `ErrBadSignature`, `b64: false` (RFC 7797's unencoded payload). go-jose
  checked the signature over a re-encoding of a non-canonical segment, so the bytes signed were not
  the bytes received; a DPoP proof's key is self-asserted, so a certificate chain adds nothing the
  verifier uses and would only be X.509 parsed from an unauthenticated header. No conforming client
  sends any of them. Where such a proof also had another fault, the refusal's class may differ
  from go-jose's.
- `Request.Path` is compared as given; percent-encoding case is not normalised.

---

## E36. DPoP client helpers

**Code.** `go/lib/dpop/dpopclient` — `transport.go` (`Transport`, `TokenFunc`, `WithMint`, `MintContext`, `IsMint`), `grpc.go` (`Credentials`, `UnaryClientInterceptor`, `StreamClientInterceptor`, `DialOptions`), `refusal.go` (`RefusedError`, `Refusal`, `ErrDeviceRevoked`, `ErrSessionExpired`).

**Purpose.** Attaches `Authorization: DPoP <token>` and a fresh proof to every outgoing HTTP
request or gRPC call that carries a token, a proof alone to a mint call (a sign-in or token
request the caller marks), follows the server's nonces, and retries once when the server asks
for a fresh nonce. Anything else goes out with no DPoP headers.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `Transport.Base` | `http.DefaultTransport` | — |
| `Transport.Origins` | required | Origins that may receive the token and proofs. Empty or all invalid → every request fails with `ErrNoOrigins`; `NewTransport` refuses them up front. A request to any other origin fails with `ErrOriginNotAllowed` |
| `Transport.Signer`, `Credentials.Signer` | required | nil → every request fails |
| `Transport.Token`, `Credentials.Token` | nil (no token, no `ath`) | An error fails the request. `""` or nil: the request carries DPoP only when it is a mint call |
| `dpopclient.WithMint(req)`, `dpopclient.MintContext(ctx)` | unmarked | Marks an HTTP request (a shallow copy) or every call made with `ctx` as a mint call: without a token it still carries an unbound proof |
| `Credentials.Origin` | required | The origin the server is configured with; htu = origin + full method |
| `Credentials.AllowInsecure` | false | false → gRPC refuses to send the credentials over a connection without transport security |

**Shares.** E35 (proof builder, challenge parsing, header and metadata names).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E36.1 | An HTTP `use_dpop_nonce` refusal with a new nonce MUST be retried once with that nonce and the same body; later requests MUST carry the nonce from the start | `TestTransport_NonceRetryOnce` |
| E36.2 | A server that keeps asking for a nonce MUST get exactly one retry; the second refusal is returned | `TestTransport_RetriesExactlyOnce`, `TestCredentials_UnaryRetriesExactlyOnce` |
| E36.3 | A request whose body cannot be replayed MUST NOT be retried, but its nonce MUST still be learned | `TestTransport_UnreplayableBodyNotRetried` |
| E36.4 | A nonce sent on a success MUST be used by the next proof | `TestTransport_LearnsNonceFromSuccess` |
| E36.5 | Without a token a mint call MUST send no `Authorization` and a proof with no `ath` | `TestTransport_NoTokenNoATH`, `TestCredentials_ProofOnlyWithTokenOrMint` |
| E36.6 | The caller's request MUST NOT be modified | `TestTransport_DoesNotMutateRequest` |
| E36.7 | A gRPC unary `Unauthenticated` refusal with `use_dpop_nonce` and `dpop-nonce` in the trailer MUST be retried once; the proof MUST be POST to origin + full method name | `TestCredentials_UnaryNonceRetryOnce` |
| E36.8 | A gRPC stream MUST NOT be retried, but the nonce from its refusal MUST be learned for the next call | `TestCredentials_StreamLearnsNonce` |
| E36.9 | `DEVICE_REVOKED` and `SESSION_EXPIRED` refusals MUST come back as `*RefusedError` matching `ErrDeviceRevoked` / `ErrSessionExpired`, keeping the gRPC status; any other refusal MUST stay the plain status | `TestCredentials_RefusalTyped` |
| E36.10 | `Refusal` MUST recognise those reasons in a 401 or 403 error envelope and leave the body readable from the start | `TestRefusal_HTTPEnvelope` |
| E36.11 | The gRPC credentials MUST require transport security unless `AllowInsecure` is set | `TestCredentials_RequireTransportSecurity` |
| E36.12 | The token and proofs MUST go only to the configured origins, with no implicit default: a request elsewhere, a cross-host redirect included, MUST fail with `ErrOriginNotAllowed` before anything is sent or the token fetched, and a Transport without valid origins MUST send nothing | `TestTransport_OtherOriginsGetNoCredentials` |
| E36.13 | A request or call with no token that is not marked as a mint call MUST carry no DPoP header or metadata (no proof, no `Authorization`); a token or the mint marker MUST make it carry a proof; `WithMint` MUST NOT mark the caller's request | `TestTransport_ProofOnlyWithTokenOrMint`, `TestCredentials_ProofOnlyWithTokenOrMint` |

**Deliberate limits.**
- Only 401 with `WWW-Authenticate: DPoP error="use_dpop_nonce"` triggers the HTTP retry; a 400
  JSON `use_dpop_nonce` body is not read.
- gRPC streams are not retried: the refusal surfaces on the first receive, after the caller may
  have sent.
- The HTTP nonce is remembered per origin; the gRPC nonce per `Credentials`.
- Refusal reasons are read from the `w17.ErrorDetail` code only.
- Which calls are mint calls is the caller's to say (`WithMint`, `MintContext`): a tokenless
  sign-in call left unmarked reaches the server with no proof and is refused there.

---

## E37. DPoP at the REST edge

**Code.** `go/lib/restgw/dpopgw` — `dpop_gate.go` (`Gate`, `NewGate`, `WithBinding`, `WithRequired`, `BindingFunc`, `Verified` (`DeviceID`, `MintUnrecorded`), `FromContext`, `Error`, `SetDeviceMetadata`), `dpop_cache.go` (`CachedAuthFunc`), `VerifyOnce` (over `lib/dpop` `WithVerifyOnce`), `dpop_ticket.go` (`TicketPrincipal`, `NewWSAuth`, `WSAuthConfig`, `WSAuth` (`Thumbprint`, `Verified`), `TicketThumbprintLabel`, `ErrTicketUnverified`), `dpop_reauth.go` (`WatchStreamBinding`, `BindingCheck`); `go/lib/restgw` — `authcache_decision.go` (`CachedAuthFuncWithDecision`, `AuthCacheDecision`, the hook `dpopgw.CachedAuthFunc` is built on), `cors.go` (`WithDPoPCORS`). `lib/restgw` and every other pre-existing package import nothing of `lib/dpop` or go-jose: a consumer that does not use DPoP gets no new dependency. The exception is `tooling/migrate/migratecli`, whose console fetch signs with `W17_DPOP_KEY` (T4).

**Purpose.** Opt-in wiring of E35 into the REST gateway. The gate verifies
`Authorization: DPoP <token>` + `DPoP: <proof>`, answers refusals with the RFC 9449 challenge,
and records the verified thumbprint. Only a proof bound to a token makes that thumbprint a
device id (`dpopgw.Verified.DeviceID`), which `dpopgw.SetDeviceMetadata` stamps as `x-w17-device` (I10);
an unbound proof proves only possession of a key any client can generate. Streams are verified at set-up: a header upgrade by its own proof, a
browser stream by a ticket bound to the thumbprint of the signed request that obtained it,
whose one-shot redemption stands in for the proof. The stream watchdog asks a binding-only
question instead of replaying a proof. A gateway that builds none of this behaves as before.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `dpopgw.NewGate(v, ...)` | — | nil verifier → error |
| `dpopgw.WithBinding(fn)` | none | Without it every `Authorization: DPoP` request is refused (`invalid_token`). `fn` returning `""` → not bound (401); UNAUTHENTICATED / PERMISSION_DENIED or a dpop refusal → 401 `invalid_token`; any other error → 503 |
| `dpopgw.WithRequired()` | off | Off: a request with neither a proof nor a DPoP token passes unverified. On: refused with the bare `DPoP` challenge |
| Proof next to another `Authorization` scheme, or a DPoP token among several `Authorization` headers | — | Refused as malformed (`invalid_dpop_proof`) |
| `dpopgw.VerifyOnce(next)` | not mounted | Not mounted: every verifier pass checks the proof in full. Mounted outside the edge and the gate: the gate reuses the edge's checks of the same proof and request |
| `dpopgw.CachedAuthFunc(inner, ttl, extra)` | — | `ttl <= 0` → inner unchanged; `extra` as in E6 |
| `dpopgw.NewWSAuth` | — | nil `Gate` or the E16 configuration errors → panic |
| `dpopgw.WatchStreamBinding(ctx, check, r, thumbprint, interval)` | — | `interval <= 0` or nil `check` → ctx unchanged; no DPoP token on `r` or empty thumbprint → the stream ends at once |
| `WithDPoPCORS(cfg)` | — | Adds `DPoP` to the allowed headers (from the defaults when none are set) and `DPoP-Nonce`, `WWW-Authenticate` to `ExposedHeaders`; no duplicates; `cfg` with no origins stays CORS-off |

**Shares.** E35 (verifier, challenge, status mapping), E6 (the cache's key and eviction code),
E16 (ticket store, issuer, promotion marker), E17 (the watchdog loop), E12 (CORS), I10–I12
(`x-w17-device`).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E37.1 | A bound request whose proof verifies and whose key is the token's binding MUST reach `next` with `dpopgw.FromContext` holding the thumbprint and the token | `TestDPoPGate_VerifiesABoundRequest` |
| E37.2 | Every refusal MUST be answered by the gate — `WWW-Authenticate` per E35.21, the error envelope, 401 or 503 (`Retry-After`, no challenge) — and `next` MUST NOT run: a token without a proof, another key than the binding, an unbound token, no binding lookup, a refused or unanswered lookup, a proof next to a bearer token, two `Authorization` headers, a proof for another path, a replay, a required gate without DPoP material | `TestDPoPGate_RefusalsCarryTheChallenge` |
| E37.3 | With nonces on, a proof without a nonce MUST be answered `use_dpop_nonce` with `DPoP-Nonce`; the retry with it MUST pass, and its response MUST NOT carry `DPoP-Nonce`: a verified response carries the current nonce only when the proof's is not the current one (RFC 9449 §8.2 — the client keeps the newest nonce it received) | `TestDPoPGate_NonceChallengeAndRotation` |
| E37.3a | Across nonce-bucket rotations, a verified response MUST carry `DPoP-Nonce` exactly on the first proof of each new bucket (the proof carries the previous bucket's nonce), never twice for the same nonce; `dpopclient.Transport` MUST keep its nonce through responses without one, so the run meets one challenge, and one more only after an idle spell longer than a nonce lives | `TestDPoPGate_NonceOnlyOnChange_AcrossRotations` |
| E37.4 | A gate that is not required MUST pass a request without DPoP material unchanged and unverified; a proof without `Authorization` MUST verify as unbound | `TestDPoPGate_OptionalAndMint` |
| E37.5 | `dpopgw.SetDeviceMetadata` MUST stamp the device id on a copy of the outgoing metadata and remove the key when there is none | `TestSetDeviceMetadata` |
| E37.6 | A `dpopgw.Error` MUST keep its cause for `errors.Is` and carry the status `dpop.GRPCCode` gives, so `WriteAuthError` answers 401 / 503 | `TestDPoPError_Status` |
| E37.7 | The DPoP auth cache MUST key a verified request on the verified thumbprint: one key's fresh proofs hit its entry, another key with the same credential headers MUST NOT read it | `TestCachedDPoPAuthFunc_KeysOnTheVerifiedThumbprint` |
| E37.8 | A request carrying DPoP material that was not verified on this request MUST NOT be answered from the cache nor fill it, on any presentation | `TestCachedDPoPAuthFunc_NeverAnswersAnUnverifiedRequest` |
| E37.9 | A request without DPoP material MUST be cached as E6 caches it; `ttl <= 0` MUST disable the cache | `TestCachedDPoPAuthFunc_BearerAndOff` |
| E37.10 | A bound ticket MUST be issued only for a request the gate verified as bound, and record its thumbprint; redemption MUST promote the token, report the thumbprint, survive re-auth, and stay one-shot | `TestDPoPTicket_BoundFlow`, `TestDPoPTicket_IssuerNeedsAVerifiedBoundRequest`, `TestTicketPrincipal_RefusesAnUnboundVerification` |
| E37.11 | Redemption MUST re-check the binding: a token rebound, unbound or revoked, or a bound ticket holding a non-DPoP credential, MUST be `ErrTicketInvalid` and run nothing; a lookup that cannot answer MUST be a 503-class error, not a refusal | `TestDPoPTicket_RedemptionChecksTheBinding` |
| E37.12 | An unbound ticket MUST be accepted with no device only when the gate is not required | `TestDPoPTicket_UnboundTicket` |
| E37.13 | A header upgrade MUST be verified by the gate; a bad proof MUST be a 401-class `dpopgw.Error`; a client MUST NOT make `Thumbprint` report a device through its own headers, and one wrapper MUST NOT trust another's promotion | `TestDPoPWSAuth_HeaderModeAndForgery` |
| E37.14 | The binding watchdog MUST ask the binding check with the stream's token and thumbprint, never the auth function, and end the stream on a refusal (including a dpop binding refusal); an outage MUST keep it open and re-ask | `TestWatchStreamBinding_AsksTheBindingQuestion`, `TestWatchStreamBinding_RefusedVersusUnanswered` |
| E37.15 | A watched stream with no binding to check MUST end at once; a disabled watchdog MUST return ctx unchanged | `TestWatchStreamBinding_NoBindingEndsTheStream` |
| E37.16 | `WithDPoPCORS` MUST allow `DPoP` and expose `DPoP-Nonce` and `WWW-Authenticate` to allowed origins only, keep the default and operator headers without duplicates, leave its argument and the defaults unchanged | `TestWithDPoPCORS` |
| E37.17 | A stream `Inner` refuses MUST NOT be marked: no device is reported and the spent ticket is not trusted on a second pass | `TestDPoPWSAuth_RefusedByInnerIsNotMarked` |
| E37.18 | An unbound proof (a cookie or credential-less request signed by any key) MUST NOT yield a device id: `DeviceID` is empty, `dpopgw.SetDeviceMetadata` stamps nothing and removes a stale copy, `principal.DeviceID` reads false | `TestDPoPGate_UnboundProofIsNoDevice` |
| E37.19 | A WS header upgrade MUST mark the stream with a device only for a token-bound proof; `Verified` MUST report the device and token of a bound stream only | `TestDPoPWSAuth_UnboundHeaderProofIsNoDevice` |
| E37.20 | An unbound ticket whose credential uses the DPoP scheme MUST be refused (`ErrTicketInvalid`) even when the gate is optional | `TestDPoPTicket_UnboundTicketWithDPoPTokenRefused` |
| E37.21 | Only `lib/dpop`, its subpackages, `lib/restgw/dpopgw`, and `tooling/e2e/dpope2e` MAY import `lib/dpop` or go-jose, and `tooling/migrate/migratecli` (a deployment's console fetch must sign when the console binds devices — T4) only `lib/dpop` and `lib/dpop/dpopclient`, never go-jose; every other package MUST NOT, so the DPoP dependency stays opt-in | `TestDPoPImportsStayInsideTheOptInPackages` |
| E37.22 | `CachedAuthFuncWithDecision` MUST bypass without reading or filling, keep namespaces apart from each other and from un-namespaced entries, neither key on nor be defeated by `IgnoreHeader`, and behave as `CachedAuthFuncWithKeyHeaders` for the zero decision or a nil hook | `TestCachedAuthFuncWithDecision` |
| E37.23 | A mint request the verifier accepted unrecorded (`dpop.MintFullAcceptUnrecorded`, full mint store) MUST reach `next` with `Verified.MintUnrecorded` set and no device; a recorded one, or any one under the default policy, MUST NOT be reported unrecorded | `TestDPoPGate_MintUnrecordedIsReported` |
| E37.24 | The gate MUST ask `BindingFunc` only for a proof that verified (signature, nonce, target, ath): a forged proof, a proof for another path or one without a nonce MUST be refused without the lookup, a good one MUST cost exactly one lookup, and a proof by another key MUST still be a binding mismatch | `TestGate_BindingIsLookedUpOnlyForAProofThatVerified` |
| E37.25 | Behind `dpopgw.VerifyOnce` (a per-request `dpop.WithVerifyOnce` slot), a proof the edge checked on this request MUST NOT be parsed and signature-checked again by the gate, which MUST still check the nonce or iat, the token's binding and record the jti exactly once (a replay refused); a request with no slot, or whose proof, method, path, token or verifier differ from the slot's, MUST be verified in full; no header can create or fill the slot | `TestVerifyOnce_GateReusesTheEdgesChecks`, `TestVerifyOnce_WithoutTheSlotTheGateVerifiesAgain`, `TestVerifyOnce_ReplayStillRefused`, `TestVerifyOnce_TheBindingIsStillChecked`, `TestVerifyOnce_SlotCannotBeForgedOrCarriedOver`, `TestVerifyRecordPath_Allocations` |

**Deliberate limits.**
- The gate does not decide what a token is worth; `dpopgw.BindingFunc` and the auth method do.
  The gate only refuses a proof that does not fit the binding the lookup reports.
- An `AuthFunc` cannot set response headers: a refusal raised inside `dpopgw.NewWSAuth` reaches the
  client without the challenge. Mount `dpopgw.Gate.Middleware` in front for the challenge.
- `dpopgw.WatchStreamBinding` keeps the principal the stream was set up with; a binding check says yes
  or no, it does not re-derive the principal.
- The generated gateway decides where the gate is mounted; nothing here mounts itself.

---

## E38. Shared DPoP replay stores

**Code.** `go/lib/dpop/dpopstore` — `compact.go` (`CompactRedisJTIStore`, `NewCompactRedisJTIStore`, `NewCompactRedisJTIStoreOnAlias`, `CompactRedisJTIStore.Close`, `CompactBuckets`, `DefaultTotalFlushInterval`: the store of code generated by codegen 0.3), `redis.go` (`RedisJTIStore`, `NewRedisJTIStore`, `NewRedisJTIStoreOnAlias`, `WithRedisPrefix`, `WithRedisMaxPerKey`, `WithRedisMaxEntries`, shared by both Redis stores, and `WithRedisTotalFlushInterval`, the compact store's: the store of code generated before 0.3), `sql.go` (`SQLJTIStore`, `NewSQLJTIStore`, `Dialect`, `Postgres`, `MySQL`, `SQLite`, `WithSQLTable`, `WithSQLMaxPerKey`, `WithSQLMaxEntries`, `WithSQLPruneEvery`, `SQLRecountEvery`, `Schema`, `EnsureSchema`, `Prune`).

**Purpose.** `dpop.JTIStore` implementations shared by every replica, so a proof accepted by one
replica is a replay on all of them (E35's memory store is per process).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `NewRedisJTIStore(rdb, ...)` | — | nil client → error. Any `redis.Scripter` (client, cluster client) |
| `NewCompactRedisJTIStore(rdb, ...)` | — | nil client → error. Any `redis.Cmdable` (client, cluster client); the same options |
| `WithRedisPrefix` | `w17:dpop:jti:` | Use another prefix for the mint store |
| `WithRedisMaxPerKey` / `WithSQLMaxPerKey` | `dpop.DefaultMaxJTIsPerKey` = 10 000 | `n <= 0` keeps the default |
| `WithRedisMaxEntries` / `WithSQLMaxEntries` | `dpop.DefaultMaxJTIs` = 200 000 per store | The total cap of one store (one prefix or table); `n <= 0` keeps the default. A full store refuses with `ErrJTIStoreFull`. Size it for peak proofs per second times the jti ttl; give the mint store a smaller cap of its own |
| `WithRedisTotalFlushInterval` | `DefaultTotalFlushInterval` = 1 s | The compact store only: how often it adds its recorded proofs to the total counter and reads the counters back; `d <= 0` keeps the default. The other replicas' proofs reach its total-cap estimate about one interval late |
| `CompactRedisJTIStore.Close` | — | Stops the background flush (started by the first `Record`) and flushes what is left; idempotent. A `Record` after it still records, its count stays local |
| `NewSQLJTIStore(db, dialect, ...)` | — | nil db or unknown dialect → error |
| `WithSQLTable` | `w17_dpop_jti` | Must match `[a-z_][a-z0-9_]{0,62}` or construction fails |
| `WithSQLPruneEvery` | 256 records | `n <= 0` keeps the default |
| Schema | not created | `EnsureSchema` creates it (idempotent); `Schema()` gives the DDL for migrations |

**Shares.** E35 (`JTIStore` contract, `ErrJTIStoreFull`, `ErrUnavailable`). The Redis store
uses a `redis.Client` (as `lib/redis` opens it: rueidis behind it, auto-pipelined, the record script never retried);
the SQL store `database/sql` with the caller's driver.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E38.1 | `Record` MUST insert if absent and otherwise return the stored record unchanged | `TestCompactRedisJTIStore_Contract`, `TestCompactRedisJTIStore_Contract_Live`, `TestCompactRedisJTIStore_Cluster_Live`, `TestRedisJTIStore_Contract`, `TestSQLJTIStore_Contract_SQLite`, `TestRedisJTIStore_Contract_Live`, `TestSQLJTIStore_Contract_PostgresLive`, `TestSQLJTIStore_Contract_MySQLLive` |
| E38.2 | An expired entry MUST free its key; Redis keys MUST carry the ttl and vanish after it; expired SQL rows MUST be swept | same contract tests, `TestCompactRedisJTIStore_LayoutAndTTL`, `TestRedisJTIStore_KeysCarryTheTTL`, `TestSQLJTIStore_PrunesExpiredRows` |
| E38.3 | One thumbprint MUST NOT exceed its share (`ErrJTIStoreFull`); other keys MUST keep working and the share MUST free with expiry (the compact store: once the ttl and at most one bucket, `ttl / CompactBuckets`, have passed) | same contract tests (`per-key share`), `TestCompactRedisJTIStore_PerKeyShareFollowsTheTTL` |
| E38.4 | Concurrent `Record`s of one key MUST have exactly one winner, and every loser MUST see the winner's record, on MySQL also with `CLIENT_FOUND_ROWS` | same contract tests (`concurrent writers, one winner`), `TestCompactRedisJTIStore_DoubleSubmitAcrossClients_Live`, `TestSQLJTIStore_LostRaceReadsTheWinner` |
| E38.5 | Two verifiers sharing the stores MUST refuse a proof the other accepted (`ErrReplay`) | same contract tests (`replicas sharing the store refuse a replay`) |
| E38.6 | A failing backend MUST return an error and never report a record as created; it MUST NOT read as a full store — except a Redis refusing the write for its memory (OOM), which MUST read as a full store (503 + `Retry-After`, never 500) | `TestCompactRedisJTIStore_FailingBackendFailsClosed`, `TestCompactRedisJTIStore_OOMIsAFullStore_Live`, `TestRedisJTIStore_FailingBackendFailsClosed`, `TestSQLJTIStore_FailuresAndConfig` |
| E38.7 | Invalid configuration (nil client or db, unknown dialect, unsafe table name, a bad alias sub-prefix) MUST be refused at construction | `TestCompactRedisJTIStoreOnAlias`, `TestRedisJTIStore_FailingBackendFailsClosed`, `TestSQLJTIStore_FailuresAndConfig` |
| E38.8 | A store MUST NOT exceed its total cap (`ErrJTIStoreFull`), MUST still return the stored record for a key it holds when full — on Redis also when the key's total-set member was lost, so a replay is never read as full (and never accepted unrecorded) — and MUST free room as entries expire (on SQL within `SQLRecountEvery`, counting its own inserts in between; the compact store by its estimate of the total, below) | same contract tests (`total cap`), `TestCompactRedisJTIStore_EstimateFollowsTheBuckets`, `TestSQLJTIStore_TotalCapBetweenRecounts`, `TestRedisJTIStore_FullStoreStillAnswersForARecordedJTI` |
| E38.9 | A record refused by the per-key share, or a repeat of a recorded jti, MUST NOT take a place under the total cap | same contract tests (`a refused record takes no place under the total cap`), `TestCompactRedisJTIStore_RepeatsDoNotCount`, `TestRedisJTIStore_RepeatReleasesItsReservation` |
| E38.10 | A flood of unbound proofs from throwaway keys MUST fill only the mint store: bound proofs MUST keep passing through the same backend, `MintFullAcceptUnrecorded` MUST keep minting; on Redis the flood MUST leave at most the mint cap's keys (refused proofs none), so a `noeviction` Redis keeps the memory the bound store needs | same contract tests (`a mint flood fills only the mint store`), `TestCompactRedisJTIStore_FloodStaysWithinTheCap`, `TestRedisJTIStore_FloodStaysWithinTheCap` |
| E38.11 | The compact store MUST answer a fresh proof under its caps in one round trip — its script alone, no pipeline, no counter command — and MUST load its script again after a Redis lost it, counting the Record once | `TestCompactRedisJTIStore_OneRoundTrip`, `TestCompactRedisJTIStore_ReloadsAFlushedScript`, `TestCompactRound_Allocations` |
| E38.12 | The compact store's total counter MUST receive its recorded proofs within the flush interval and on `Close`, never from the request path; a failed flush MUST keep its count for the next and MUST NOT fail a `Record`; a replica that recorded none of the proofs MUST refuse once their flush reaches its estimate (about one interval); the replay check MUST stay synchronous across replicas whatever the estimate | `TestCompactRedisJTIStore_TotalFlushInterval`, `TestCompactRedisJTIStore_CloseFlushes`, `TestCompactRedisJTIStore_CapReachedThroughTheEstimate`, `TestCompactRedisJTIStore_ReplayRefusedAcrossStores`, `TestCompactRedisJTIStore_Cluster_Live` |

**Deliberate limits.**
- The compact Redis store (codegen 0.3) keeps one key per accepted proof — `<prefix>{<12 chars
  of the thumbprint's SHA-256>}<22 chars of the key's SHA-256>`, value first seen (8 bytes)
  and the proof's 32-byte SHA-256 (`JTIRecord.ProofSum`) — and counts its caps in `CompactBuckets`
  (8) buckets of the ttl instead of indexing entries (a hash per thumbprint with a field per
  bucket, a counter key per store bucket): a cap sums the last 9 buckets, so it counts the
  entries of the whole ttl and of at most one bucket more, never fewer. Its per-key share is
  checked in the same script that writes the entry (atomic, the thumbprint's hash slot), and
  that script is the only command of a `Record`. Its total cap is a capacity guard, not a
  replay check, judged by an estimate kept in memory: the counters as last read plus what this
  store recorded since. A background flush adds the store's recorded proofs to the current
  bucket's counter (`INCRBY` with the bucket's ttl) every `WithRedisTotalFlushInterval` (1 s)
  and on `Close`, then reads the counters back; on a new bucket the estimate carries over the
  buckets still counted and asks for a fresh reading at once. The estimate therefore lags the
  other replicas by about one interval: the total can pass the cap by what they recorded in
  the last interval plus the `Record`s in flight, never by more, and a full store frees up to
  one interval after its oldest bucket leaves the window. A repeat or a refusal counts
  nothing. A failed flush is logged (once a minute) and retried, never failing a `Record`;
  counts not flushed when a process dies without `Close` are lost to the estimate (at most
  one interval's). The thumbprint's counters live `CompactBuckets + 2` buckets from the last
  `Record`, at most one bucket longer than they are counted for. It does not see
  `RedisJTIStore`'s keys, nor that store its own.
- The Redis store needs a Redis whose `maxmemory-policy` is `noeviction`, since an evicted jti
  reopens a replay window early; the total caps of the stores on it bound what each can take
  of its memory, so size `maxmemory` for both caps. The cap is reserved in a Lua script of its
  own (the total set lives in its own cluster hash slot) before the record script runs; an
  unused reservation (refused, failed, or a repeat of a recorded jti) is released, and one
  left by a crash expires with the entry's ttl. Because the reservation cannot see the jti
  key (another slot), a full answer is checked against the jti key before it is returned.
  Redis keys expire on the server's clock; the per-key count, the total and the SQL store
  judge expiry by `rec.FirstSeen`, the verifier's clock.
- The SQL total cap is judged against a count each replica keeps, recounted every
  `SQLRecountEvery` (1 s) or every prune interval of records: other replicas' inserts since
  the last count are not seen, so the table can overshoot the cap by what they insert in that
  interval, and a full table reopens up to 1 s after rows expire. Counting the table on every
  record would cost a scan per proof.
- The SQL per-key share is counted before the insert: concurrent `Record`s of one thumbprint
  can overshoot it by the number in flight.
- Live tests run against the servers named by `W17_REDIS_ADDR`, `W17_PG_DSN` and
  `W17_MYSQL_DSN`; CI requires them (`W17_REQUIRE_LIVE_REDIS`, `W17_REQUIRE_LIVE_MIGRATOR`).
  The compact store's OOM test fills a Redis of its own (`W17_DPOP_REDIS_OOM_ADDR`,
  required by `W17_REQUIRE_LIVE_REDIS_OOM`), and its cluster test runs in the redis-cluster
  job (`W17_TEST_REDIS_CLUSTER_DSN`).

---

## E39. DPoP TypeScript client

**Code.** `ts/dpop/src` (`@w17/dpop`) — `jwk.ts` (`jwkThumbprint`, `canonicalJwk`, `publicJwk`), `key.ts` (`generateKeyPair`, `dpopKey`, `loadOrCreateKey`, `KeyStore`, `MemoryKeyStore`, `IndexedDBKeyStore`, `FallbackKeyStore`, `defaultKeyStore`), `proof.ts` (`createProof`, `signClaims`, `normalizeHTU`, `accessTokenHash`), `fetch.ts` (`createDpopFetch`, `DpopRequestInit`, `DpopOriginError`, `DpopRefusedError`, `isDeviceRevoked`, `isSessionExpired`, `isUseNonceChallenge`), `ticket.ts` (`issueStreamTicket`, `withTicket`, `DpopTicketError`), `base64url.ts`; `node.ts` (`@w17/dpop/node`: `FileKeyStore`). No runtime dependency: signing and hashing are WebCrypto (`globalThis.crypto.subtle`, browsers and Node >= 20); the package assembles the JWS and JWK JSON only. Tests are vitest under `ts/dpop/test`, named below as `file › test`; the cross-language tests are Go tests in `go/lib/dpop/ts_fixture_test.go`.

**Purpose.** The client side of E35 for browsers and Node: an Ed25519 (EdDSA) device key held
by WebCrypto — ECDSA P-256 (ES256) where WebCrypto has no Ed25519 — its RFC 7638 thumbprint (the device id), RFC 9449 proofs, and a fetch wrapper that
attaches `Authorization: DPoP <token>` and a proof to a request with a token (a proof alone to
a mint call, nothing to any other request), follows `DPoP-Nonce`, retries once on
`use_dpop_nonce`, and turns `DEVICE_REVOKED` / `SESSION_EXPIRED` refusals into typed errors.
The generated TypeScript transport and the admin runtime (E40) embed this source.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `createDpopFetch({ origins })` | required | Each must be a bare `http(s)://host[:port]` (a trailing `/` allowed); empty, a path, a query, user info or another scheme → throws at construction |
| `keyStore` | required | `MemoryKeyStore`, `IndexedDBKeyStore`, `FileKeyStore` or the caller's own `KeyStore` |
| `getToken` | none (no `Authorization`, no `ath`) | An empty string counts as no token; a throw fails the request. Without a token a request carries DPoP only when it is a mint call |
| `mintPaths` | none | Paths whose requests are mint calls, compared with the request URL's path exactly (query ignored). Not starting with `/`, or holding `?` or `#` → throws at construction |
| `{ mint: true }` on a call | false | Marks that call as a mint call: without a token it still carries an unbound proof |
| `fetch` | `globalThis.fetch` | — |
| `IndexedDBKeyStore({ dbName, storeName, key, indexedDB })` | `w17-dpop`, `keys`, `device`, `globalThis.indexedDB` | No IndexedDB → every call rejects |
| `FallbackKeyStore(primary, fallback, onFallback)` | fallback `MemoryKeyStore` | After the primary's first failure every call goes to the fallback, seeded with the pair the primary last returned or stored; `onFallback` is called once |
| `defaultKeyStore(onFallback)` | — | IndexedDB wrapped in `FallbackKeyStore` where `globalThis.indexedDB` exists, `MemoryKeyStore` otherwise |
| `FileKeyStore(path, { exportPrivateKey: true })` | — | Anything but `exportPrivateKey: true`, or an empty path → throws: the store writes the private key to disk and the caller must say so. For servers, CLIs and tests |
| `issueStreamTicket(fetch, baseUrl, { path })` | `/api/ws/ticket` | Appended to `baseUrl` without its trailing `/` |

**Shares.** E35 (the wire it produces: header, claims, `NormalizeHTU`, the challenge), E36
(the same retry and refusal rules as `dpopclient`), E37 (the ticket the gateway issues to a
bound request), E3 (the error envelope a refusal is read from).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E39.1 | The thumbprint MUST be RFC 7638: the required members only, sorted, no whitespace, SHA-256, base64url; it MUST reproduce the RFC 7638 RSA example and the RFC 9449 EC key's jkt | `jwk.test.ts › matches the RFC 7638 RSA example`, `› matches the RFC 9449 EC example's jkt`, `› hashes only the required members…`, `› is independent of member order and extra members` |
| E39.2 | A generated device key MUST be Ed25519 where WebCrypto can make one and ECDSA P-256 where `generateKey` throws for Ed25519 (since 0.4; ECDSA P-256 only before), with a non-extractable private key unless the store asks for an extractable one; a key that is neither, or a pair whose halves are of two algorithms, MUST be refused; a stored key (IndexedDB, `FileKeyStore`, including a PEM the Go SDK wrote) MUST keep the algorithm it was made with | `jwk.test.ts › makes an Ed25519 key by default…`, `› falls back to P-256 where WebCrypto has no Ed25519`, `› generates a non-extractable private key by default (…)`, `› refuses a key that is not Ed25519 or ECDSA P-256`, `› refuses a pair whose halves are of two algorithms`, `keystore.test.ts › generates an extractable key only for a store that asks`, `› keeps a stored P-256 pair and signs ES256 with it…`, `› loads a … key file with its own algorithm`, `› loads a … key file the Go SDK wrote` |
| E39.3 | A proof header MUST be exactly `typ: dpop+jwt`, the key's `alg` (`EdDSA` for Ed25519, `ES256` for P-256) and a `jwk` with only its public members: `kty`, `crv`, `x` (OKP) or `kty`, `crv`, `x`, `y` (EC) | `proof.test.ts › has the RFC 9449 header: typ, EdDSA for a new key…`, `› has the RFC 9449 header with ES256 for a P-256 key`, `jwk.test.ts › makes an Ed25519 key by default and exports exactly its three public members`, `› exports exactly the four public members of a P-256 key` |
| E39.4 | The claims MUST be `jti` (fresh, 128 random bits), `htm`, `htu`, `iat` (seconds), plus `ath` only with a non-empty token (the RFC 9449 example value) and `nonce` only when one is known | `proof.test.ts › carries jti, htm, htu and iat…`, `› sets ath to the token hash…`, `› draws a fresh 128-bit jti per proof`, `› computes the RFC's ath` |
| E39.5 | The signature MUST be 64 bytes (Ed25519's R‖S, or ES256's raw r‖s) that WebCrypto verifies against the embedded key under the header's alg and no other, and MUST NOT verify once a claim or the key changes; the test's verifier MUST accept the RFC 9449 example proofs and refuse one with a flipped bit | `proof.test.ts › …: is signed with a 64-byte signature…`, `› …: does not verify once a claim is changed`, `› …: does not verify under another key`, `› does not pass an EdDSA signature off as ES256 or the reverse`, `› verifies the RFC's example proofs`, `› refuses an RFC proof with one bit of its signature flipped` |
| E39.6 | `normalizeHTU` MUST agree with the Go `NormalizeHTU` table: lower-case scheme and host, no default port, `/` for an empty path, no query or fragment, user info and a missing authority refused | `proof.test.ts › normalises like the Go verifier`, `› refuses what the Go verifier refuses` |
| E39.7 | The Go verifier MUST accept proofs this package made — direct, and through the fetch wrapper's nonce retry to the ticket issuer and on a tokenless mint call — and return the thumbprint the TypeScript side computed, for an ES256 and an EdDSA key alike; it MUST refuse each of them with another nonce, method, path, token, binding or signature | `TestTSProofsVerify`, `TestTSProofsRefusedWhenTheirBindingsChange`, `TestTSThumbprintsMatch` (fixtures `go/lib/dpop/testdata/ts_proofs.json` (ES256) and `ts_proofs_eddsa.json` (EdDSA), regenerated with `npm run fixture` in `ts/dpop`) |
| E39.8 | A request to an allowed origin with a token MUST carry `Authorization: DPoP <token>` and a proof for its method and URL (no query or fragment) with the token's `ath`; a mint call without a token, neither `Authorization` nor `ath` | `fetch.test.ts › attaches Authorization: DPoP and a proof…`, `› sends no Authorization and no ath on a mint call without a token` |
| E39.9 | A request to any other origin (another host, a suffix host, another scheme or port) MUST throw `DpopOriginError` before anything is sent or the token is read; the origin checked MUST be the one the built `Request` resolved (a URL-like object that is not a `URL`, a relative URL under a document base), never the input; a configuration without a valid origin MUST throw | `fetch.test.ts › throws for any other origin before sending or reading the token`, `› checks a URL-like object that is not a URL by what the Request resolves`, `› checks a relative URL as the Request resolves it, not against location`, `› matches origins after normalisation`, `› refuses a configuration without a valid origin` |
| E39.10 | A 401 with `use_dpop_nonce` and a new `DPoP-Nonce` MUST be retried exactly once, with a new proof carrying that nonce and the same body, a streamed body included; a second refusal MUST be returned and its nonce learned | `fetch.test.ts › retries a use_dpop_nonce refusal once…`, `› re-sends a streamed body on the retry`, `› retries exactly once against a server that keeps asking` |
| E39.11 | A 401 without the challenge, without a nonce, or naming the nonce the proof already carried MUST NOT be retried; the challenge MUST be recognised only as the DPoP scheme | `fetch.test.ts › does not retry without a challenge…`, `› finds the DPoP challenge alone or among others`, `› ignores other errors, other schemes and look-alikes` |
| E39.12 | A nonce sent on any response MUST be used by the next proof to that origin, and only that origin | `fetch.test.ts › learns a nonce from a success and keeps nonces per origin` |
| E39.13 | The caller's `Request` MUST NOT be modified; the sent request MUST refuse redirects; a `no-cors` request MUST be refused | `fetch.test.ts › does not modify the caller's Request, and refuses redirects`, `› refuses a no-cors request…` |
| E39.14 | Concurrent first requests MUST share one generated key; a failed key load MUST NOT be remembered | `fetch.test.ts › generates one key for concurrent first requests and keeps it`, `› retries the key load after a failing store…` |
| E39.15 | A 401 or 403 whose JSON envelope names `DEVICE_REVOKED` or `SESSION_EXPIRED` in `error.details[].code` MUST throw `DpopRefusedError` with the reason, status and a still-readable response; anything else MUST be returned as is; `discardKey` MUST clear the store and the nonces so the next request signs with a new key | `fetch.test.ts › throws DEVICE_REVOKED as a typed error that can discard the key`, `› throws SESSION_EXPIRED, from a 403 too`, `› returns every other refusal as a plain response`, `› forgets nonces with the key`, `› discards unconditionally without a thumbprint` |
| E39.16 | `IndexedDBKeyStore` MUST persist the CryptoKeyPair itself, so a reload gets the same non-extractable key, still able to sign; `FileKeyStore` MUST write PKCS #8 PEM (the format of Go `dpop.Key.SaveFile`) with mode 0600, replacing an existing file | `keystore.test.ts › persists a non-extractable key across store instances…`, `› keeps keys under different record keys apart`, `› writes a PKCS #8 PEM with mode 0600…`, `› replaces an existing file…`, `› must be told it writes the private key out` |
| E39.17 | `issueStreamTicket` MUST make a signed, token-bound POST to the issuer path (following a nonce challenge) and return the ticket; a refusal or a body without a ticket MUST throw `DpopTicketError`, a revoked device `DpopRefusedError` | `ticket.test.ts › POSTs a signed, token-bound request…`, `› takes a configured path…`, `› throws DpopTicketError…`, `› lets a revoked device surface as DpopRefusedError` |
| E39.18 | A refusal MUST carry the thumbprint of the key that signed the refused request, and its `discardKey` MUST delete the stored key only when the STORE holds that thumbprint: a key made since then — by this wrapper or by another one on the same store (another tab) — MUST survive a stale refusal, and the discarding wrapper MUST then sign with the store's key; a request made while a discard is in progress MUST wait for it and MUST NOT sign with or reload the key being discarded; `reloadKey` MUST make the next request load the store's key, and a reload that cannot read the store MUST go on with the key the wrapper had (a discard forgets it); a store with `clearIf` (`IndexedDBKeyStore`: the thumbprint is saved with the record, compared and deleted in one readwrite transaction) MUST be used for the compare-and-delete | `fetch.test.ts › tags a refusal with the key it was raised for`, `› does not let a stale refusal discard a newer key`, `› discards through the store's own compare-and-delete…`, `› keeps signing with the key it had when a reload cannot read the store`, `keystore.test.ts › clearIf deletes only the record with that thumbprint…`, `› does not let another tab's stale refusal delete the key this tab just made`, `› reloadKey makes a tab adopt the key another tab put in the store`, `› makes requests wait for a discard instead of reloading the revoked key` |
| E39.21 | `loadOrCreateKey` MUST use the key the store holds once it is done, not the one it generated: with `saveIfAbsent` (which `IndexedDBKeyStore` implements in one readwrite transaction) two pages creating a key at once MUST end up with one key; without it the store is read back after saving; a stored record that is not a usable Ed25519 or P-256 pair MUST count as absent and be replaced | `keystore.test.ts › uses the key the store holds after saving…`, `› makes ONE key for two pages creating one at the same moment on IndexedDB`, `› saveIfAbsent keeps a pair that is already there`, `› treats a stored record that is not an Ed25519 or P-256 pair as absent…` |
| E39.22 | `FallbackKeyStore` MUST use the fallback for every call after the primary's first failure, seeded with the pair the primary last held, and report it once however many calls fail together; `defaultKeyStore` MUST give a working key where IndexedDB exists but fails, and a `MemoryKeyStore` where there is none | `keystore.test.ts › goes on in memory once the primary store fails…`, `› seeds the fallback with the pair the primary last held`, `› reports the switch once…`, `› uses the primary store while it works`, `› defaultKeyStore: IndexedDB that fails to open…`, `› defaultKeyStore: memory where there is no IndexedDB` |
| E39.19 | A refusal body MUST be read only up to `MAX_REFUSAL_BODY` (64 KiB) before parsing; a longer one MUST be returned as a plain response with its body intact | `fetch.test.ts › does not parse a refusal body over the cap, and leaves it readable`, `› still recognises a refusal just under the cap` |
| E39.20 | A request with no token that is not a mint call (`{ mint: true }` or a path in `mintPaths`, matched exactly) MUST be sent with no `DPoP` and no `Authorization` header, still refusing redirects, without loading or making a key, and its refusal MUST come back as a plain response; a mint call or a token MUST make it carry a proof; a mint path that is not a path MUST throw | `fetch.test.ts › sends a request without a token and not a mint call with no DPoP headers…`, `› signs a mint call marked on the call, and a token request`, `› signs a request to a configured mint path, by its exact path`, `› refuses a mint path that is not a path`, `› returns a refusal of an unsigned request as a plain response` |
| E39.23 | A body the client gives up on — the refused challenge before its retry, a request body refused for its origin, a ticket refusal — MUST be cancelled without awaiting the cancel: a body that is one branch of a tee whose sibling nobody reads (Next.js's server fetch tees every GET response) settles its cancel only with the sibling's, and the awaited request hung forever | `fetch.test.ts › retries a challenge whose body is a tee branch nobody else reads (Next.js GET)`, `› throws for any other origin before sending or reading the token`, `ticket.test.ts › throws DpopTicketError for a refusal or a body without a ticket` |
| E39.24 | Against a gateway that sends `DPoP-Nonce` only when it changes, a run of requests across nonce-bucket rotations MUST meet one challenge in all, and every proof MUST carry the newest nonce the origin sent: a response without the header leaves the held nonce as it was | `fetch.test.ts › keeps working across nonce rotations with one challenge in all` |

**Deliberate limits.**
- The key's algorithm is chosen once, when it is made: Ed25519 where WebCrypto has it, P-256 where
  it throws. A browser that gains Ed25519 later keeps its P-256 key (the session is bound to its
  thumbprint) until the key is discarded. The server accepts both.
- Redirects are refused, not followed: a proof is bound to the URL it was made for, so the
  redirect target would refuse it, and following would hand it the token.
- Only a 401 with `WWW-Authenticate: DPoP error="use_dpop_nonce"` triggers the retry, as in E36.
- Nonces live in memory per `createDpopFetch` instance, per origin.
- Refusal reasons are read only from `error.details[].code` of a JSON 401 or 403 of at most 64 KiB.
- The key is never discarded on its own: after `DEVICE_REVOKED` the caller decides when to
  call `discardKey`.
- `IndexedDBKeyStore` is tested against `fake-indexeddb` in Node, not in a browser.
- `FileKeyStore` writes the private key unencrypted (mode 0600); a browser has no use for it.
- Which calls are mint calls is the caller's to say; a tokenless sign-in call that is neither
  marked nor under `mintPaths` reaches the server with no proof and is refused there.

---

## E40. DPoP in the admin runtime

**Code.** `ts/admin-runtime/src` (`@w17/admin-runtime`) — `auth.ts` (`configureAuth`, `deviceFetch`, `onDeviceRevoked`, `getToken`, `setToken`, `clearToken`, `takeFragmentParam`), `api.ts` (`apiCall`, the one fetch site), `oauth.ts` (`consumeRedirect`, `federatedStartURL`, `exchangeCode`, `challengeOf`), `Login.tsx`, `App.tsx`; `src/dpop/` is a verbatim copy of the browser half of `ts/dpop/src` (E39), kept by `tools/admin-dpop.sh sync` and checked by `tools/admin-dpop.sh check` (`make check-admin-dpop`, CI job `ts`). Tests are vitest under `ts/admin-runtime/src`, named below as `file › test`.

**Purpose.** The admin SPA's side of device identity: when the admin it serves binds sessions
to a device key, every request is signed by E39's fetch wrapper with this browser profile's
key, the sign-in is a mint call, a revoked device sends the operator back to sign in, and a
federated sign-in comes back with a one-time code the SPA redeems itself (PKCE) instead of a
session in the URL.

**Configuration** (the admin spec's `auth`, written by the platform's admin generator).

| Setting | Default | Invalid or edge values |
|---|---|---|
| `auth.dpop` | absent = off | Only `true` turns signing on. Off, every request is the Bearer request it was before this feature, and `public_computer` is neither offered nor honoured |
| `auth.oauth_exchange_endpoint` | absent | A path on the admin's origin or an absolute http(s) URL; its origin is added to the signer's allowed origins. Set, sign-in buttons start a PKCE flow and `#code=` is redeemed there; absent, the buttons are plain links and `#token=` is read (Bearer only) |
| `configureAuth(auth, { keyStore })` | `defaultKeyStore()` (E39) | Called by `App` once, before the fragment is read. `keyStore` is a test seam |

**Shares.** E39 (the signer, key stores and refusal errors it embeds), E3 (refusals are read
from the error envelope), E22 (the plugin's OAuth callback answers with a browser redirect
carrying `#code=`), the `w17_admin_token` key in `localStorage` / `sessionStorage` with every
tab of the origin, and the IndexedDB device key with every page of the origin.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E40.1 | With `auth.dpop` absent or false, a request MUST be the Bearer request it was before — same URL as given, same init, no `DPoP` header — and `public_computer` MUST be neither offered nor honoured | `device.test.ts › sends Bearer, no proof, to the endpoint as given…`, `› ignores the public-computer choice…`, `› is what configureAuth returns to…`, `devicelogin.test.tsx › offers no public-computer box, and signs in with Bearer…` |
| E40.2 | With it on, a request with a token MUST carry `Authorization: DPoP <token>` and a proof for its method, absolute URL and token, signed by the stored device key; Bearer MUST never be sent; a request without a token that is not a mint MUST carry no DPoP headers | `device.test.ts › signs a request: Authorization DPoP and a proof…`, `› never sends Bearer`, `› sends a request without a token and not a mint with no DPoP headers` |
| E40.3 | The password sign-in and the code exchange MUST be mint calls: an unbound proof and no `Authorization`, even with a token stored; the next ordinary request MUST carry the token again | `device.test.ts › makes a sign-in a mint call…`, `devicelogin.test.tsx › signs in with a mint proof and no token…` |
| E40.4 | The token MUST be sent only to the admin's origin and the exchange endpoint's; a request elsewhere MUST be refused before anything is sent | `device.test.ts › refuses to send the token to another origin`, `› signs for the exchange endpoint's origin when it is another` |
| E40.5 | `DEVICE_REVOKED` on a request sent under the current sign-in MUST discard the key it was raised for, clear the session, and tell `onDeviceRevoked` listeners once for any number of requests in flight; `App` MUST then show the sign-in screen saying why | `device.test.ts › ends the session once, discards the key, and tells the app`, `devicelogin.test.tsx › sends the user back to sign in when the device was revoked…` |
| E40.6 | A `DEVICE_REVOKED` answer to a request sent before a later sign-in — in this tab or (by the storage event) another — MUST NOT end the newer session | `device.test.ts › does not end a session the user signed in to after the refused request was sent`, `› does not end a session another tab signed in to meanwhile` |
| E40.7 | A password sign-in refused with `DEVICE_REVOKED` (the stored key was revoked) MUST be re-sent once, with the same body, on a fresh key, without telling the listeners; the code exchange (one-time input) MUST be sent once and the key discarded | `device.test.ts › re-sends a password sign-in once, on a fresh key…`, `› sends a one-time mint (the code exchange) once, and discards the key`, `devicelogin.test.tsx › signs in on a fresh key when the stored one was revoked` |
| E40.8 | `SESSION_EXPIRED` MUST surface as the 401 it is, keeping the key and telling no listener | `device.test.ts › is the 401 it is…` |
| E40.9 | A sign-in whose response says `public_computer: true` MUST keep the token in `sessionStorage` only, remove the profile's `localStorage` token, survive a reload of the same tab, and follow no other tab; a later normal sign-in MUST move it back to `localStorage`. A sign-in the operator marked public MUST be kept that way even when the response does not echo the field. `public_computer` MUST be sent only when the operator ticked the box | `device.test.ts › public computer: sessionStorage only…`, `› a normal sign-in replaces a public-computer one…`, `› a reload in the same tab restores…`, `› a public-computer session follows no other tab`, `devicelogin.test.tsx › signs in with a mint proof…`, `› sends no public_computer when the box is not ticked`, `› keeps a public-computer session tab-only even when the answer does not echo it` (both suites) |
| E40.10 | Every sign-in (`setToken`) and another tab's sign-in (the storage event) MUST make this tab sign with the key the store holds (`reloadKey`); storage events for other keys or other storage areas MUST be ignored | `device.test.ts › another tab's sign-in: this tab signs with the key the store holds now`, `› a sign-in makes this tab sign with the key the store holds`, `› ignores storage events for other keys and other storage areas` |
| E40.11 | Once the key store has fallen back to memory — or where there is no IndexedDB at all — the tab MUST use only its own token, kept in its memory, and ignore other tabs' sign-ins: it MUST NOT read or write another tab's token in the shared `localStorage` / `sessionStorage` slots, nor clear it. A token this tab wrote to a shared slot before an IndexedDB failure (bound to the key the fallback is seeded with) MUST stay this tab's session, and its sign-out MUST clear it while the slot still holds it | `device.test.ts › an IndexedDB that fails keeps the key, and every later token, in this tab's memory`, `› a tab whose IndexedDB fails neither signs with nor clears the other tabs' token`, `› an IndexedDB that fails mid-session keeps this tab's session, and its sign-out clears it`, `› a fallen-back tab's sign-out leaves a token another tab wrote since`, `› no IndexedDB at all: the key is this tab's, and so is every token` |
| E40.12 | With an exchange endpoint, a sign-in button MUST add the S256 `code_challenge` of a fresh 43-character verifier to its `start_url`, keeping the verifier (and the public-computer choice) in this tab's `sessionStorage`; the exchange MUST send `{code, code_verifier}` (plus `public_computer` when chosen), use the verifier once, and store the session it returns | `device.test.ts › adds an S256 challenge to the start URL…`, `› sends no public_computer the user did not ask for`, `› uses the verifier once`, `devicelogin.test.tsx › starts a federated sign-in with a PKCE challenge…`, `› redeems a #code= the callback sent back…` |
| E40.13 | A code this tab holds no verifier for MUST NOT be sent, and the sign-in screen MUST say why; an exchange answer without a token MUST store nothing | `device.test.ts › refuses a code this tab holds no verifier for…`, `› refuses an exchange without an endpoint, or whose answer has no token`, `devicelogin.test.tsx › shows why a code could not be redeemed` |
| E40.14 | `#code=` and `#token=` MUST leave the URL before the router reads it, without a history entry, keeping the rest of the fragment; with device identity on a `#token=` MUST be dropped, not stored, and the operator asked to sign in again; `#code=` MUST be left alone on an admin without an exchange endpoint | `device.test.ts › takes #code= out of the URL for the exchange`, `› drops a #token= on a device-binding admin…`, `› still stores a #token= on a Bearer admin`, `› leaves #code= alone…`, `devicelogin.test.tsx › drops a #token= and asks the user to sign in again`, `authredirect.test.ts` |
| E40.15 | A code exchange MUST NOT carry a stored token on the Bearer path either; the Bearer password sign-in stays the request it was | `device.test.ts › sends no stored Bearer token with a code exchange`, `devicelogin.test.tsx › offers no public-computer box, and signs in with Bearer…` |
| E40.16 | With an exchange endpoint a sign-in option MUST be a button, not a link to the bare `start_url`; one start MUST run at a time (the buttons disabled meanwhile); without WebCrypto the screen MUST say that a sign-in needs HTTPS, and any other failed start MUST be shown | `devicelogin.test.tsx › starts a federated sign-in with a PKCE challenge…`, `› starts one federated sign-in at a time`, `› explains that a sign-in needs HTTPS where there is no WebCrypto`, `› says why a federated sign-in could not start` |
| E40.17 | `src/dpop` MUST be byte-identical to `ts/dpop/src` for every browser file and hold no other file | `tools/admin-dpop.sh check` (CI job `ts`) |

**Deliberate limits.**
- Whether to sign is the spec's to say (`auth.dpop`); the SPA never probes the server. A
  binding admin whose spec lacks the flag gets Bearer requests and refuses them.
- WebCrypto (`crypto.subtle`) is required with device identity on: a page served over plain
  HTTP from anything but `localhost` has none, and every signed request fails.
- The admin has no token refresh, so there is nothing to keep off the mints.
- `public_computer` is sent under that name, offered only on a device-binding admin and sent
  only when ticked. A sign-in method without the field drops it unread and cannot echo it, so
  the operator's own choice decides where the session is kept (see E40.9).
- The fragment parameter the code arrives in is `code` (the plugin's
  `browser_redirect.token_param`); the session parameter stays `token`.
- A verifier lives in the tab that started the flow; a sign-in finished in another tab or
  window has to be started again there.
- Signing is tested in jsdom against a scripted fetch that verifies each proof with WebCrypto,
  with `MemoryKeyStore` or `fake-indexeddb`, not in a browser.
- A token minted with a key another tab replaced meanwhile is kept: the replacement happens only
  after that key was revoked, so the token is refused anyway and the operator signs in again.

---

## E41. Captcha verification

**Code.** `go/lib/captcha` (`Config`, `FromEnv`, `New`, `NewFromEnv`, `Verifier.Verify`,
`Header`); `go/lib/restgw/captcha.go` (`RequireCaptcha`, `CodeCaptcha*`).

**Purpose.** A REST endpoint that requires a solved captcha (`RestEndpoint.captcha`) has the
browser's token verified with the provider — Cloudflare Turnstile's siteverify — before the
backend is called. Off unless the gateway has the provider's secret.

**Configuration** (`<PREFIX>_CAPTCHA_*`, read by `FromEnv`).

| Setting | Default | Invalid or edge values |
|---|---|---|
| `_SECRET` | empty = off | Off, `New` returns nil and every call passes; `NewFromEnv` logs that once |
| `_PROVIDER` | `turnstile` | Case-insensitive; any other name is refused by `New` |
| `_VERIFY_URL` | Turnstile's siteverify | A stub's, in tests |
| `_TIMEOUT` | `5s` | Not a positive Go duration → `FromEnv` errors |
| `_HOSTNAMES` | any | Comma-separated, case-insensitive; the answer's hostname must be one |

**Behaviour.**

| ID | Rule | Tests |
|---|---|---|
| E41.1 | Without a secret the verifier MUST be nil and MUST pass every call | `captcha_test.go › TestVerify_NoSecretIsOff` |
| E41.2 | A call MUST send the provider the secret, the token (trimmed), the client address and a 128-bit idempotency key | `› TestVerify_ASolvedTokenPassesAndTheProviderSeesTheCall` |
| E41.3 | No token MUST be ErrMissing and a token over 2048 bytes ErrRejected, both without asking the provider; a rejection (used, expired, forged, another hostname) MUST be ErrRejected; a refused secret, an HTTP 5xx or a second internal-error MUST be ErrUnavailable | `› TestVerify_Refusals` |
| E41.4 | A provider error MUST be retried once, with the same idempotency key | `› TestVerify_ARetryKeepsItsIdempotencyKey` |
| E41.5 | An unknown provider MUST be refused, and FromEnv MUST read every setting | `› TestNew_RefusesAnUnknownProvider`, `› TestFromEnv` |
| E41.6 | `RequireCaptcha` MUST pass with a nil verifier or a solved token, and otherwise report false having answered the canonical envelope (E3): 403 `PERMISSION_DENIED` with detail code `CAPTCHA_REQUIRED` (no token) or `CAPTCHA_INVALID` (rejected), 503 `UNAVAILABLE` with detail code `CAPTCHA_UNAVAILABLE` (provider unreachable); the message is the catalog sentence in the request's language (harvested by `Vocabulary`), and the cause is reported by code — a refusal on the non-exception channel, an unreachable provider on the exception channel | `restgw/captcha_test.go › TestRequireCaptcha`, `› TestVocabulary_CarriesTheCaptchaSentences` |
| E41.8 | The address `RequireCaptcha` sends the provider (`remoteip`, E41.2) MUST be the client `ClientAddrMiddleware` resolved behind the trusted proxies (E5.8, E26.23), never the proxy's own nor an untrusted peer's `X-Forwarded-For` | `restgw/captcha_test.go › TestRequireCaptcha_SendsTheResolvedClientAddress` |
| E41.7 | The default CORS allowlist MUST include `W17-Captcha-Token` | `› TestCORSDefaultsAllowTheCaptchaHeader` |

**Deliberate limits.**
- Fails closed: an unreachable provider refuses the call.
- One provider; the siteverify shape is the one hCaptcha and reCAPTCHA share.

---

## E42. Raw responses

**Code.** `go/lib/restgw/rawresponse.go` — `WriteRawResponse`, `RawResponse`.

**Purpose.** Answers an endpoint declared `raw_response` with the handler's bytes as the HTTP body
instead of a JSON document — a file a link opens.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E42.1 | The body MUST go out verbatim with its Content-Type (`application/octet-stream` when empty), Content-Length, `nosniff`, a strong ETag (sha256) and Cache-Control (`private, no-cache` when empty) | `TestWriteRawResponse_TheBodyIsTheFile`, `TestWriteRawResponse_CacheControlOverride` |
| E42.2 | `If-None-Match` naming the ETag MUST answer 304 with no body; a changed body MUST not | `TestWriteRawResponse_IfNoneMatchIs304` |
| E42.3 | `Range` MUST answer 206 and `HEAD` MUST send no body | `TestWriteRawResponse_RangeAndHead` |
| E42.4 | The file name MUST be reduced to its last path segment and stripped of control characters; a non-ASCII name MUST use RFC 2231 `filename*` | `TestWriteRawResponse_FilenameIsSanitised` |
| E42.5 | A method other than GET / HEAD MUST answer 200 with the whole body whatever its `If-None-Match` / `Range` — the handler already ran | `TestWriteRawResponse_NonGetAlwaysSendsTheWholeBody` |
| E42.6 | A scriptable type (HTML, XHTML, SVG, XML and any `+xml` type, in any letter case) MUST carry exactly `Content-Security-Policy: sandbox; default-src 'none'`, and another type none; a file name MUST lose format characters (bidi overrides) and C1 controls | `TestWriteRawResponse_ScriptableTypesAreSandboxed`, `TestWriteRawResponse_FilenameDropsFormatCharacters` |

**Deliberate limits.**
- The body is held in memory; the ETag saves the transfer, not the handler's render.

---

## E43. OAuth 2.1 authorization-server wire

**Code.** `go/lib/oauthas/oauthas.go` — `Mount`, `Config`, `Backend`, `Error`, `DPoPFunc`, `ErrDPoPUseNonce`, `ErrDPoPUnavailable`, `ErrDPoPSlowDown`; `endpoints.go` — authorize, token, register, revoke; `backendmd.go` — `BackendContext`; `page.go`, `codepage.go` — `CodePath`, `CodeRedirectURI`.

**Purpose.** The HTTP protocol of an OAuth 2.1 authorization server that MCP clients and native apps
speak — RFC 8414 metadata, the authorization endpoint (PKCE, RFC 8707 resources, RFC 9207 `iss`),
the token endpoint (with RFC 9449 DPoP), RFC 7591 registration, RFC 7009 revocation — turned into
calls of a `Backend`, plus the two pages it shows a person (an error page and the sign-in code page).
It holds no state and decides nothing about clients, codes or tokens: the backend does. What it owns
is which refusal goes where, the request-shape refusals, the per-address limits and the pages.

**Configuration** (`Config`).

| Setting | Default | Invalid or edge values |
|---|---|---|
| `Issuer` | — | Absolute, no query, fragment, trailing slash or path; https (http only on a loopback host). Anything else → `Mount` error |
| `ConsentURL` | — | Absolute https URL (loopback excepted); `request=<id>` is added. Anything else → `Mount` error |
| `TrustedProxies` | none | Believed for the client address (limits, the backend's records), as E26 |
| `DPoP` | nil | nil: a token request carrying a proof is refused `invalid_dpop_proof`, and the metadata advertises no DPoP algorithms |
| `RegisterPerHour` | 20 per address (burst 5) | negative = no cap |
| `AuthorizePerMinute` | 30 per address (burst 10) | negative = no cap |
| `TokenPerMinute` | 60 per address (burst 20), shared by token and revocation | negative = no cap |
| Request body | 64 KiB | Cut at the cap |

**Shares.** E26 (`ratelimit.New`, `HTTPClientAddr`); E35 through the gateway's `DPoPFunc` adapter
(this package imports no DPoP implementation); the backend's own rules (the auth plugin's
`oauth_server` feature: client and redirect matching, PKCE, single-use codes, audience).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E43.1 | `Mount` MUST refuse an issuer or consent URL that would serve a broken flow, and accept a loopback http development pair | `TestMount_RefusesABrokenConfiguration` |
| E43.2 | The metadata MUST name the issuer and every endpoint under it, `S256` as the only PKCE method, the registration endpoint only while the backend allows dynamic registration (registration then answers 404), and DPoP algorithms only with a verifier | `TestMetadata`, `TestToken_DPoP` |
| E43.3 | A valid authorization request MUST be handed to the backend with the issuer and every `resource`, and the browser sent to the consent page with the pending request's id | `TestAuthorize_GoesToTheConsentPage` |
| E43.4 | An authorization error the backend marks `NoRedirect` (the client or the redirect failed to check), a backend failure that is not an `*Error`, a repeated single-valued parameter and a per-address refusal MUST be shown on the error page, never redirected; only a redirectable `*Error` goes to the redirect URI, with `state` and `iss`. A backend failure's text MUST NOT reach the page | `TestAuthorize_Errors`, `TestAuthorize_RateLimited` |
| E43.5 | A single-valued parameter repeated (RFC 6749 §3.1, §3.2) MUST be refused `invalid_request` before the backend is asked, on the authorization and the token endpoint | `TestAuthorize_Errors`, `TestToken_RepeatedParameterIsRefused`, `TestPagesCarryTheirOwnNonce` |
| E43.6 | The token endpoint MUST take a form-encoded POST body only: parameters in the query, a JSON body or a GET are `invalid_request`; no `client_id` is 401 `invalid_client`; a backend `*Error` is 400 with its code, any other failure 503 `temporarily_unavailable` with no backend text; responses are `no-store` | `TestToken` |
| E43.7 | The token endpoint's per-address budget MUST keep a failed attempt charged and give a success its token back; past it the answer is 429 `slow_down` with `Retry-After` | `TestToken_FailuresStayChargedSuccessesDoNot` |
| E43.8 | A token request with a DPoP proof MUST be verified and the proof key's thumbprint handed to the backend, with the verifier's nonce in `DPoP-Nonce`; a nonce demand is `use_dpop_nonce`; `ErrDPoPSlowDown` is the endpoint's rate limit (429 `slow_down`), never a refused proof; without a verifier a proof is refused | `TestToken_DPoP` |
| E43.9 | Registration MUST take public clients only (`token_endpoint_auth_method` `none`), fill the default grant and response types, and be capped per address | `TestRegister`, `TestRegister_RateLimited` |
| E43.10 | Revocation MUST hand the token to the backend and refuse a request without one | `TestRevoke` |
| E43.11 | The JSON endpoints MUST answer a CORS preflight with `Access-Control-Allow-Origin: *` and allow the `DPoP` header (no credential travels by cookie, so the wildcard grants nothing) | `TestCORSPreflight` |
| E43.12 | Every page shown to a person MUST escape every value it displays, carry a fresh per-response CSP nonce (`default-src 'none'`, `base-uri`, `form-action` and `frame-ancestors` `'none'`), allow a script only on the code page, and send `X-Frame-Options: DENY`, `nosniff`, `Referrer-Policy: no-referrer` and `Cache-Control: no-store` | `TestCodePage`, `TestPagesCarryTheirOwnNonce` |
| E43.13 | The code page MUST show `code#state` only for a response with both, refuse a response whose `iss` names another server (without showing its code), and show a declined sign-in as declined | `TestCodePage` |
| E43.14 | A backend call's outgoing metadata (`BackendContext`, built once through `go/lib/reqmd`) MUST carry exactly the caller's address (`x-forwarded-for`), user agent (`x-forwarded-user-agent`) and verified proof key (`x-w17-dpop-jkt`), each only when set — the wire the generated adapter wrote by hand — and no key from the request's headers (`x-w17-*`, `w17-label-*`, `traceparent`); outside the API chain it writes no call-scoped key and never the caller's context | `TestBackendContext_WireIdentity`, `TestBackendContext_EmptyValues`, `TestBackendContext_NoCallScopedKeysOutsideTheChain`, `TestBackendContext_UnderTheLibrary` |

**Deliberate limits.**
- A redirectable error is sent to the request's `redirect_uri` as the backend answered it: the
  backend must answer one only after matching the redirect against the client's registration
  (`NoRedirect` otherwise); this package does not check the redirect's shape itself.
- The code page and the error page show text from their query, escaped, on the issuer's origin; an
  `iss` is checked only when present.
- The metadata and registration ask the backend's `Settings` before any limit; revocation shares the
  token budget.

---

## E44. Egress client runtime

**Code.** `go/lib/egress/server.go` — `Register`, `RegisterFromEnv`, `RegisterUnconfigured`, `WithTransport`, `WithTLSConfig`, `WithEnvironment`; `check.go` / `checkcmd.go` — `RegisterCheck`, `DispatchCheck` (a client's check, `mail/check.go` for a mail client); `call.go` — the call policy; `dsn.go` — `ParseDSN`, `DSN`; `oauth2.go` — the client-credentials token cache; `calltime.go` — `ClientCredentials` and the other per-call credentials; `tlscert.go` — `ParseClientCertificate`, `ParseClientCertificatePEM`, the clients per certificate; `hooks.go` — `BeforeRequest`, `AfterResponse`; `errors.go` — the `Reason*` codes. The wire codec is E34.

**Purpose.** Serves a generated egress client's gRPC service in-process: each call is an HTTP
request to a third-party API built from the client proto's options, sent with one call policy
(retries, timeouts, a response cap), and its outcome a gRPC status describing the caller's situation.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| DSN (`RegisterFromEnv`: the named variable) | — | Base URL plus `auth=` (`none`, `bearer`, `basic`, `api_key` in a header or the query, `oauth2_cc` with `token_url`, `client_id`, `client_secret`, optional `scope`, `audience`, `client_auth=basic|body` and `token_param.<name>`, `aws_sigv4` with `region`, `service` and either `access_key_id` + `secret_access_key` (optional `session_token`) or neither, for the default AWS credential chain) and its parameters, `timeout`, `max_attempts`, `deadline`, `max_parallel`, `load_service`, `proxy`, fixed request headers (`header.<Name>=<value>`, sent on every call and on the `oauth2_cc` token request; a header the call itself sends wins; `User-Agent` otherwise Go's `Go-http-client/1.1`), and a TLS client certificate (`tls_p12` + `tls_p12_password`, `tls_cert` + `tls_key`, or `tls_cert=per_call`). An unknown parameter, a `header.` naming a header the runtime writes (`Accept`, `Authorization`, `Content-Type`, `Host`, the hop-by-hop ones, the API key's) or carrying a control character, one foreign to the auth scheme, a missing credential, `max_attempts=0`, a `deadline` that is not a positive duration, a negative or non-integer `max_parallel` or a timeout that cannot fit the total → error naming the variable, never the value. Unset → every call `FAILED_PRECONDITION` naming the variable |
| Attempt timeout | 10 s (`DefaultTimeout`) | DSN `timeout` |
| Attempts | 3 (`DefaultMaxAttempts`) | DSN `max_attempts` |
| Concurrent attempts per destination host | adaptive limit, ceiling 64 (`DefaultMaxParallel`) | DSN `max_parallel` (`0` = no limit). Each attempt waits for a slot (the call's deadline bounds the wait); a transport failure or 429/502/503/504 lowers the limit, a 4xx does not. DSN `load_service=<name>`: that service's reported pressure holds the limit too (`adaptive.Config.Target`) |
| Total per call | 30 s (`TotalTimeout`) | DSN `deadline` (a positive Go duration, no upper bound): every attempt and back-off included; the caller's own deadline still applies when shorter; `timeout` must stay below it |
| Back-off | 200 ms doubling, capped at 5 s; `Retry-After` honoured within the cap | Fixed |
| Response body | 10 MiB (`MaxResponseBytes`) | Fixed; enforced while reading |
| Proxy | the DSN's, else none | The environment's `HTTP_PROXY` is not read |
| `oauth2_cc` token | renewed 1 min before expiry (at most half its lifetime); `expires_in` absent → 10 min | Up to 4096 credentials cached per client (expired, then least recently used, evicted) |

**Shares.** E34 (the codec); `observx` (one client span per call, a span event per retry); the
in-process connection it is registered on (no gRPC retry policy there).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E44.1 | A call MUST be retried only when a retry cannot double it — GET, HEAD, PUT, DELETE, OPTIONS, or a POST/PATCH with an idempotency header — and only on 429, 502, 503, 504 or a transport error; a POST or PATCH without one is sent once | `TestCall_IdempotentPostRetriesWithOneKey`, `TestCall_PostWithoutIdempotencyIsSentOnce`, `TestCall_ErrorMapping`, `TestCall_HooksRunPerAttempt` |
| E44.2 | With an idempotency header, one key MUST be generated per call (unless the caller set one) and every attempt MUST carry the same key | `TestCall_IdempotentPostRetriesWithOneKey` |
| E44.3 | A redirect MUST NOT be followed: the 3xx is the call's outcome after exactly one request, so the credential never reaches the host a redirect names | `TestCall_RedirectIsNotFollowed` |
| E44.4 | An upstream status MUST map to the caller's code (400/422 → `INVALID_ARGUMENT`, 404 → `NOT_FOUND`, 409 → `ABORTED`, 401/403 → `INTERNAL` — the credential is ours —, 429/5xx → `UNAVAILABLE`) with an `ErrorInfo` carrying the upstream status, the attempt count and the error body truncated; a transport failure → `UNAVAILABLE` `UPSTREAM_TRANSPORT` | `TestCall_ErrorMapping`, `TestCall_NotFoundFailsFast`, `TestCall_TransportErrorIsRetriedThenUnavailable` |
| E44.5 | The DSN and its credential MUST NOT appear in an error, a span or a retry event — an `api_key` in the query included | `TestCall_TransportErrorDoesNotCarryTheQueryKey`, `TestCall_ErrorMapping`, `TestRegisterFromEnv`, `TestParseDSN` |
| E44.6 | A response over the cap MUST end the call `UPSTREAM_BODY_TOO_LARGE`; a success body that does not decode `UPSTREAM_UNDECODABLE`; neither is retried. A method that declares no response body is E44.10 | `TestCall_BodyCapAndUndecodable` |
| E44.7 | A call whose deadline ends during a back-off MUST end `DEADLINE_EXCEEDED` with the failure it was waiting on, not the last attempt's code | `TestCall_DeadlineDuringBackoff` |
| E44.8 | A path value MUST be one segment: `.` and `..` are refused before any request | `TestCall_DotSegmentIsRefused`, `TestCall_PathParameters` |
| E44.9 | Request hooks MUST run on every attempt, for their own method only | `TestCall_HooksRunPerAttempt` |
| E44.10 | A method returning `google.protobuf.Empty` (the operation declares no response body) MUST succeed on a 2xx whatever the body — text, HTML, JSON or over the cap — without decoding it, and MUST NOT retry it | `TestCall_EmptyResultIgnoresTheBody` |
| E44.11 | With `auth=oauth2_cc`, one token MUST be held per credential (the DSN's, or each per-call `ClientCredentials`, keyed by a hash, never the secret), fetched once for concurrent calls, renewed ahead of expiry; a 401 from the upstream MUST drop it and repeat the call once with a new token (any method: the request was refused before it was processed) | `TestOAuth2CC_TheTokenIsFetchedOnceAndRenewedAheadOfExpiry`, `TestOAuth2CC_PerCallTokensAreKeptPerCredentialAndFetchedOnce`, `TestOAuth2CC_A401RenewsTheTokenOnce` |
| E44.12 | The token endpoint refusing the credentials MUST end the call `TOKEN_REFUSED` (`INVALID_ARGUMENT` for a per-call credential, `INTERNAL` for the DSN's) with its `error`, never the secret; an endpoint failing (5xx, 429, transport) MUST be retried like a transport failure, for any method; a 2xx without a bearer `access_token` MUST end `TOKEN_UNDECODABLE` | `TestOAuth2CC_TokenEndpointFailures`, `TestParseDSN_OAuth2CC` |
| E44.13 | A client's check (`RegisterCheck`, `w17.egresscheck.EgressCheck`) MUST answer FAILED only for the configuration — a DSN that does not parse or match the client, a name that does not resolve (NXDOMAIN), a certificate that does not verify, a 401/403 to the credential — and UNAVAILABLE for what may be the vendor's (a timeout, a refused connection, a resolver that does not answer, 429, 5xx); an empty DSN is UNCONFIGURED, nothing contacted. The reason names the client and the environment, never a secret value | `TestCheckDefaultOK`, `TestCheckCredentialRefused`, `TestCheckVendorErrorIsUnavailable`, `TestCheckDNSFailure`, `TestCheckTLSFailure`, `TestCheckTimeout`, `TestCheckConfiguration` |
| E44.14 | The default check MUST send at most one request (a `HEAD` of the base URL, `GET` when it is not allowed) and only with a credential in the DSN; `connect` and `config` MUST send none; a per-call destination MUST be checked by its configuration alone; `operation` MUST call the named method with an empty request through the call policy | `TestCheckHeadNotAllowedFallsBackToGet`, `TestCheckConnectModeSendsNothing`, `TestCheckPerCallDestinationIsConfigurationOnly`, `TestCheckOperation` |
| E44.15 | A mail client's check MUST send no message: SMTP stops after AUTH (no `MAIL FROM`); an API provider is asked for its account only | `TestCheckSMTPLogsInWithoutSending`, `TestCheckAPIAccount` |
| E44.16 | `check-clients` (`DispatchCheck`) MUST exit 0 when every client is OK or UNCONFIGURED, 1 when one FAILED or the check could not run, 3 when none failed and one was UNAVAILABLE | `TestDispatchCheck` |
| E44.17 | A status in the operation's `accept_status` MUST answer success: the response's `EGRESS_IN_HEADER` fields MUST hold that header (a repeated string field every value) and its `EGRESS_IN_STATUS` field the status, the body of a non-2xx MUST NOT be decoded, and the redirect MUST NOT be followed; a 2xx MUST fill the same fields beside its decoded body, and a body key MUST NOT reach a header or status field; a 3xx not listed MUST stay an error | `TestResponseMeta` |
| E44.18 | A TLS client certificate MUST be presented in the handshake: the DSN's (`tls_p12` + `tls_p12_password`, or `tls_cert` + `tls_key` in PEM) on every call, the token request included, or the one the call brings (`tls_cert=per_call`, `ClientCertificate` / `WithClientCertificate`) over connections kept per certificate. A call without the certificate the DSN takes, or with one it does not take, MUST be refused before anything is sent. The upstream refusing the certificate MUST end the call `CLIENT_CERT_REJECTED` (`INVALID_ARGUMENT` for a per-call one, `INTERNAL` for the DSN's), not retried. The certificate's key MUST NOT appear in an error, a span or `%v` | `TestClientCertificate_InTheDSN`, `TestClientCertificate_PerCall`, `TestClientCertificate_NotTakenIsRefused`, `TestDSN_ClientCertificateParameters` |
| E44.19 | With `auth=aws_sigv4`, every attempt MUST be signed with AWS Signature Version 4 for the DSN's `region` and `service`, last (after fixed headers and request hooks), over the request as sent, body hash included; a key the client cannot resolve MUST end the call `INTERNAL` `CLIENT_UNCONFIGURED` with no request sent. The key never comes with the call (`per_call` is a DSN error) and a fixed `header.X-Amz-*` is refused. The default check MUST send no request (an AWS endpoint refuses one for no action whatever the signature) and pass when the key resolves | `TestSigV4_EveryAttemptIsSignedOverWhatIsSent`, `TestSigV4_NoCredentialsEndsTheCallUnconfiguredUnsent`, `TestSigV4_DSN`, `TestCheckSigV4ResolvesTheKeyAndSendsNothing` |
| E44.20 | A call whose `response_encoding` is `EGRESS_ENCODING_XML` MUST ask for `application/xml, text/xml` and decode the document's root element (no SOAP envelope) into the response message by each field's XML identity — local name, attribute, text — as a SOAP response element is; a root other than the call's `response_element` and a body that is not XML MUST end `UPSTREAM_UNDECODABLE`; the response's `EGRESS_IN_HEADER` fields MUST still come from the headers, never from a like-named element; a plain-XML request body is refused | `TestUnmarshalXML_ECBDaily`, `TestUnmarshalXML_Refusals`, `TestCall_PlainXMLResponse` |
| E44.21 | The DSN's `deadline` MUST bound the whole call, every attempt and back-off included (default 30 s); an attempt timeout MUST stay below it | `TestParseDSN_Deadline`, `TestCall_DeadlineFromTheDSN` |

**Deliberate limits.**
- A call is not part of a storage transaction: a rollback does not undo what an upstream did.
- An `UNAVAILABLE` a business handler passes on to its own caller over a real hop is subject to that
  hop's retry policy (S18), which does not know whether the upstream already acted.

---

## E45. Security response headers

**Code.** `go/lib/secheaders/secheaders.go` — `Middleware`, `Defaults`, `ForAPIBody`.

**Purpose.** Every listener a generated binary publishes (the REST gateway with its API, `/healthz`
and the OAuth server; the admin; the MCP endpoint) sends the browser-facing security headers itself,
because not every deployment target has an edge that adds them.

**Configuration.** None. `Defaults`:

| Header | Value |
|---|---|
| `Strict-Transport-Security` | `max-age=31536000; includeSubDomains` (no `preload`; ignored by browsers over http) |
| `X-Content-Type-Options` | `nosniff` |
| `Content-Security-Policy` | `frame-ancestors 'none'` (framing only; a page's script policy is its handler's) |
| `X-Frame-Options` | `DENY` — not on a JSON or protobuf API body (below) |
| `Referrer-Policy` | `strict-origin-when-cross-origin` |

A JSON or protobuf API body is never rendered as a page, so framing it is no attack: the REST
gateway's writers (`lib/restgw`: an answer, an error envelope, a refusal, the router's 404, the
ticket issuer) call `ForAPIBody` as they set the `Content-Type`, which removes `X-Frame-Options`;
`frame-ancestors 'none'` stays. Everything that is or may be a page keeps both — HTML, the OAuth
server's pages, a frontend and SSR, a redirect, a file, a plain-text early return.

**Shares.** Mounted outermost by the generated `main.go` (Request path above), so it covers every
early return of the chain inside it: a CORS preflight, a 404, a recovered panic, `/healthz`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E45.1 | Every response MUST carry each default exactly once, an early return (a bare 404) included | `TestMiddleware_SetsEveryDefault` |
| E45.2 | A header the handler sets itself MUST replace the default (a stricter `Referrer-Policy`, a page's own `Content-Security-Policy`), and the other defaults MUST stay | `TestMiddleware_HandlerValueWins` |
| E45.3 | `ForAPIBody` MUST remove `X-Frame-Options` and nothing else; a response that does not call it keeps it | `TestForAPIBody_DropsOnlyFrameOptions` |
| E45.4 | A JSON or protobuf API body written by `lib/restgw` (answer, error envelope, refusal, 404) MUST carry no `X-Frame-Options` and every other default, `frame-ancestors 'none'` included; HTML, a redirect and a plain-text body MUST keep `X-Frame-Options: DENY` | `TestAPIBody_HasNoFrameOptions_HTMLKeepsThem` |

**Deliberate limits.**
- The defaults are fixed; a handler overrides one per response, nothing configures them per listener.
- Mounting it outermost is the generated `main.go`'s; a listener built by hand without it sends none.

---

## E46. Static frontend serving

**Code.** `go/lib/frontendserve/frontendserve.go` — `New`, `FromEnv`, `Config`, `HostOnlyHSTS`,
`Immutable`, `ContentType`, `PlaceholderMarker`, `PageRenderer`, `WriteCompressed`.

**Purpose.** A gateway serves a static frontend's built bundle (a Vite app) on the frontend's own
hosts, from its own process, so the page and its API share one origin: no CORS, no second
container, no proxy between them. The generated REST `serve.go` mounts it around its whole listener
when a frontend names the gateway's surface as its API.

**Configuration.**

| Setting | Default | Effect |
|---|---|---|
| `<PREFIX>_FRONTEND_HOSTS` | none | the hosts the bundle is served on, comma-separated; a host without a port matches it on any port, a host with one (`localhost:5173`) that port only; empty serves it on no host (logged at boot, naming the variable to set) |
| `<PREFIX>_FRONTEND_DIR` | none | a directory served instead of the embedded bundle (the local loop); refused at boot when it cannot be opened |
| `<PREFIX>_FRONTEND_HSTS_SUBDOMAINS` | `false` | `true` keeps `includeSubDomains` in the frontend hosts' `Strict-Transport-Security`; anything but `true`, `false`, `1`, `0` or empty is refused at boot |
| `<PREFIX>_FRONTEND_FRAME_ANCESTORS` | none (`'none'`) | the CSP `frame-ancestors` source list of the app's responses: `'self'` (and `X-Frame-Options: SAMEORIGIN`), or origins (and no `X-Frame-Options`, which cannot list them); a `;`, a `,` or a control character is refused at boot |
| `<PREFIX>_FRONTEND_CSP` | none | a `Content-Security-Policy` for the app's responses, before their `frame-ancestors`; one naming `frame-ancestors` itself, holding a `,` (a second policy, whose `frame-ancestors` would win) or a control character is refused at boot |
| `<PREFIX>_FRONTEND_HSTS_HOSTS` | none | (`HostOnlyHSTS`) the hosts of the node frontends whose API this gateway is, comma-separated like `<PREFIX>_FRONTEND_HOSTS`: every response whose `Host` or first `X-Forwarded-Host` is one of them carries the host-only HSTS; a host it cannot match by is refused at boot |

A host with a scheme, a path, a user or no name is refused by `New`, and so is a `WellKnown` path
outside `/.well-known/`.

**Shares.** Mounted inside `secheaders.Middleware` and around the gateway's router, so every answer
it writes carries the security headers. It hands `/api`, `/api/*`, `/healthz` and the
`/.well-known/` paths the gateway answers (`Config.WellKnown`; none today — kept for a gateway-owned
`/.well-known/` route) to the router on every host, which keeps each API route and the gateway's own 404 for an unknown `/api`
path. The app's paths go through `Config.Wrap` (the gateway's observability and panic recovery);
the gateway's paths are not wrapped twice.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E46.1 | A request for a host that is not one of the frontend's MUST reach the gateway untouched, whatever its path | `TestOtherHostIsTheGateways` |
| E46.2 | `/api`, every path under `/api/`, `/healthz` and each `WellKnown` path (and what is under it) MUST reach the gateway on the frontend's hosts too, with any method; a path that only begins with the letters (`/apiary`) is the app's | `TestGatewayPathsAreNeverShadowed` |
| E46.3 | A host without a port MUST match on any port, case and a trailing dot aside; a host with a port MUST match that port only | `TestHostMatching` |
| E46.4 | `/` and a directory MUST answer its `index.html` | `TestRootIsIndexHTML`, `TestDirectoryIndex` |
| E46.5 | A path that names no file MUST answer `index.html` with 200 when its last segment has no extension or the request accepts HTML; otherwise 404 (a missing script is never HTML) | `TestDeepLinkFallsBackToIndex`, `TestMissingAssetIsNotFound` |
| E46.6 | Only GET and HEAD MUST be answered on the app's paths; every other method MUST get 405 with `Allow: GET, HEAD` | `TestOnlyGetAndHead` |
| E46.7 | A file MUST be sent `public, max-age=31536000, immutable` when the bundle's Vite manifest (`.vite/manifest.json`) lists it as built (an entry's `file`, `css`, `assets`) and its name ends in a `-`/`.` token of 8 base64url characters that are neither all lower-case letters nor all digits, and is not its entry's source's own name (`widget.js` from `entryFileNames: '[name].js'` is not) or, with no manifest, when it is directly under the top-level `assets/` and its name ends in a token of exactly 8 base64url characters with a digit and a capital (`Immutable`); every other file, `index.html` and the fallback included, `no-cache` | `TestHashedAssetIsImmutable`, `TestUnhashedFileIsRevalidated`, `TestImmutable`, `TestImmutableByTheManifest` |
| E46.8 | No path MUST reach a file outside the bundle, by `..` or (from a directory) by a symbolic link; a hidden file or directory (`.env`, `.vite/`) MUST NOT be served, except the top-level `.well-known/` (whose own hidden files stay hidden) | `TestNoTraversalAndNoHiddenFiles`, `TestDirModeStaysInsideAndSeesChanges`, `TestWellKnownIsTheAppsButTheGatewaysOwn` |
| E46.9 | With `<PREFIX>_FRONTEND_DIR` set the directory MUST be served instead of the embedded bundle, a changed file on the next request | `TestDirModeStaysInsideAndSeesChanges` |
| E46.10 | An embedded file MUST carry a strong ETag of its content and answer a matching `If-None-Match` with 304; a file on disk a weak one of its size and time | `TestEmbeddedIsRootedAndRevalidates`, `TestDirModeStaysInsideAndSeesChanges` |
| E46.11 | The boot log MUST say when no host is configured, naming `<PREFIX>_FRONTEND_HOSTS` and `<PREFIX>_FRONTEND_DIR`, and when the embedded bundle is codegen's placeholder | `TestEmbeddedPlaceholderAndNoHostsAreSaid` |
| E46.12 | A file's `Content-Type` MUST come from its name (`apple-app-site-association` is `application/json`), then the extension (a fixed table, then the system's), `application/octet-stream` when none knows it | `TestContentType` |
| E46.13 | A host the handler cannot match by, a missing handler or missing files MUST be refused at construction | `TestNewRefusesWhatItCannotMatch`, `TestDirModeRefusesAMissingDirectory` |
| E46.14 | A `/.well-known/` path the gateway does not answer MUST be the bundle's file, and a 404 when the bundle has none (never `index.html`) | `TestWellKnownIsTheAppsButTheGatewaysOwn` |
| E46.15 | Every response for a frontend host, the API's included, MUST carry `Strict-Transport-Security: max-age=31536000` without `includeSubDomains`, unless `<PREFIX>_FRONTEND_HSTS_SUBDOMAINS` is `true`; another host keeps the gateway's | `TestHSTSOnTheFrontendsHosts` |
| E46.16 | The app's responses MUST keep `frame-ancestors 'none'` and `X-Frame-Options: DENY` unless `<PREFIX>_FRONTEND_FRAME_ANCESTORS` or `<PREFIX>_FRONTEND_CSP` says otherwise; the API on the same host MUST keep the gateway's | `TestFramingAndCSPAreConfigurable` |
| E46.17 | A text file (script, style, HTML, JSON, SVG, wasm) MUST be sent as the build's precompressed variant (`.br`, then `.gz`) when the request accepts its coding, else gzipped when it is 1 KiB or more and the request accepts gzip; each representation MUST have its own ETag and `Vary: Accept-Encoding`, and a full (200) one its `Content-Length`, on HEAD too; an image, a font or a small file goes as it is | `TestCompression` |
| E46.18 | The app's requests MUST pass `Config.Wrap`; the gateway's paths MUST NOT | `TestWrapCoversTheAppOnly` |
| E46.19 | `HostOnlyHSTS`: every response whose `Host`, or first `X-Forwarded-Host`, is one of `<PREFIX>_FRONTEND_HSTS_HOSTS` MUST carry `Strict-Transport-Security: max-age=31536000`, replacing the gateway's; another host keeps the gateway's; unset, the handler MUST be the gateway's own | `TestHostOnlyHSTS` |
| E46.20 | Without `Options.Pages` a page response MUST be what it was before server rendering existed, headers and body, with no `Vary: User-Agent` | `TestWithoutPagesNothingChanges` |
| E46.21 | With `Options.Pages` (E48) every page request — GET or HEAD of `/`, `index.html` or a path the SPA fallback answers — and only those MUST be offered to the renderer with the shell; every page response MUST carry `Vary: User-Agent`; one the renderer declines MUST otherwise be the page without `Pages` | `TestPagesForBotsShellForPeople`, `TestOnlyPagePathsAreOffered` |
| E46.22 | A path under `Options.Hidden` (the server bundle) MUST NOT be served, whoever asks; a hidden path outside the bundle MUST be refused at construction | `TestHiddenIsNeverServed` |
| E46.23 | `WriteCompressed` MUST write a complete response with its status, gzipped when it is 1 KiB or more and the request accepts gzip, with `Vary: Accept-Encoding` and its `Content-Length`, and no body on HEAD | `TestWriteCompressed` |

**Deliberate limits.**
- Without a Vite manifest the hash is guessed from the name, towards `no-cache`: about a quarter of
  Vite's hashes (no digit or no capital in them) are revalidated rather than cached for a year, and
  a bundler with another shape (webpack's hex `[contenthash]`, a nested `assets/` tree) is not
  recognised. `build.manifest: true` narrows it to what the build wrote, in any directory, and
  takes any 8-character token that is not a word or a date: a listed name the build did not hash
  (`[name].js`, an `assetFileNames` without `[hash]`) stays `no-cache`, unless its own name ends in
  such a token. A manifest lists what Vite emitted, not what it hashed: the name is still read.
- On-the-fly compression is gzip only; brotli is served when the build wrote `.br` files
  (`vite-plugin-compression` and the like). A file on disk is gzipped on every request (the local
  loop), an embedded one once.
- The handler sets no script policy of its own: the app supplies one (`<PREFIX>_FRONTEND_CSP`, or a
  `<meta http-equiv="Content-Security-Policy">` in its `index.html`).
- A gateway serves one static frontend; two frontends on one gateway are refused by codegen.

---

## E47. Environment basic auth

**Code.** `go/lib/envgate/envgate.go` — `MiddlewareScope`, `FromEnvScope`, `Middleware`, `FromEnv`,
`Config` (`Wrap`, `UnaryServerInterceptor`, `StreamServerInterceptor`), `Header`, `GRPCMetadata`,
`CookieName`, `LimitTransport`; `go/tooling/e2e/runner/gate.go` — `BasicAuthEnv`.

**Purpose.** A test or staging environment is closed behind HTTP basic auth before launch, so it is
not open to the internet. Every listener a generated binary publishes wraps it just inside the
security headers — the REST gateway (with its SSE and WebSocket streams and its static frontend),
the admin, the MCP endpoint — and the public rpc surface checks it in its gRPC interceptors, so the
gate holds on every target, an AWS ALB included. infra.yaml's `basic_auth` on an environment sets
it; the swarm edge closes the environment's routed workloads (node frontends, static websites) with
the same credentials.

**Configuration.**

| Setting | Default | Effect |
|---|---|---|
| `W17_BASIC_AUTH_PASSWORD` | none | the password; empty leaves the listener open |
| `W17_BASIC_AUTH_USER` | `w17` | the user name |
| `W17_BASIC_AUTH_OPEN` | none | more open paths, comma-separated: an entry ending in `/` opens what is under it, any other the path and what is under it; on gRPC an entry matches the full method (`/pkg.Service/`) |
| `W17_BASIC_AUTH_REALM` | `w17` | the realm the browser's prompt names |
| `<PREFIX>_<SCOPE>_RATELIMIT_BASIC_AUTH_PER_MINUTE` / `_BURST` | the scope's (30 / 10) | failed attempts per client address; the scope is PUBLIC on the gateway and rpc surface, LOGIN on the admin; `<= 0` switches the gate's limit off |
| `W17_E2E_BASIC_AUTH` (runner) | none | `user:password` the e2e and stress runner send to the hosts it was pointed at |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E47.1 | Without a password every request MUST pass untouched | `TestOff_WithoutAPassword` |
| E47.2 | A request without the credentials MUST get 401 with `WWW-Authenticate: Basic realm=…`; `Authorization: Basic` with them MUST pass, MUST NOT reach the application, and MUST set an HttpOnly, Secure, SameSite=Lax cookie that passes later requests until the password changes | `TestBrowserSignsInOnceThenTheCookieCarries` |
| E47.3 | Past the gate by its cookie, another `Authorization` (a bearer token, a DPoP token, an account's own Basic) MUST reach the application untouched | `TestBrowserSignsInOnceThenTheCookieCarries`, `TestAnotherBasicIsTheApplications` |
| E47.4 | `W17-Basic-Auth` with the credentials (base64, with or without `Basic `) MUST pass without a cookie and MUST NOT reach the application | `TestAProgramUsesTheHeader` |
| E47.5 | `/healthz`, ACME challenges, a CORS preflight and the configured open paths MUST pass without credentials; a path that is not clean (`..`, any escaped character) MUST NOT open | `TestOpenPaths` |
| E47.6 | Whichever way a request passed (cookie, header, open path), `W17-Basic-Auth` and an `Authorization: Basic` carrying the gate's credentials MUST NOT reach the application | `TestTheGatesCredentialNeverReachesTheApplication` |
| E47.7 | With a limiter, a wrong credential MUST spend a token of the client address's bucket and a right one MUST NOT; out of tokens a request carrying credentials MUST get 429 before they are compared; no credential and a stale cookie MUST spend nothing | `TestFailedAttemptsAreLimitedPerAddress`, `TestFromEnvScope` |
| E47.8 | The comparison MUST hash both sides before a constant-time compare, so neither the user's nor the password's length shows | `TestComparisonIsExact` |
| E47.9 | On gRPC only the `w17-basic-auth` metadata MUST pass (never `authorization`), exactly one value, removed before the handler; the health service and open methods MUST pass without it | `TestGRPC` |
| E47.10 | `w17-basic-auth` MUST be a credential key: never forwarded to a backend, never in event metadata | `principal.IsCredentialHeader`, `TestMetadataFromContext_DropsCredentials`, `mdcontract` |
| E47.11 | The runner MUST send `W17_E2E_BASIC_AUTH` only to the hosts of its callers, never to another host | `TestGate_GoesOnlyToTheRunnersHosts` |

**Deliberate limits.**
- One user per environment. The gate keeps the internet out of a server before launch; accounts
  and roles are the application's.
- A program authenticates to the gate with `W17-Basic-Auth` (or `w17-basic-auth` on gRPC), never by
  a valid bearer or DPoP token alone: accepting the application's own tokens would open the
  environment to anyone who can sign up, and the gate would depend on the application's auth.
- The MCP listener limits failed attempts at the ratelimit defaults (it has no scope prefix).

---

## E48. Server-side rendering for bots

**Code.** `go/lib/ssr` — `New`, `Handler.ServePage`, `Config`, `Deps`, `Bridge`, `PageCache`,
`Stamps`, `OpenStore`, `Canonical`, `Routes`, `Bots`, `Compose`, `EntitiesOf`,
`UnaryClientInterceptor`, `Config.ApplyEnv`, `ColdStartError`, `IsolationError`;
`go/lib/ssr/ssrcore` (the engine contract, a leaf package lib/ssr re-exports);
`go/lib/ssr/procengine` — `New`, `Options`, `SizePool`, `EnvWorker`, `PID`, `ProtocolError`,
`ExitError`, `StartError`, `WeakIsolationError` (the gateway's engine: confined worker processes);
`go/lib/ssr/cmd/w17-ssr-worker` (the worker program a gateway embeds),
`go/lib/ssr/cmd/w17-ssrcheck` (the build check, below; `ssr.RenderOnce`) and `go/lib/ssr/worker` —
`Main`, `Arg`, `Run`; `go/lib/ssr/internal/sandbox` (the confinement), `go/lib/ssr/internal/wire`
(the protocol); `go/lib/ssr/moejs` — `New`, `Options` (the engine the worker runs, the only
importer of `github.com/MoeForge/moejs`); `go/lib/frontendserve` — `Options.Pages`, `Options.Hidden`,
`WriteCompressed`; `ts/ssr` (`@w17/ssr`: polyfills, `hostFetch`, the render contract, the
`w17Ssr()` Vite plugin), `ts/ssr-react` (`@w17/ssr-react`), `ts/ssr-vue` (`@w17/ssr-vue`) and
`ts/ssr-svelte` (`@w17/ssr-svelte`: Svelte renders once and synchronously, so its `createRender`
awaits the app's `props(ctx)` — the page's data, read through the client over `hostFetch` — then
renders the root with `svelte/server`, the `RenderContext` in the components' context under
`SSR_CONTEXT`, `<svelte:head>` after `ctx.head`, and a redirect the loader set answers without a
render); `ts/ssr-fixtures` (the fixture apps — React, Vue and Svelte — the engine's tests,
benchmark and build check render).

**Purpose.** A static single-page app serves an empty `index.html`, so crawlers that run no
JavaScript and every link-preview bot see no content and no `og:` tags. The gateway that serves the
frontend (E46) renders a page for those bots itself, with a JavaScript engine written in Go (no cgo)
that runs in a few confined worker processes of a small program the gateway carries embedded: no
Node at run time, no proxy, no network hop. The app's server bundle exports
`render(url) → {html, head, status, location}`; people keep getting the SPA.

**Pipeline.** `frontendserve` offers a page request (GET or HEAD of `/`, `index.html`, or a path
the SPA fallback answers) to `Handler.ServePage` with the shell:

1. The kill switch, or a User-Agent that is not a known bot → declined: the shell as without SSR.
2. The canonical path (below) is matched against the routes. A path with no unambiguous decoded
   form (an encoded `/`, a backslash, a control character) → declined. An excluded route → the
   shell with `<meta name="robots" content="noindex">` and `X-Robots-Tag: noindex`; a route not
   included → declined.
3. A bundle that did not load (it does not compile, or its top level fails in a new runtime) →
   declined, as for codegen's placeholder; reported at boot and again every 10 minutes
   (`BrokenReportEvery`) while bots ask, never per request. The bundle is not compiled yet (just
   after a start) → `503`, `Retry-After: 10`.
4. The page cache: a fresh entry is served.
5. A miss: one render per canonical URL in flight (the others join it); the request that starts a
   render is charged to the per-address miss limit (`503` when over it); a runtime from the pool,
   waiting until `render.timeout` (`503`, `PoolBusyError` reported), or, when none is idle, a cold
   start within `pool.spawn` (5 s, on its own: `render.timeout` starts after it; past it `503`,
   `ColdStartError` reported); the render within
   `render.timeout` (`503`, `RenderTimeoutError` reported). An API answer of 401 or 403 → the shell
   with noindex, not cached; 429 or 5xx, a JavaScript error, the heap cap, or a call the bridge
   refuses, or a panic in the render → `503`, `RenderFailedError` reported, not cached, the runtime
   discarded and its pool slot released. Every 503 carries `Retry-After: 30`.
6. The page is stored and served — unless the render itself chose a 5xx or 429 status (the app's
   error boundary): that page is served with `Cache-Control: no-store` and not stored.

A rendered page carries `Vary: User-Agent`, `Cache-Control: public, max-age=<what is left of the
ttl>`, the render's
status (a 404 passes through; a 301, 302, 303, 307 or 308 with its `Location`), and is gzipped
when the bot accepts it. A preview bot gets the shell with the render's head only
(`previews: head`, the default) or the whole page (`previews: full`); a crawler always the whole
page. The head goes at `<!--w17-ssr-head-->` (else before `</head>`); when the head has a `<title>`, the shell's own one is dropped wherever it is in the shell's head (a `<title>` of the body stays;
a tag inside a comment, a `<script>`, `<style>`, `<template>`, `<noscript>` or `<textarea>` is
text, not a tag: no `<title>`, `</head>` or mount `<div>` is looked for there, in the shell or the head)
and the body at `<!--w17-ssr-body-->` (else into
`<div id="root">` or `<div id="app">`, the `id` exactly `root` or `app`); both places are found
in the shell itself, never in the head just inserted. A shell with neither gets the shell, logged
once.

**The render is anonymous.** Its API calls go through `Bridge` to the gateway's own HTTP handler,
in memory, through the same middleware a browser's call passes. A call carries only `Accept`,
`Content-Type` and `Accept-Language`, from `192.0.2.1` (`BridgeAddr`), with the frontend's host.
Nothing of the bot's request reaches the render but its path and query: the render runs on a
context of its own, and the cache key is the canonical URL (the host in lower case without its
port, the canonical path, the query sorted, `utm_*`, `fbclid`, `gclid` and the other tracking
parameters dropped).

**The canonical path** is the one the app's router sees (`CanonicalPath`): each segment
percent-decoded, `.` and `..` resolved after decoding (`%2e%2e` is `..`, as a WHATWG URL parser
makes it), empty segments dropped, each segment re-escaped one way. Routes are matched against its
decoded segments, and the render's URL and the cache key are built from it: what is matched is what
is rendered, and `/%61ccount` and `/account` are one page. Exclude globs match without regard to
case (React Router and Vue Router match case-insensitively by default); include globs match
exactly.

**The page cache** is on the system alias of feature `SSR_PAGE_CACHE` (D19), resolved by feature
through `lib/storage/system` and handed to `OpenStore`: an OBJECT alias (a KV alias is refused for
now). There is no in-memory tier: every hit reads the store. Keys:

| Key | What |
|---|---|
| `<alias path>/<frontend>/<bundle12>/p/<sha[0:2]>/<sha>` | a page: a version byte and JSON (`rendered_at` = the render's start, status, location, html, head, the entity types read) |
| `<alias path>/<frontend>/inv/<group>/<Message>` | an entity type's invalidation stamp: 8 bytes of Unix nanoseconds |

`bundle12` is the first 12 hex digits of the server bundle's SHA-256, so a deploy misses the
previous bundle's pages (left for the store's lifecycle rule). A page is fresh while it is younger
than `cache.ttl` and its render started after the stamp of every entity type it read. The gateway's
backend interceptor (`UnaryClientInterceptor`) notes the types a render's calls return —
`(w17.returns_entities)`, else every message with a `(w17.entity_id)` field reachable from the
response, as the generated client's cache tags infer them — and `Stamps.Subscribe` moves a type's
stamp on each `w17.invalidate` (in memory at once, in the store for other replicas and restarts).

**Configuration.** Codegen bakes `Config` from `w17/infra.yaml`'s `frontend.ssr:` block; the
environment can change only these:

| Setting | Default | Effect |
|---|---|---|
| `<PREFIX>_SSR` | on | `off` turns rendering off for this process (the kill switch): bots get the shell, `Vary: User-Agent` stays; anything but `on`, `off`, `1`, `0`, `true`, `false` is refused at boot |
| `<PREFIX>_SSR_MISS_PER_MINUTE` | `30` | the renders one client address may start a minute; `0` is no limit; behind proxies, `<PREFIX>_RATELIMIT_TRUSTED_PROXIES` (E26) decides the address |
| `<PREFIX>_SSR_MISS_BURST` | `10` | the burst of that limit |
| `<PREFIX>_SSR_POOL_MIN` | `0` | runtimes kept warm (0 to `pool.max`); 0: no worker process while no bot asks |
| `<PREFIX>_SSR_POOL_MAX` | `4` | renders at once, which is the runtimes in all (1 to 256) |
| `<PREFIX>_SSR_PROCESSES` | `2` | the most worker processes the runtimes are divided among (1 to `pool.max`) |
| `<PREFIX>_SSR_POOL_IDLE` | `5m` | how long an unused runtime lives (a Go duration, positive, at most 168h); a worker process ends with its last runtime |
| `<PREFIX>_SSR_WORKER_THREADS` | `2` | a worker process's `GOMAXPROCS` (1 to 256) |
| the `SSR_PAGE_CACHE` alias's store | none | without one (or with its store left unset under `W17_ENV=dev`) pages go to a new `<tmp>/w17-ssr-<prefix>-<random>` (`os.MkdirTemp`, mode 0700), with a warning at boot: one replica's, a new empty one on each start, nothing evicted (a stale page is skipped on read) |

The environment wins over the baked config, which wins over the defaults; a value out of its
bounds (`pool.min` over `pool.max`, more processes than `pool.max`, an unreadable duration) refuses
the boot, naming the variable. `New` logs the effective pool once (`ssr: frontend <name>: pool …`).

`Config` defaults: routes `/**`, the maintained bot list, `previews: head`, pool 0..4 runtimes
(idle 5m, recycled after 500 renders, a cold start within 5s) in at most 2 worker processes of 2
threads each, `render.timeout` 2s, `render.heap` 128Mi (at least 16Mi), `cache.ttl` 24h. `New` hands `render.heap` and the default locale to an engine that takes them
(`EngineConfigurer`; `lib/ssr/moejs` and `lib/ssr/procengine` do), and the pool's shape to one
that is a `PoolSizer` (`lib/ssr/procengine`), so they win over the engine's own options. With
`pool.min` 0 the boot runs the bundle's top level once in a runtime it then closes, so a bundle
that does not start is known at boot. `Validate` refuses a bad glob, `pool.min` over `pool.max`,
`pool.max` under 1 or over 256, a process count outside 1..`pool.max`, a heap under 16Mi, a
negative duration, a frontend name that is not one path segment.

**The engine** (`lib/ssr/moejs`, in a worker): the bundle is compiled once per worker, a runtime runs its top
level (bounded by `SpawnTimeout`, 10s) and is reused between renders. A runtime has no network,
file system, `require` or `import()`; `fetch` and the event loop's timers are deleted before the
bundle runs, and the bundle's polyfills (`@w17/ssr`) install a virtual clock the render drives.
`__w17_host.fetch` returns a promise Go settles: calls run on goroutines, at most 8 at once, so
`Promise.all` is parallel; timers advance only when no call is in flight. At 80% of the render's
time its `AbortSignal` (`globalThis.__w17_render_signal`) is aborted — whether the render is
waiting on a call or only advancing timers; at its deadline the runtime is interrupted. A bundle whose first line carries `/*! w17-ssr: mutable-intrinsics */` (written by
`w17Ssr({ mutableIntrinsics: true })`, for the FormatJS Intl polyfills) gets moejs's per-runtime
mutable builtins. Date's zone is UTC.

**Isolation of the engine.** The URL and the API's data (user content) reach the engine, so a hole
in moejs or in its dependency moego (which carries amd64 and arm64 assembly, and both use `unsafe`)
must not become a hole in the gateway, which holds the environment's secrets, TLS keys, the session
sealing key and its backend credentials. The engine therefore never runs in the gateway's process.

*The worker program.* `lib/ssr/cmd/w17-ssr-worker` is a program of its own — `worker.Main`, the
engine, the sandbox and the protocol; the engine contract is in the leaf package `lib/ssr/ssrcore`,
so it links nothing of `lib/ssr` and no storage client (S3, Azure, Redis, NATS, gRPC) and runs no
application code or `init` (~14 MiB stripped). The gateway carries it embedded
(`procengine.Options.Worker`, built by codegen for the image's OS and architecture, pure Go) and
starts it from memory: on Linux it is copied once into a sealed memfd (`MFD_CLOEXEC`, then
`F_SEAL_SEAL|SHRINK|GROW|WRITE`) and executed through `/proc/self/fd/N`, so no file is written and
no other child inherits it; where memfd or `/proc` is missing, and outside Linux, it is written once
to a private `0700` temporary directory. `Options.WorkerPath` or `W17_SSR_WORKER` names a program on
disk instead (development). An embedded program for another architecture is refused before it runs.
The gateway's own binary is never started as a worker.

*Processes and runtimes.* `lib/ssr/procengine` (what a gateway passes as `Deps.Engine`; it imports
no engine) divides the pool's runtimes (`pool.max`) among at most `<PREFIX>_SSR_PROCESSES` worker
processes (default 2): each holds up to ⌈`pool.max` / processes⌉ runtimes, a new runtime goes to the
started process with room that holds the fewest, and a process starts only when none has room. With
`pool.min` 0 (the default) nothing runs while no bot asks: the first render's cold start launches a
process (confinement, the bundle's compile) and a runtime in it (the bundle's top level), and a
process whose last runtime the pool closes — idle past `pool.idle` — is stopped. A process is
recycled (it takes no new runtime; its runtimes are closed as they come back, `ssr.Retirer`) after
2000 renders and after any failed render in it. A process that crashes, breaks the protocol or
misses a deadline by `Options.Grace` (1 s) is killed: every render in progress in it fails (`503`),
the other process's renders go on, and the next cold start starts a new one.

A worker process starts with an empty environment (only `GOMAXPROCS` and `W17_SSR_WORKER_*`: its
heap, its runtimes, its user), a new empty temporary directory as its working directory, stdin,
stdout and stderr only (it closes every other descriptor it inherited — every one without
close-on-exec, whatever it is — and moves the protocol off fd 1), in a process group of its own,
and with SIGKILL as its parent-death signal (sent from a thread that never exits, since Linux sends
it when the forking thread ends; armed again after a change of user). Before it reads the bundle or
a request it confines itself:

| Layer | Linux amd64 and arm64 | Elsewhere |
|---|---|---|
| `RLIMIT_AS` | the address space it holds then + 3 × `render.heap` × its runtimes + 256 MiB: the heap cap becomes a wall the kernel holds (not in a race-detector build) | — |
| `RLIMIT_NOFILE` 16, `RLIMIT_CORE` 0, `RLIMIT_FSIZE` 0 | yes | — |
| user and capabilities | started as root: groups dropped, gid and uid 65534, the bounding set dropped, `SECBIT_NOROOT` and `SECBIT_NO_SETUID_FIXUP` locked (best effort: without `CAP_SETUID` it stays root, and that is reported; the securebits and the bounding set are hardening around the switch, not a condition of it — refused, as gVisor refuses `PR_SET_SECUREBITS` or a container without `CAP_SETPCAP` refuses both (`EPERM`), each is reported and the switch still happens: with no `execve` (seccomp, `no_new_privs`) and the permitted set emptied as the uid leaves 0, they guard nothing the worker can reach); every capability set emptied on every thread | — |
| threads | the Go runtime's thread cap 64 + 8 per runtime + 2 per scheduler thread (`<PREFIX>_SSR_WORKER_THREADS`); `RLIMIT_NPROC` = the tasks its user runs when it confines itself (measured with probe forks, so tasks outside its PID namespace count) + that cap once per worker process (they share the user's count, so each has room for its siblings at their cap): a thread bomb kills the worker, never starves the gateway; a worker still root has no such bound (reported) | — |
| `PR_SET_NO_NEW_PRIVS` | every thread | — |
| Landlock | where the kernel has it (5.13+, an enabled LSM, not refused by a container's seccomp profile): every file-system right handled and none allowed, TCP bind/connect from ABI 4, signals and abstract sockets from ABI 6; best effort where the kernel has none (reported); a cgo worker program on a kernel that has it refuses to run | — |
| seccomp-bpf | an allow-list on every thread (`TSYNC`): `read write readv writev close fstat lseek`, the poller (`epoll_* eventfd2 pipe2`), memory (`mmap munmap mremap madvise mprotect mincore brk`), scheduling and clocks (`futex sched_yield nanosleep clock_* gettimeofday time sched_getaffinity`), signals (`rt_sig* sigaltstack`), the runtime's timers (`setitimer timer_*`), `getpid getppid gettid uname getrlimit getrandom restart_syscall exit exit_group arch_prctl` (amd64), `set_robust_list rseq` (glibc's threads, cgo builds); `clone` only with exactly a thread's flags (the Go runtime's, with `CLONE_SETTLS` on amd64, or glibc's); `kill` and `tgkill` only of itself; `fcntl` only `F_GETFD`, `F_SETFD`, `F_GETFL`, `F_DUPFD_CLOEXEC` and `F_SETFL` without `O_ASYNC` (never `F_SETOWN`, `F_SETOWN_EX`, `F_SETSIG`: the kernel would signal the gateway when it writes to the worker). Everything else — `open`, `openat`, `socket`, `connect`, `bind`, `execve`, `ptrace`, `process_vm_*`, `prlimit64`, `tkill`, `pidfd_*`, `io_uring_*`, `setuid`, `capset`, `prctl`, … — is `EPERM`, `clone3` `ENOSYS`; a call of another architecture or of x32 kills the process | — |
| outcome of a failure | a mandatory layer that fails: the worker refuses to run, the bundle does not load (bots get the shell; `IsolationError` reported at boot and every `BrokenReportEvery`); a best-effort layer missing: one `WeakIsolationError` through `Options.Report`, and the boot log | a plain subprocess with an empty environment, said once in the boot log |

The gateway logs the first worker's isolation report (`ssr: render workers are separate processes
…`). CI runs the confinement natively on amd64 and arm64 (GitHub's ubuntu-24.04 runners, kernel 7.0:
Landlock ABI 8, so the ABI 6 ruleset with its signal and abstract-socket scopes is the one applied;
as root, so the switch to uid 65534 is exercised); a developer's kernel 6.8 runs ABI 4. It runs the
sandbox and the process engine twice more as root: under a seccomp profile that answers
`PR_SET_SECUREBITS` with `EINVAL` (gVisor refuses it with `EPERM`; any errno but `ENOTSUP` takes the same path)
(`go/lib/ssr/internal/sandbox/testdata/seccomp-refuse-securebits.json`), and without `CAP_SETPCAP`;
`W17_SSR_REFUSED_HARDENING` (`securebits`, `setpcap`) tells the test which refusal to expect. Under
gVisor itself (release-20261207.2, `runsc do`, as root) a worker reports `user 65534`, the task limit,
and the securebits (`operation not permitted`) and Landlock missing. The tests log the report they
ran under. The ruleset of every ABI from 1 to 6, and the struct size the kernel
reads, is pinned to `golang.org/x/sys/unix` by a unit test.

The bundle goes to each process over its stdin and is compiled once per process; a runtime runs its
top level (`SpawnTimeout`, 10s). A render is a conversation of framed JSON messages (4-byte length,
the type first) carrying the request's sequence number: the gateway sends the URL and the time left;
the worker renders with that deadline (the soft deadline and the interrupt work as in process) and
answers the page or an error; a render cancelled otherwise is told so; a process that has not
answered 1 s after a render's deadline is killed and the render is a timeout. Every write to a worker
is bounded by the render's deadline plus that second. `__w17_host.fetch` is a message: the gateway
runs the call through the render's `Bridge` (anonymous, `/api` only, its caps) on a goroutine, at
most 8 at once, and sends the answer back. The bundle's console output — its top level's too — is
logged, at most 100 lines a request. Everything the worker sends is untrusted: its type is read
first and capped (a page's frame 24 MiB, a fetch's 11 MiB, any other 64 KiB), the frame's buffer
grows only as its bytes arrive, a fetch's header is counted (32 names, 8 KiB) while it is decoded,
before any map is built; a frame over its cap, a message that is not one, for no request in progress
or of a type it may not send, a page over 8 MiB or a head over 1 MiB, a status outside 200–599, a
`Location` over 2 KiB, a fetch outside the caps (body, more than 8 at once, more than 256 a render),
more than 100 log lines of one request, is a `ProtocolError`; a process that exits with renders in
progress is an `ExitError` (matching `ErrOutOfMemory` when the Go runtime ran out of memory). Either
way the process is killed and the bots get `503` as for a failed render.

What a compromised worker can do is what its messages can: anonymous reads of the public API within
the bridge's caps, and a wrong page for bots until its TTL or an invalidation. It has no secret, no
file, no network, no capability, and no process to signal — neither directly nor through the owner
of its pipes' I/O. **Renders in one worker process can affect each other**: a hole reached through
one render can read or change another render of the same process. Renders are anonymous and their
pages public (the bridge carries no credential), so that is a wrong page for bots, never someone's
data; more processes (`<PREFIX>_SSR_PROCESSES`) narrow it.

| Cost (AMD EPYC-Rome, 16 vCPU, fixture bundles, `go test -bench . ./lib/ssr/procengine/`) | in process | worker processes |
|---|---|---|
| React render p50 / p95 | 2.26 / 3.89 ms | 3.03 / 5.26 ms |
| Vue render p50 / p95 | 6.21 / 9.83 ms | 7.64 / 12.15 ms |
| React renders/s at pool 4 / 8 (2 processes of 2 threads; of 4 threads) | 1075 / 1868 | 950 / 954; 1157 / 1405 |
| Vue renders/s at pool 4 / 8 (2 processes of 2 threads; of 4 threads) | 529 / 1074 | 322 / 332; 456 / 721 |
| workers' total PSS at pool 4 / 8, React (Vue) | — | 61.5 / 65.8 MiB (60.9 / 61.6) |
| one API call's round trip | 7 µs | 163 µs |
| a runtime's start in a running process (React / Vue) | 0.49 / 0.38 ms | 0.77 / 0.64 ms |
| a cold start: process, confinement, compile, runtime (React / Vue) | — | 67 / 44 ms (p95 81 / 58) |

On a large app's heaviest crawlable screen (a 599 KiB bundle, a 63 KB page) the same layout measured
71 MiB total PSS at pool 4 and 97 MiB at pool 8 in one process (one worker process per runtime of
the gateway's own binary: 239 / 445 MiB), renders of 32 / 42 ms p50 / p95, and a cold start of
~190 ms. Idle, with `pool.min` 0, a gateway holds no worker: 0 MiB.

**The build check** (`go/lib/ssr/cmd/w17-ssrcheck`). moejs is not Node: a bundle that renders
under Node can render differently, or not at all, on the engine bots are served from (a missing
builtin, another `Intl` locale's data, an API the polyfills do not cover). A gateway image runs the
check after its Node stage built the server bundle: Node renders every route in a `vm` context
shaped like the engine and writes the API answers it gave and the pages it got; the command then
renders the same routes on moejs, in a confined worker process started as the gateway starts it
(the worker program the image embeds, handed over as bytes: a sealed memfd on Linux), each render
through `Bridge` and `RenderOnce` — the handler's own checks — against those answers, and compares
status, `Location`, head and HTML byte for byte. The route list is the frontend's `routes.include`
globs (`!` before an exclude glob): a `*` segment renders as `-sample` (default `1`), a `**`
segment as nothing and as the sample (`/**` renders `/` and `/1`), and a route an exclude glob
matches is not rendered (the output names the sample when a glob has a `*` or `**`); a route renders at `https://<-host><route>`. After the compared render a
route renders `-runs` more times (default 20) on the same runtime: their p50 and p95 are printed,
and a p95 over `-budget` warns, or fails with `-enforce`.

It fails (exit 1) on a page that differs, a render that fails on either side (moejs as the gateway
would answer it: a JavaScript error, `render.timeout`, the heap cap, a call the bridge refuses, a
status or `Location` outside the contract), an API call moejs made that Node did not (it has no
recorded answer), a route one side rendered and the other did not, a bundle that does not load,
and an enforced budget; it warns on a 401 or 403 answer (bots get the shell for that route) and on
a page that changes between renders of one runtime. A page that differs and is not the same twice on moejs either (`Math.random`, the time of day, state kept between renders) fails saying so: nothing renders it as Node did, so that part belongs in the browser, or the route in `routes.exclude`. An input error is exit 2: codegen's placeholder
bundle among them. `-out` writes both sides of a page that differs.

**Shares.** Mounted through `frontendserve` (E46) as its `Pages`; the miss limiter is a
`ratelimit.Limiter` (E26) of its own; the bridge enters the gateway's router (E1–E19) as a
request from `BridgeAddr`, so the gateway's own per-address limit gives every render one bucket;
the page cache is a system alias (D19); `Stamps.Subscribe` uses the gateway's subscriber factory
(I2) with the topic filter `w17.invalidate`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| E48.1 | A request whose User-Agent is not a known bot MUST NOT be rendered: the shell is served exactly as without SSR, plus `Vary: User-Agent` | `TestPersonGetsTheShell`, `TestPagesForBotsShellForPeople`, `TestThroughTheGateway` |
| E48.2 | A crawler MUST get the rendered page with the API's data, its head in place of the shell's title, `Cache-Control: public, max-age=<ttl>` and `Vary: User-Agent` | `TestCrawlerGetsTheRenderedPage`, `TestThroughTheGateway`, `TestFixtureBundlesRenderOnMoejs` |
| E48.3 | A preview bot MUST get the render's head without its body under `previews: head` (from the same cached entry a crawler's render stored), the whole page under `previews: full` | `TestPreviewGetsHeadCrawlerGetsPage`, `TestThroughTheGateway` |
| E48.4 | An excluded route MUST get the shell with noindex and MUST NOT be rendered, whatever its spelling (percent-encoded letters or dot segments, another case); a path with an encoded `/`, a backslash or a control character MUST NOT be rendered; a route not included MUST get the plain shell; what is matched MUST be what is rendered and keyed | `TestExcludedRouteGetsShellWithNoindex`, `TestExcludedRouteCannotBeReachedEncoded`, `TestCanonicalDecodesWhatTheRouterSees` |
| E48.5 | A render's API call MUST carry only `Accept`, `Content-Type` and `Accept-Language`, from `BridgeAddr`, with the frontend's host — no `Authorization`, `DPoP`, `Cookie`, `W17-Client` or `X-Forwarded-*`, whether the render or the bot sent them; `hostFetch` MUST NOT even hand them to the host | `TestBridgeStripsCredentials`, `TestFixtureBundlesRenderOnMoejs`, `host.test.ts › never sends a credential to the host…`, `render.test.tsx › sends no credential to the host`, `render.test.ts › sends no credential to the host` |
| E48.6 | Nothing of the bot's request but its path and query MUST reach the render (its context's values and cancellation included) | `TestRenderDoesNotSeeTheBotsRequest` |
| E48.7 | The bridge MUST refuse, and fail the render: a URL outside `/api/` (dot segments, escaped ones and another host included), a method other than GET or HEAD, a body over 8 MiB, the events stream (escaped or not, the versioned `/api/v<N>/w17-events` included), `Accept: text/event-stream`, a stream ticket, more than 64 calls, a call after the render ended; an answer over 16 MiB and a panic in the handler fail it too | `TestBridgeRefuses`, `TestBridgeRefusesAfterTheRenderEnded`, `TestBridgeCallLimit`, `TestBridgeSurvivesAPanicAndCapsTheAnswer` |
| E48.8 | An API answer of 401 or 403 MUST give the shell with noindex and MUST NOT be cached or reported | `TestDeniedAPIIsNotCached`, `TestBridgeClassifiesAnswers` |
| E48.9 | A render over `render.timeout` MUST be interrupted, answered `503` with `Retry-After: 30`, reported (`RenderTimeoutError`, every occurrence), not cached, and its runtime discarded | `TestTimeoutIs503ReportedEveryTimeAndDiscarded`, `TestEndlessLoopIsInterrupted` |
| E48.10 | A JavaScript error, the heap cap, an API 429 or 5xx, a status outside the contract, a redirect without a usable `Location` or a panic in the render MUST be answered `503`, reported (`RenderFailedError`), not cached, the runtime discarded and its pool slot released; a page whose render chose a 5xx or 429 MUST be served with `Cache-Control: no-store` and not stored | `TestFailuresAre503AndReported`, `TestRedirectAndNotFoundPassThrough`, `TestRenderPanicReleasesTheSlot`, `TestRenderChosen5xxIsNotCached` |
| E48.11 | A bot that waits for a runtime past `render.timeout` with every runtime busy MUST get `503` and a `PoolBusyError` report | `TestFullPoolIs503` |
| E48.12 | Until the bundle is compiled a bot asking for a rendered route MUST get `503` with `Retry-After: 10` (an excluded route or one not included gets its shell meanwhile); a bundle that does not compile, or does not start in a runtime, MUST give bots the shell, never a 503, and MUST be reported at boot and again every `BrokenReportEvery`, not per request; codegen's placeholder bundle MUST render nothing and be logged | `TestBundleNotLoadedIs503`, `TestLoadingDecidesTheRouteFirst`, `TestBundleThatDoesNotCompileIsReported`, `TestBrokenBundleGivesTheShellAndIsReportedPeriodically`, `TestPlaceholderBundleRendersNothing` |
| E48.13 | Concurrent requests for one uncached URL MUST cause one render | `TestOneRenderPerURLInFlight` |
| E48.14 | The miss limit MUST be consulted only by a request that starts a render — never on a hit, never by one that joins a render in flight | `TestMissLimiterNeverOnAHit`, `TestDefaultMissLimiterIsPerAddress` |
| E48.15 | A `w17.invalidate` of an entity type MUST make every page that read it stale and MUST leave pages of other types cached; its stamp MUST be in the store for another replica, and an older stamp MUST NOT replace a later one there | `TestInvalidateDropsOnlyPagesOfThatType`, `TestReadsInterceptorNotesOnlyInARender`, `TestEntitiesOf`, `TestStampBumpKeepsTheLaterStoredStamp` |
| E48.16 | An invalidation that arrives while a page renders MUST leave that page stale | `TestEventDuringRenderLeavesThePageStale` |
| E48.17 | A page older than `cache.ttl` MUST be rendered again; a hit's `max-age` MUST be what is left of the TTL | `TestTTL`, `TestHitMaxAgeIsTheRemainingTTL` |
| E48.18 | Every hit MUST read the store: there is no in-memory page tier | `TestEveryHitReadsTheStore` |
| E48.19 | The page cache MUST be the `SSR_PAGE_CACHE` object alias under its path (a page and a stamp at the keys above, on a directory and on S3), a KV alias refused; without a store, a new unpredictable temporary directory (mode 0700) with a warning | `TestPageCacheOnAVolumeAlias`, `TestPageCacheOnS3Live`, `TestPageCacheOnAKVAliasIsRefused`, `TestNoStoreFallsBackToATemporaryDirectory` |
| E48.20 | A 404 MUST pass through with its page, a redirect with its status and `Location`; a `Location` that is protocol-relative, not http(s), or carries a control character, whitespace or a backslash anywhere (which a URL parser strips or reads as `/`) MUST be refused, by the Go handler and by `@w17/ssr`'s `redirect` | `TestRedirectAndNotFoundPassThrough`, `TestRedirectLocationRefusesWhatAParserRewrites`, `contract.test.ts › accepts only redirect statuses…` |
| E48.21 | `<PREFIX>_SSR=off` MUST render nothing and start no runtime | `TestKillSwitch` |
| E48.22 | An endless loop (synchronous, of promise jobs, of timers) MUST be interrupted at the deadline; allocation past the heap cap MUST be stopped (the same work under a large cap completes) | `TestEndlessLoopIsInterrupted`, `TestHeapCap` |
| E48.23 | When a render returns its timers MUST be dropped and its host calls still running cancelled and waited for | `TestNothingLeftAfterRender` |
| E48.24 | A runtime MUST have no `fetch`, timers (before the polyfills), `require`, `process`, `XMLHttpRequest` or `WebSocket`, and `import()` MUST reject | `TestSandboxHasNoWayOut` |
| E48.25 | Host calls MUST run in parallel, at most `MaxInFlight` at once; the render's `AbortSignal` MUST be aborted at the soft deadline, also when the render only advances timers; `render.heap` MUST reach the runtimes | `TestHostCallsRunInParallelUpToTheCap`, `TestSoftDeadlineAbortsTheRenderSignal`, `TestSoftDeadlineReachesARenderOnTimers`, `TestConfigureSetsTheHeap`, `TestHeapAndLocaleReachTheEngine` |
| E48.26 | The pool MUST keep `pool.min` warm (none by default), recycle a runtime after `MaxRenders`, discard one whose render failed, close one that says it is retired instead of reusing it, close one idle past `pool.idle` down to `pool.min`, and make a waiter give up at its deadline | `TestPoolRecyclesReapsAndWarms`, `TestRetiredRuntimesAreNotReused` |
| E48.27 | A program that imports `lib/frontendserve` or `lib/ssr` and not `lib/ssr/moejs` MUST NOT link a JavaScript engine | `TestNoJavaScriptEngineLinked` |
| E48.28 | The adapters MUST render with the data the app's queries fetched (dependent queries included), give every render a fresh context, pass a 404 and a redirect through, stop at the engine's signal and at `maxPasses`, and reject when the app throws | `render.test.tsx › createRender (React)`, `render.test.ts › createRender (Vue)` |
| E48.29 | The polyfills MUST install only what the engine lacks, run timers on a virtual clock in due order without sleeping, deliver a `MessageChannel` message as a timer task, and drop every timer on `__ssr_clearTimers` | `polyfills.test.ts` |
| E48.30 | `w17Ssr()` MUST build one classic IIFE script assigning `__ssr`, every dependency inlined and resolved as a worker, the polyfills evaluated before the app, the mutable-intrinsics banner first when asked | `vite.test.ts` |
| E48.31 | The gateway's engine (`lib/ssr/procengine`) MUST NOT link a JavaScript engine; the JavaScript runs only in worker processes | `TestGatewaySideLinksNoEngine` |
| E48.32 | A worker MUST start with no variable of the gateway's environment (only `GOMAXPROCS` and `W17_SSR_WORKER_*`) and run with none | `TestWorkerCannotEscape` |
| E48.33 | Code running in a worker (a compromised engine) MUST NOT open or create a file, read another process's environment, make a socket, connect, exec, or signal, trace or re-limit another process — nor have the kernel signal one on I/O of its pipes | `TestWorkerCannotEscape`, `TestSeccompRefusesEscapes`, `TestWorkerCannotSignalTheGatewayThroughIO` |
| E48.34 | A worker on Linux MUST run under seccomp (`Seccomp: 2`) with `NoNewPrivs: 1`, in a process group of its own, in an empty temporary directory, with `RLIMIT_NOFILE` 16, `RLIMIT_CORE` 0, `RLIMIT_FSIZE` 0 and an address-space limit, holding no descriptor past stderr without close-on-exec — none the gateway left open, of any kind; the Go runtime MUST run under every layer | `TestWorkerIsConfined`, `TestRuntimeRunsConfined` |
| E48.35 | Landlock, where the kernel has it, MUST refuse every file on its own; CI MUST fail where it is missing | `TestLandlockRefusesFiles`, `TestRuntimeRunsConfined` (`W17_REQUIRE_SSR_ISOLATION=1`) |
| E48.36 | The seccomp filter of amd64 and of arm64 MUST let its allow-list through and nothing else (`EPERM`), a clone only with exactly a thread's flags, `clone3` `ENOSYS`, a signal only to itself, `fcntl` only the runtime's commands and no `O_ASYNC`, and MUST kill on a call of another architecture or of x32; its numbers MUST be the kernel's | `TestFilterDecisions`, `TestNumbersMatchTheKernel` (run natively on both) |
| E48.37 | An allocation past the address-space limit MUST end that worker process alone, as an out-of-memory render, while another process keeps rendering | `TestAddressSpaceLimit`, `TestAddressSpaceLimitKillsOnlyThatWorker` |
| E48.38 | A worker that panics, exits, writes garbage or an oversized frame, loops past its deadline, or sends a page, head, status or fetch outside the caps MUST be killed and its process discarded: the bot gets `503` with `Retry-After: 30` and it is reported (a timeout for the loop, a `ProtocolError` for the protocol); the other process keeps its runtime, and the next render works | `TestBrokenWorkerIsDiscardedAlone`, `TestReaderRefuses` |
| E48.39 | A worker MUST die with its gateway, even one that never reads its stdin again | `TestWorkerDiesWithTheGateway` |
| E48.40 | A recycled, idle or discarded worker process MUST be reaped: no zombie | `TestNoZombiesAfterRecycle` |
| E48.41 | A worker that cannot confine itself on Linux MUST refuse to run; the bundle then does not load, and the error matches `ssr.ErrIsolation` | `TestUnconfinedWorkerRefusalIsReported` |
| E48.42 | The engine's contract MUST hold on workers — the render contract, API calls over the pipe in parallel up to `MaxInFlight`, loops interrupted, the heap cap, nothing left after a render, no way out of the sandbox, the soft deadline, failures as `JSError`, reuse, the banner, loading failures, `Configure` — and the fixture apps MUST render through the whole gateway path | `TestRenderContract`, `TestHostCallsRunInParallelUpToTheCap`, `TestEndlessLoopIsInterrupted`, `TestHeapCap`, `TestNothingLeftAfterRender`, `TestSandboxHasNoWayOut`, `TestSoftDeadline`, `TestFailures`, `TestRuntimeIsReused`, `TestMutableIntrinsicsBanner`, `TestLoadingFailures`, `TestConfigureSetsTheHeap`, `TestFixtureBundlesRenderInWorkers`, `TestThroughTheGatewayInWorkers`, `TestHostCallCrossesThePipe` |
| E48.43 | `pool.max` MUST be divided among at most `processes` worker processes, a process started only when none has room; two renders of one process MUST run at once; with `pool.min` 0 there MUST be no worker process after the boot and after `pool.idle`, and the next bot's request MUST be served after a cold start | `TestRuntimesShareTheirProcesses`, `TestIdleLeavesNoWorker` |
| E48.44 | A process that crashes MUST fail every render in progress in it and none of another process; a process MUST be recycled after `ProcessRenders` renders and after a failed render (its runtimes retired, new ones in a new process, the process ended with its last runtime) | `TestCrashFailsOnlyThatProcess`, `TestProcessIsRecycled` |
| E48.45 | A cold start MUST be bounded by `pool.spawn` on its own — `render.timeout` starts after it — and one past it MUST be `503` with `Retry-After: 30` and a `ColdStartError` | `TestColdStartIsNotRenderTime`, `TestColdStartPastItsBudgetIs503`, `TestColdStartHasItsOwnBudget` |
| E48.46 | The worker program MUST link `lib/ssr/worker`, the engine, `ssrcore`, the sandbox and the protocol and no other SDK package (no `lib/ssr`, no storage client, no gRPC or protobuf); built `CGO_ENABLED=0` and embedded it MUST run from a sealed memfd (from a file only when one is named); a program for another architecture MUST be refused before it runs, and without a program there MUST be no worker (the gateway's binary is never started as one) | `TestWorkerProgramLinksOnlyTheEngine`, `TestEmbeddedWorkerProgramRenders`, `TestWorkerRunsFromMemory`, `TestNoWorkerProgramNoWorker` |
| E48.47 | A confined process MUST NOT be able to set the owner or the signal of its pipes' I/O or `O_ASYNC`, and its parent MUST get no signal when it writes to it; the runtime's own `fcntl` commands MUST work | `TestSeccompRefusesSigioToTheParent`, `TestWorkerCannotSignalTheGatewayThroughIO`, `TestFilterDecisions` |
| E48.48 | A worker that starts threads without end (its runtime's cap lifted) MUST die at its task limit while its parent keeps starting threads | `TestSandboxBoundsThreads`, `TestThreadBombKillsTheWorkerNotTheGateway` |
| E48.49 | A worker MUST hold no capability; one started as root MUST run as uid and gid 65534 with an empty bounding set | `TestSandboxDropsPrivileges`, `TestWorkerDropsPrivileges` |
| E48.50 | A frame from a worker MUST be refused by its type before the rest is read when the type is not one a worker sends or the length is over that type's cap; its buffer MUST grow only as bytes arrive; a fetch header over 32 names or 8 KiB MUST be refused while it is decoded, the decoding allocating a small multiple of the frame | `TestReaderRefuses`, `TestHeaderBombIsRefusedBeforeTheMap`, `TestAnnouncedLengthAllocatesNothing` |
| E48.51 | A bundle that logs at its top level MUST load, its lines logged up to 100 a request | `TestTopLevelConsoleOutputLoads` |
| E48.52 | A write to a worker MUST end by the render's deadline plus `Grace`, the process then failed | `TestSendEndsAtTheRendersDeadline` |
| E48.53 | A cgo worker program on a kernel with Landlock MUST refuse to run unless allowed (tests); a layer the workers run without MUST be reported once as a `WeakIsolationError` | `TestCgoBinaryRefusesWithoutOptOut`, `TestMissingLayerIsReportedOnce` |
| E48.54 | A worker's refusal to run unconfined MUST be reported as an `IsolationError`, not as a bundle that does not compile | `TestIsolationRefusalIsItsOwnError` |
| E48.55 | Route globs MUST match as their recursive definition does, in time linear in the path's segments times the glob's, a glob of many `**` against a long path included | `TestGlobMatchesItsDefinition`, `TestGlobIsLinearOnAPathologicalPattern` |
| E48.56 | `<PREFIX>_SSR_POOL_MIN`, `_POOL_MAX`, `_PROCESSES`, `_POOL_IDLE` and `_WORKER_THREADS` MUST win over the baked config, which wins over the defaults; a value out of bounds MUST refuse the boot naming the variable | `TestPoolShapeFromTheEnvironment` |
| E48.57 | The Landlock ruleset of every ABI (1–6) MUST hold the kernel's rights and scopes and the struct size it reads | `TestLandlockRulesetMatchesTheKernel` |
| E48.58 | The build check MUST pass a bundle whose every route renders on moejs, in a worker process, as Node rendered it with the same answers — the fixture apps included — and MUST fail on a page whose HTML, head, status or `Location` differs, naming the field and the first differing byte | `TestSamePagesPass`, `TestFixtureBundlesMatchNode`, `TestAPageThatDiffersFails`, `TestAStatusOrRedirectThatDiffersFails`, `TestDifferenceNamesTheFirstField` |
| E48.59 | The build check MUST fail on a render that fails on either side, an API call without a recorded answer, a route rendered on one side only, and a bundle that does not load; an input error (codegen's placeholder bundle among them) MUST be exit 2 | `TestAFailedRenderFailsOnEitherSide`, `TestACallWithoutARecordedAnswerFails`, `TestRouteMissingFromTheReferenceFails`, `TestInputErrorsAreUsageErrors` |
| E48.60 | A route's `*` MUST render as the sample, `**` as nothing and as the sample, and the output MUST name the sample; an excluded route MUST NOT be rendered, and a sample that is not one plain path segment MUST be refused | `TestExpandRoutes`, `TestExpandRoutesRefuses`, `TestReadRoutes`, `TestTheSampleIsNamed` |
| E48.61 | A route's p95 over the budget MUST warn, and fail only with `-enforce`; a page that changes between renders of one runtime MUST warn; a page that differs from Node's and is not the same twice on moejs MUST fail saying it is not deterministic | `TestBudgetWarnsUnlessEnforced`, `TestAPageThatChangesBetweenRendersWarns`, `TestAPageThatIsNotDeterministicFailsSayingSo` |
| E48.62 | Given the worker program as bytes, the build check MUST start it as a gateway does (from a sealed memfd on Linux) | `TestEmbeddedWorkerRuns` |
| E48.63 | A composed page MUST carry one `<title>`: when the render's head has one, every `<title>` of the shell's head (before or after the head marker) MUST be dropped, and a `<title>` of the body MUST stay | `TestComposeKeepsOneTitle` |
| E48.64 | A `<title>`, `</head>` or mount `<div>` inside a comment or a `<script>`, `<style>`, `<template>`, `<noscript>` or `<textarea>` MUST NOT be taken for one, in the shell or the render's head (a comment or script MUST NOT be left open over the page); a tag in upper case or with attributes MUST be | `TestComposeReadsOnlyMarkup` |
| E48.65 | A worker started as root whose kernel refuses the securebits (as gVisor does) or the securebits and the bounding set (no `CAP_SETPCAP`) MUST still run as uid and gid 65534 with no capability and the task limit, and MUST report each refused layer | `TestSandboxSwitchesUserWhenHardeningIsRefused` (CI: `W17_SSR_REFUSED_HARDENING`) |

**Deliberate limits.**
- Bot detection is the User-Agent, not a security boundary: a client faking a crawler gets the
  anonymous page a crawler gets. The list names fetchers (`Pinterestbot`, `Snap URL Preview
  Service`), never an app whose in-app browser carries its name in a person's User-Agent
  (Snapchat, Pinterest, Instagram, Facebook, LinkedIn, Viber): those people get the SPA
  (`TestBotsAreFetchersNotInAppBrowsers`).
- The bridge refuses the events stream by path; it does not know the API's routes, so it cannot
  allow-list them. A stream under another name than `DefaultStreamPaths` or the versioned
  `w17-events` must be passed as `Deps.StreamPaths`.
- The temporary-directory fallback evicts nothing; it is for a laptop or one short-lived replica.
- One render per URL in flight per replica: a cold page may render once on each replica. The store
  is shared only when the alias's store is (S3, Azure Blob, a shared volume).
- Invalidation is per entity type (events carry no row ids): coarse, never stale beyond the TTL.
- The page cache is an OBJECT alias; a KV alias (the named-stores decision allows one) is refused
  until it is built.
- The heap cap is moejs's accounting inside a worker's Go heap; on Linux the process's `RLIMIT_AS`,
  sized for its runtimes, makes it a wall for the process (a race-detector build has none), not for
  one runtime; elsewhere `pool.max` and recycling a process after a failure bound it. The gateway's
  own memory holds no runtime.
- Renders in one worker process share it (see above): render-to-render integrity, not
  confidentiality, and only for anonymous public pages. One crash or out-of-memory fails up to
  ⌈`pool.max` / processes⌉ renders in flight.
- A cold start (a process when none has room, ~50–200 ms) is paid by the first bot after an idle
  period; `pool.min` keeps runtimes (and their process) warm. An edge proxy's read timeout must cover
  `pool.spawn` + `render.timeout` + 1 s.
- The thread bound is `RLIMIT_NPROC`, which the kernel does not apply to root: a worker that cannot
  leave uid 0 (no `CAP_SETUID`) has none, and says so; the deployment's PID limit (a container's
  `pids_limit`) is the bound then.
- `RLIMIT_NPROC` counts every task of the worker's user, not the worker's own: the workers of a
  gateway share one user (65534, or the gateway's when it is not root). Each has room for its
  siblings at their thread cap, but a compromised worker can start threads past its own cap (it is
  the Go runtime's, not the kernel's) and leave a sibling none: the sibling dies at its next thread
  and its renders fail (`503`), the gateway is untouched. Other processes of the same user on the
  host (another container running as 65534) count too.
- Landlock needs a kernel with it and a container profile that allows it; without it the seccomp
  filter alone refuses files. The worker program is built `CGO_ENABLED=0`; a cgo one refuses to run
  where the kernel has Landlock. Outside Linux a worker is a plain subprocess with an empty
  environment.
- A compromised worker can still make anonymous reads of the public API within the bridge's caps and
  give bots a wrong page until its TTL or an invalidation.
- A render's URL is `https://<canonical host><path>?<query>` whatever the bot's scheme.
- The answers a render fetched are not carried into the page for the browser's first paint; a
  crawler needs only the HTML.
- Svelte has no adapter yet; another framework writes `render(url)` itself.
