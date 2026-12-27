# The w17 proto vocabulary

> `proto/w17/` of the SDK repository, which is the source of the vocabulary:
> edit it here.

These are the annotation definitions a w17 project writes against — the same ones
your protos already import:

```proto
import "w17/db.proto";
import "w17/field.proto";
import "w17/contrib.proto";
```

Until now you wrote those imports and never had the files: the compiler handed
them over at codegen time. They ship here so that **anything that compiles proto
outside the compiler can resolve them** — which is what a plugin author needs.

## What is here

| file | what it declares |
|---|---|
| `db.proto` | tables, methods, DQL, indexes, upsert |
| `field.proto` | column types, `unique`, `max_len`, defaults |
| `rest.proto` | the REST / SSE / WS surface |
| `admin.proto` | admin pages, columns, references, widgets |
| `event.proto`, `event_subscribers.proto` | the event surface |
| `request_events.proto` | the request event stream: per-surface purposes, per-method settings, the record's fixed part |
| `module.proto`, `domain.proto` | connection, dialect, domain |
| `project.proto` | the project file's stores and system aliases (`(w17.project)`), and the `StoreAlias` a domain declares |
| `acl.proto` | permissions, roles, scope |
| `audience.proto` | audience surfaces: who a surface serves, its default data range, the memberships it admits |
| `partner.proto` | partner APIs: a further REST or gRPC surface documented for third parties, its contract and JSON Schemas under `api/` |
| `packages.proto` | what an organization can be given: a domain's packages of methods and audiences |
| `grant/hooks.proto` | the `GrantHooks` contract a product may implement (nothing calls it yet), in its own Go package |
| `contrib.proto` | **plugin features** — the one a plugin author reaches for first |
| `egress.proto`, `mail.proto` | egress clients (`w17ctl client generate`): the REST / SOAP call options, a client's check, and a mail client's message and receipt |
| `egresscheck/check.proto` | the `EgressCheck` service a bundle serving egress clients answers (`<binary> check-clients`), in its own Go package |
| `queuedwrite/row.proto` | `Row`, one accepted call of a queued write on its broker stream (`(w17.db.method).queued`), in its own Go package |
| `sysevents/sysevents.proto` | `SystemEvent` / `SystemEvents`, one served call (with its `origin` and, from an edge node, its `Edge`) and one batch of them on the `w17-system` stream (`go/lib/sysevents`, read by `go/lib/sysevents/subscriber`), in its own Go package |
| `time/time.proto` | the temporal value messages a field carries (`Date`, `TimeOfDay`, `PlainDateTime`, `YearMonth`, `MonthDay`, `Period`, `ZonedDateTime`, the `*Range`s), in their own Go package |
| `paging.proto`, `rpc.proto`, `mcp.proto`, `cli.proto`, `client.proto`, `error.proto`, `lock.proto` | the remaining surfaces |
| `pg/`, `mysql/`, `sqlite/` | the per-dialect escape hatches — a native column type, a dialect-only module or project setting |

**34 files.** The five under `pg/`, `mysql/` and `sqlite/` are easy to miss and
are part of the contract: `(w17.pg.column)` and its siblings are what a project
writes when it needs a type the portable vocabulary does not name. `grant/`,
`egresscheck/`, `queuedwrite/`, `sysevents/` and `time/` hold service, wire and value contracts, not vocabulary: each its own Go
package, so the vocabulary's does not link gRPC.

They import nothing but each other and
`google/protobuf/{descriptor,timestamp}.proto`, which every `protoc` and `buf`
already carries. There is no further dependency to find.

## Extension numbers

Every option here is an extension of one of protobuf's `*Options` messages, and
its number is part of the contract: a compiled descriptor carries the number,
not the name, so a number never changes and never passes to another option.

| range | holder |
|---|---|
| 50100–50199 | surfaces and cross-cutting options: MCP, REST, gRPC, CLI, private surfaces, events, the client cache, ACL, admin, lock, egress, request events, audiences, packages |
| 51000–51099 | schema: tables, fields, methods, modules, domains, plugin features (`w17.contrib`), the security contract (`w17/contract.proto`), and the per-dialect field options |
| 51100–51299 | the per-dialect module and project options (`w17.pg.*`) |
| 51300–59999 | reserved for future w17 vocabulary |
| 60000–60999 | **reserved for plugins.** A plugin that declares options of its own takes a block of 50 from here, recorded in this table before the plugin ships; w17 never allocates in it |

A new option takes the next number of its range that **no** option uses on any
`*Options` message — four pairs below share a number across different
messages, which protobuf allows and which is not repeated. A retired option's
number is **burned**: it stays out of use forever, because an old `.proto`
compiled against a newer vocabulary would read one option as another, silently.

Burned: **51027** (`(w17.contrib.plugin_feature_rpc_unless)`, `MethodOptions`,
retired 2026-08-26).

Every live extension, by number (`go/pb/w17/vocabulary_contract_test.go` fails
when this table and the vocabulary disagree):

| number | extends | option | file |
|---|---|---|---|
| 50107 | `MethodOptions` | `(w17.mcp)` | `w17/mcp.proto` |
| 50108 | `MethodOptions` | `(w17.mcp_description)` | `w17/mcp.proto` |
| 50109 | `FileOptions` | `(w17.mcp_api)` | `w17/mcp.proto` |
| 50109 | `MethodOptions` | `(w17.mcp_name)` | `w17/mcp.proto` |
| 50110 | `FileOptions` | `(w17.rest_api)` | `w17/rest.proto` |
| 50110 | `MethodOptions` | `(w17.mcp_scope)` | `w17/mcp.proto` |
| 50111 | `MethodOptions` | `(w17.rpc)` | `w17/rpc.proto` |
| 50112 | `MethodOptions` | `(w17.rpc_service)` | `w17/rpc.proto` |
| 50113 | `FileOptions` | `(w17.rpc_api)` | `w17/rpc.proto` |
| 50114 | `MethodOptions` | `(w17.cli)` | `w17/cli.proto` |
| 50115 | `FileOptions` | `(w17.cli_api)` | `w17/cli.proto` |
| 50116 | `FileOptions` | `(w17.private_api)` | `w17/private.proto` |
| 50130 | `MessageOptions` | `(w17.event)` | `w17/event.proto` |
| 50131 | `MethodOptions` | `(w17.event_emit)` | `w17/event.proto` |
| 50132 | `FileOptions` | `(w17.event_subscribers)` | `w17/event_subscribers.proto` |
| 50133 | `MethodOptions` | `(w17.event_emit_gateway)` | `w17/event.proto` |
| 50140 | `MethodOptions` | `(w17.returns_entities)` | `w17/client.proto` |
| 50141 | `MethodOptions` | `(w17.touches_entities)` | `w17/client.proto` |
| 50142 | `FieldOptions` | `(w17.entity_id)` | `w17/client.proto` |
| 50150 | `FileOptions` | `(w17.acl_models)` | `w17/acl.proto` |
| 50151 | `FileOptions` | `(w17.acl_endpoints)` | `w17/acl.proto` |
| 50152 | `MessageOptions` | `(w17.acl_model)` | `w17/acl.proto` |
| 50153 | `ServiceOptions` | `(w17.acl_service)` | `w17/acl.proto` |
| 50154 | `MethodOptions` | `(w17.acl_endpoint)` | `w17/acl.proto` |
| 50155 | `FileOptions` | `(w17.acl_roles)` | `w17/acl.proto` |
| 50160 | `FileOptions` | `(w17.admin_api)` | `w17/admin.proto` |
| 50161 | `MessageOptions` | `(w17.admin_title)` | `w17/admin.proto` |
| 50162 | `FieldOptions` | `(w17.admin_filter)` | `w17/admin.proto` |
| 50163 | `FieldOptions` | `(w17.admin_search)` | `w17/admin.proto` |
| 50164 | `FieldOptions` | `(w17.admin_sortable)` | `w17/admin.proto` |
| 50165 | `MethodOptions` | `(w17.admin_bypass_acl)` | `w17/admin.proto` |
| 50170 | `FileOptions` | `(w17.lock_checksum)` | `w17/lock.proto` |
| 50171 | `FileOptions` | `(w17.lock_signature)` | `w17/lock.proto` |
| 50172 | `FileOptions` | `(w17.lock_derivation)` | `w17/lock.proto` |
| 50180 | `FileOptions` | `(w17.egress_client)` | `w17/egress.proto` |
| 50181 | `MethodOptions` | `(w17.egress_call)` | `w17/egress.proto` |
| 50182 | `FieldOptions` | `(w17.egress_field)` | `w17/egress.proto` |
| 50183 | `OneofOptions` | `(w17.egress_union)` | `w17/egress.proto` |
| 50184 | `EnumValueOptions` | `(w17.egress_enum_value)` | `w17/egress.proto` |
| 50190 | `MethodOptions` | `(w17.request_events)` | `w17/request_events.proto` |
| 50195 | `MethodOptions` | `(w17.widen_scope)` | `w17/audience.proto` |
| 50196 | `FileOptions` | `(w17.packages)` | `w17/packages.proto` |
| 50197 | `MethodOptions` | `(w17.mcp_tool_hints)` | `w17/mcp.proto` |
| 51000 | `MessageOptions` | `(w17.db.table)` | `w17/db.proto` |
| 51001 | `FieldOptions` | `(w17.field)` | `w17/field.proto` |
| 51002 | `FieldOptions` | `(w17.db.column)` | `w17/db.proto` |
| 51002 | `MessageOptions` | `(w17.validate)` | `w17/field.proto` |
| 51003 | `FieldOptions` | `(w17.pg.field)` | `w17/pg/field.proto` |
| 51004 | `FieldOptions` | `(w17.mysql.field)` | `w17/mysql/field.proto` |
| 51005 | `FieldOptions` | `(w17.sqlite.field)` | `w17/sqlite/field.proto` |
| 51006 | `MethodOptions` | `(w17.db.method)` | `w17/db.proto` |
| 51007 | `MethodOptions` | `(w17.db.lock)` | `w17/db.proto` |
| 51008 | `EnumValueOptions` | `(w17.db.enum_value)` | `w17/db.proto` |
| 51009 | `EnumValueOptions` | `(w17.value_display)` | `w17/field.proto` |
| 51009 | `MessageOptions` | `(w17.db.scope)` | `w17/db.proto` |
| 51010 | `MethodOptions` | `(w17.db.bypass_scope)` | `w17/db.proto` |
| 51011 | `ServiceOptions` | `(w17.db.bypass_scope_service)` | `w17/db.proto` |
| 51012 | `FieldOptions` | `(w17.state)` | `w17/contract.proto` |
| 51013 | `MethodOptions` | `(w17.contract)` | `w17/contract.proto` |
| 51014 | `ServiceOptions` | `(w17.contract_service)` | `w17/contract.proto` |
| 51020 | `FileOptions` | `(w17.module)` | `w17/module.proto` |
| 51021 | `FileOptions` | `(w17.domain)` | `w17/domain.proto` |
| 51022 | `MessageOptions` | `(w17.contrib.extends)` | `w17/contrib.proto` |
| 51023 | `MessageOptions` | `(w17.contrib.plugin_feature)` | `w17/contrib.proto` |
| 51024 | `ServiceOptions` | `(w17.contrib.plugin_feature_svc)` | `w17/contrib.proto` |
| 51025 | `MethodOptions` | `(w17.contrib.plugin_feature_rpc)` | `w17/contrib.proto` |
| 51026 | `FieldOptions` | `(w17.contrib.plugin_feature_field)` | `w17/contrib.proto` |
| 51028 | `MethodOptions` | `(w17.contrib.plugin_internal_rpc)` | `w17/contrib.proto` |
| 51029 | `ServiceOptions` | `(w17.contrib.plugin_feature_service)` | `w17/contrib.proto` |
| 51030 | `FileOptions` | `(w17.project)` | `w17/project.proto` |
| 51100 | `FileOptions` | `(w17.pg.module)` | `w17/pg/module.proto` |
| 51200 | `FileOptions` | `(w17.pg.project)` | `w17/pg/project.proto` |

## Using them

`go mod download` already puts them on disk:

```sh
VOCAB="$(go list -m -f '{{.Dir}}' github.com/wandering-compiler/sdk/go)/proto"
protoc -I "$VOCAB" -I . --go_out=. your/proto/*.proto
```

or as a `buf` input root, pointing `-I` / the module path at `$VOCAB`.

## Versioning

They ship **with** the SDK and carry its version, deliberately: the generated
half (`go/pb/w17/*.pb.go`) has always shipped here, and a source that released
separately from its own generated output would be a second version to reconcile.

A plugin says which SDK it works with in its manifest (`requires_sdk`), and which
plugin-platform contract it needs (`requires_w17` — a different number, the
contract rather than the library).

## What this is not

Not a `buf.build` module. If `deps:` resolution would help you, say so — it is
additive and publishing there from the same source costs nothing. The files are
here because they were the missing half of an artefact this repository already
publishes.
