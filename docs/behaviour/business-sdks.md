# Business SDKs (Python, TypeScript, Rust)

The SDKs a business tier is written with in a language other than Go: `py/` (the
`w17_business` package, served with grpclib), `ts/business/` (`@w17/business`, grpc-js) and
`rs/w17-business/` (the `w17-business` crate, tonic, with the `w17-business-build` helper in
`rs/w17-business/build/`). Each serves the domain's business services from its descriptor set
and manifest, talks to the storage tier and the business companion through the same wire as a
Go tier, and carries the Go runtime's contracts across: the manifest rules, the principal
relay, distributed transactions, events after commit, the drain. A runtime change to
`distx`, `txscope`, `principal`, `eventbus` or the error mapping in Go carries the same change
in the three SDKs, and a row here.

One guarantee is one row, with a column per language naming the test that proves it in that
SDK, and a column for the conformance case that proves it over the wire. The conformance suite
is one Go harness (storage with the distributed-transaction coordinator, NATS, Go's own
subscriber, the business companion with a fake upstream) run against each tier, in three
identical copies: `py/tests/conformance/`, `ts/business/tests/conformance/`,
`rs/w17-business/tests/conformance/` (`make conformance-py`, `conformance-ts`,
`conformance-rs`; the `run.sh` beside each adds the boot checks named `run.sh` below).

Where the unit tests live:

| Language | Tests | Command |
|---|---|---|
| Python | `py/tests/test_*.py` (`test_distx`, `test_server`, `test_runtime`, `test_config`, `test_events`, `test_principal`, `test_companion`, `test_sysevents`, `test_loadstat`) | `make test-py` |
| TypeScript | `ts/business/tests/*.test.ts` (test titles in quotes; `sysevents.test.ts` for B12, `loadstat.test.ts` for B13) | `make test-ts-business` |
| Rust | `rs/w17-business/src/tests/*.rs` (`wire`, `distx`, `context`, `config`, `manifest`, `events`, `misc`, `sysevents`, `loadstat`), `rs/w17-business/build/src/lib.rs` | `make test-rs-business` |

CI (`.github/workflows/ci.yml`) runs the Python and the TypeScript unit tests and conformance
suites (jobs `py-business`, `ts-business`); the Rust business SDK's run with `make` only.

A cell that reads **no test** is a statement about coverage in that SDK. A dash (—) means the
row does not apply to that language, with the reason.

## Features

| ID | Feature | Code: Python under `py/src/w17_business/`; TypeScript under `ts/business/src/`; Rust under `rs/w17-business/src/` |
|---|---|---|
| B1 | Manifest | `manifest.py` — `from_dict`; `manifest.ts` — `fromObject`; `manifest.rs` — `from_value` |
| B2 | Configuration and boot | `config.py`, `runtime.py`; `config.ts`, `runtime.ts`; `config.rs`, `runtime.rs` |
| B3 | Serving and error mapping | `server.py` — `Registry`, `_handler`, `_to_status`; `server.ts` — `Registry`, `handler`; `server.rs` — `Registry`, `Served::handle` |
| B4 | Context: deadline and cancellation | `context.py` — `Context`; `context.ts` — `Context`; `ctx.rs` — `Ctx` |
| B5 | Distributed transactions | `distx.py`; `distx.ts`; `distx.rs` |
| B6 | Work after commit | `distx.py` — `on_commit`, `_txscope.py`; `distx.ts` — `onCommit`, `txscope.ts`; `lib.rs` — `on_commit`, `txscope.rs` |
| B7 | Events | `events.py`; `events.ts`; `events.rs`, `metadata.rs` |
| B8 | Principal relay and page position | `principal.py`, `paging.py`; `principal.ts`, `paging.ts`; `principal.rs`, `paging.rs` |
| B9 | Clients of storage and of the tier itself | `client.py` — `Conn`, `ServiceClient`; `client.ts` — `Conn`, `ServiceClient`; `channel.rs` — `Outbound` |
| B10 | Drain | `runtime.py` — `App`; `runtime.ts` — `App`; `runtime.rs` |
| B11 | Business companion clients | `files.py`, `egress.py`; `files.ts`, `egress.ts`; `files.rs`, `egress.rs` |
| B12 | System events | `sysevents.py` — `Recorder`, `open_stream`, `start_outbound`, `metrics.py`; `sysevents.ts` — `Recorder`, `open`, `startOutbound`, `metrics.ts`; `sysevents.rs` — `Recorder`, `open`, `start_outbound`, `metrics.rs`; hooked in each `server`, each companion client (`client.py` / `client.ts` `CompanionConn`, `channel.rs` `CompanionChannel`), and drained by each `runtime`; the 0.3 contract (`Manifest.contract_03` / `contract03` / `Manifest::contract_03`) picks `observability` without OpenTelemetry |
| B13 | Load reporting | `loadstat.py` — `Sample`, `Sampler`, `NatsStore`, `report`, `start`; `loadstat.ts` — `encode`, `pressure`, `Sampler`, `NatsStore`, `report`, `start`; `loadstat.rs` — `Sample`, `Sampler`, `NatsStore`, `report`, `start`; started and stopped by each `runtime` |

## B1. Manifest

**Purpose.** Read the bundle's `w17-business.json` (written by codegen) into the services,
config keys, storage, events and companion the tier serves, holding it to the same rules the
Go business companion holds it to, so the two agree on which manifests boot.

**Configuration.** `format` 1 or 2 (2 adds the `companion` section); `language` must name the
SDK. Keys the Go companion decodes are read with Go's rules: a string key takes a string (null
is ""), `domain` and `env_prefix` are required. Every other key is held to its JSON type all
the same: lists are lists (null is empty, a null element an empty object), booleans are `true`
or `false` (`"false"` is refused), `shutdown_timeout_seconds` is a number (absent, null, zero or
negative is 10 s). Unknown keys are kept, not refused.

**Shares.** The descriptor set the manifest names is what the server registers against (B3).

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B1.1 | The keys the Go companion decodes (`format`, `domain`, `env_prefix`, `bundle`, `descriptor_set`) MUST be read with its rules, the same 12-row refusal table in each SDK, and a null MUST take Go's default. | `test_manifest_top_level_is_read_with_gos_rules`, `test_manifest_top_level_nulls_take_gos_defaults` | "the top level is read with Go's rules: %j", "top-level nulls take Go's defaults" | `the_top_level_is_read_with_gos_rules`, `top_level_nulls_take_gos_defaults` | — |
| B1.2 | Every other key MUST be held to its JSON type the same way in the three SDKs: `shutdown_timeout_seconds` a number, `required`/`secret`/`client_streaming`/`server_streaming` a boolean, `services`, `methods`, `config`, `events.emits`, `fields`, `invalidates` and `plugin_hooks` a list of objects; a value of another type is a `ManifestError` naming the key, never a crash, a default or a silently empty list. | `test_manifest_top_level_is_read_with_gos_rules` (its last four rows) | "the top level is read with Go's rules: %j" (its last four rows) | `the_top_level_is_read_with_gos_rules` (its last four rows) | — |
| B1.3 | A `format` the SDK does not read, or a `language` that is not the SDK's, MUST stop the boot naming what it reads. | `test_manifest_format_and_language_are_checked`, `test_format_refusals` | "format and language are checked", "1.0 written in the file is not format 1" | `format_and_language_are_checked` | — |
| B1.4 | The `companion` section MUST be refused where the Go companion refuses it (types, ranges, case-folded keys, a placement on an unknown connection, a file service other than `W17Files`). | `test_companion_refusals_match_the_go_companion`, `test_companion_types_match_the_go_companion` | "refuses what the Go companion refuses", "refuses %s.%s = %s as the Go companion does" | `the_companion_section_is_read_as_go_reads_it` | — |
| B1.5 | A Rust binary MUST refuse to serve a descriptor set other than the one it was compiled from (its SHA-256 is compiled in by `w17-business-build`). | — (reads the set at run time) | — (reads the set at run time) | `the_boot_refuses`, `the_descriptor_set_compiles_without_protoc` | `run.sh`: "a binary refuses a descriptor set it was not compiled from" |
| B1.6 | The optional `redaction` section MUST be read as `{"plans": {<message full name>: [<field numbers>]}}` (a leading dot dropped, null an empty plan, unknown keys inside ignored); a key that is not a name or a number outside 1..2^29-1 MUST stop the boot as a manifest error; absent, no type has a plan. | `test_parse_plans`, `test_the_manifest_redaction_section` | "parsePlans", "carries the plans; absent, none", "refuses one that is not plans" | `parse_plans_reads_the_section_and_refuses_the_rest`, `the_manifest_redaction_section` | — |

**Deliberate limits.**
- An unknown top-level key is ignored (kept in `extra`), so a manifest written by a newer
  codegen boots on an older SDK unless it changes a key the SDK reads.

## B2. Configuration and boot

**Purpose.** Resolve the manifest's config keys from the environment and the secrets chain,
build the clients, register the services, and refuse to start on anything that would fail
later.

**Configuration.** Each key's variable is `<ENV_PREFIX>_<NAME>` unless the manifest names one;
a secret resolves through the environment, then the age-encrypted file, then the plain file
(`W17_SECRETS_MODE`). The age file and `W17_SECRETS_MODE=age` are deprecated since w17 0.3
(the console is the only source of secret values) and log a warning once at boot; 0.4 removes
them.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B2.1 | A required key that is missing MUST stop the boot naming the key and its variable; a value that does not parse as its type MUST stop it naming the variable. | `test_missing_required_key_stops_the_boot`, `test_required_key_missing_names_key_and_var`, `test_bad_value_stops_the_boot` | "a required key missing names the key and the variable", "a missing required key stops it", "a bad value stops it" | `required_and_secret_keys`, `a_bad_value_names_its_variable` | `run.sh`: "missing required config key stops the boot naming NOTES_API_TOKEN" |
| B2.2 | A secret value MUST resolve environment first, then the age file, then the plain file, and MUST NOT print (repr, string, debug form). | `test_chain_env_then_age_then_plain`, `test_secret_never_prints` | "chains env, then the age file, then the plain file", "a secret never prints" | `the_secrets_chain`, `required_and_secret_keys` | — |
| B2.3 | A dotenv file MUST parse as Go's loader parses it. | `test_dotenv_parse_matches_go` | "parses dotenv like Go" | `dotenv_as_go_parses_it` | — |
| B2.4 | A service the manifest does not list, a missing method, a service registered twice and a plugin hook without a handler MUST stop the boot. | `test_registering_a_service_the_manifest_does_not_list_is_refused`, `test_missing_method_stops_registration`, `test_unknown_or_duplicate_service`, `test_a_plugin_hook_without_a_handler_stops_the_boot` | "registering a service the manifest does not list is refused", "a missing method stops it", "an unknown or duplicate service", "a plugin hook without a handler stops it" | `a_service_the_manifest_does_not_list_is_refused`, `the_boot_refuses` | — |
| B2.5 | A bad internal-TLS setting or an unreadable CA MUST stop the boot, and a client MUST trust only the configured CA (the system roots without one, as Go). | `test_bad_internal_tls_stops_the_boot`, `test_client_trusts_only_the_configured_ca`, `test_client_without_a_ca_uses_the_system_roots_like_go`, `test_mutual_tls_round_trip` | "a bad internal TLS value stops the start", "a client trusts only the configured CA", "without a CA a client uses the system roots, like Go", "mutual TLS end to end: the tier, the probe, and a client without a pair" | **no test** | — |

## B3. Serving and error mapping

**Purpose.** Serve each registered method through the SDK's middleware (context, span, emit,
error mapping) over the wire and through the in-process `self` channel alike.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B3.1 | A handler's methods MUST be found by the exact RPC name (`CreateNote`, not `create_note`/`createNote`). | `test_snake_case_is_not_the_rpc_name` | "camelCase is not the RPC name" | — (the generated tonic trait names them) | — |
| B3.2 | A unary or client-streaming method MUST be asynchronous and a server-streaming one an async generator: Python refuses anything else at registration; TypeScript refuses a function of the wrong declared kind at registration and checks what a plain function (a decorator's or proxy's wrapper) returns on each call — a promise, or an async iterable — answering INTERNAL otherwise. | `test_sync_method_is_refused`, `test_server_streaming_is_served_and_cannot_emit` | "a method that is not async answers INTERNAL on its call; an async generator is refused", "a wrapped method is served; one that returns no promise or stream answers INTERNAL" | — (the trait's signatures) | — |
| B3.3 | An unexpected exception or panic MUST answer INTERNAL `"<method>: internal error"`, its text reported and never sent to the caller. | `test_an_unexpected_exception_is_internal_and_leaks_nothing` | "an unexpected error is INTERNAL and leaks nothing", "a handler that throws something unprintable still answers INTERNAL, traced or not" | `the_tier_over_the_wire` (the `panic` cases) | — |
| B3.4 | A `user_error` / `userError` refusal (Go's `grpcerr.User`) MUST leave prefixed with the method (Go's operator prefix), its `w17.ErrorDetail` intact. | `test_error_detail_and_operator_prefix` | "an error detail and the operator's prefix" | `user_error_carries_the_detail_and_takes_the_method_prefix`, `the_tier_over_the_wire` | `TestErrorDetail` |
| B3.5 | A handler's own `UNAVAILABLE` MUST go out after response headers carrying `w17-answered`, so a w17 client does not run the handler again. | `test_a_handlers_unavailable_is_answered_and_not_replayed` | "a handler's UNAVAILABLE is answered after headers and not replayed" | `the_tier_over_the_wire` | — |
| B3.6 | Every method shape MUST be served, and an emit or invalidate on a streaming method MUST stop the registration. | `test_server_streaming_is_served_and_cannot_emit` | "every kind is served, and none can emit" | **no test** (`Registry` refuses it; `the_tier_over_the_wire` serves client and server streams) | — |
| B3.7 | A served method MUST refuse a received message past 4 MiB with RESOURCE_EXHAUSTED before buffering it (grpc-go's limit): Python reads the length prefix through `_grpclib.bound_received`; TypeScript has grpc-js's default receive limit; Rust's emitting methods read the request through a 4 MiB bound (the generated server bounds the rest). | `test_a_request_message_past_4_mib_is_refused_before_it_is_buffered` | **no test** (grpc-js's default) | `an_emitting_methods_request_past_the_message_limit_is_refused` | — |
| B3.8 | An emitting method's request MUST be read within the call's deadline, and an OK call whose request or response frame cannot be read (a compressed or truncated frame) MUST report that its event was not published, never skip it in silence. | — (the request is decoded by grpclib) | — (the request is decoded by grpc-js) | `an_emitting_methods_request_body_is_bound_by_the_deadline`, `event_frames_name_what_cannot_be_read` | — |
| B3.9 | An RPC MUST stay callable on the served object whatever it is named, including a name the object itself uses (`service`, `paths`, `methodImpls`, `_methods`): the RPC wins over the member, and the SDK's own reads (the served paths, the service name, the handlers it serves) never go through a name an RPC can take. | `test_an_rpc_named_like_a_member_of_the_served_object_is_still_its_rpc` | "is still the RPC, and the registry still serves every path" | — (the generated tonic trait names the methods) | — |

**Deliberate limits.**
- Python's client side (a response from storage or the companion) has no receive limit:
  grpclib offers no seam there, and the peers are tiers of the same deployment.
- No SDK compresses a message or accepts a compressed one.

## B4. Context: deadline and cancellation

**Purpose.** One immutable request context carrying the incoming metadata, the deadline, the
cancellation and the transaction, which every call a handler makes is built from.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B4.1 | The caller's deadline MUST reach storage and end the call `DEADLINE_EXCEEDED` when it passes. | `test_deadline_propagates_and_expires` | "the deadline propagates and expires", "a passed deadline reads as the deadline in the handler, not as a cancel" | `the_tier_over_the_wire` | `TestDeadline` |
| B4.2 | `err()` MUST keep the first cause, as Go's `ctx.Err()` does: a cancel before the deadline stays "canceled" after the deadline passes, and a context cancelled after its deadline passed (the server ending a call that ran out of time) reads "deadline exceeded". | `test_a_cancel_before_the_deadline_stays_a_cancel_after_it_passes` | "a cancel before the deadline stays a cancel after it passes, as Go keeps the first", "a parent's deadline reaches a child cancelled with it" | `a_cancel_before_the_deadline_stays_a_cancel_after_it_passes` | — |
| B4.3 | `without_cancel` MUST keep the metadata and drop the deadline and the cancellation; a child's cancel MUST NOT reach its parent. | `test_rollback_is_detached_from_a_cancelled_caller` | "deadline, cancel and withoutCancel" | `deadlines_cancellation_and_without_cancel` | — |

## B5. Distributed transactions

**Purpose.** `distx.run` / `begin` against the storage tier's coordinator, with Go's
semantics: one root, joined nested runs, a detached and bounded rollback, the outcome probe
settled from the coordinator's ended record, a busy commit that keeps its parked work.

**Shares.** The routing headers `w17-tx-id` and `w17-conn-id` (the storage proxy's, data.md
D5.15–D5.16) on every storage call made with the transaction's context.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B5.1 | `run` MUST commit when the function returns and roll back when it fails, re-raising its error, which names a rollback that failed too. | `test_run_commits_and_returns_the_result`, `test_run_rolls_back_and_reraises`, `test_run_names_a_failed_rollback_on_the_functions_error` | "commits and returns the result", "rolls back and rethrows", "names a failed rollback on the function's error" | `the_tier_over_the_wire` | `TestRollbackDropsWritesEventsAndOnCommit` |
| B5.2 | The rollback MUST be detached from the caller's cancellation and deadline: a caller that hangs up or runs out of time mid-transaction leaves no open transaction (Rust: a dropped handler future rolls back through its drop guard, data.md D3.13). | `test_rollback_is_detached_from_a_cancelled_caller` | "the rollback is detached from a cancelled caller" | `the_tier_over_the_wire` (the `hang` case) | `TestACallerDeadlineInsideATransactionRollsItBack` |
| B5.3 | A caller whose context is done when the function returns MUST get no commit: the transaction is rolled back and the refusal names a rollback that failed too ("rollback also failed: …"), as Go's `Run`. | `test_a_done_context_refuses_to_commit`, `test_a_done_context_names_a_failed_rollback` | "a done context refuses to commit", "a done context names a failed rollback" | `the_tier_over_the_wire` (the `done` case) | — |
| B5.4 | A nested run MUST join the open transaction (one begin, one commit); a joined rollback MUST make the root roll back and answer rollback-only; a begin on another connection or at another explicit isolation MUST be refused. | `test_nested_run_joins_one_transaction`, `test_joined_rollback_makes_the_root_rollback_only`, `test_nested_mismatch`, `test_nested_same_isolation_or_unspecified_joins` | "a nested run joins one transaction", "a joined rollback makes the root rollback-only", "the same isolation, or none, joins" | `the_tier_over_the_wire` | `TestNestedTransactionHoldsEventsUntilCommit`, `TestRollbackOnly`, `TestNestedMismatch` |
| B5.5 | The routing headers MUST be set, never appended: the Begin response's `w17-conn-id` is echoed, and a stale one is removed when there is none. | `test_conn_id_is_echoed_and_headers_are_set_not_appended`, `test_no_conn_id_removes_a_stale_one` | "echoes the conn id and sets the headers, never appends", "no conn id removes a stale one" | `the_tier_over_the_wire` | `TestHeaderForwarding` |
| B5.6 | A second commit or rollback on a finished root MUST be refused without an RPC; a failed attempt MUST NOT use the handle up. | `test_handle_finished`, `test_a_failed_attempt_does_not_use_the_handle_up` | "is finished after one commit", "a failed attempt does not use it up" | **no test** | `TestHandleFinished` |
| B5.7 | A commit that failed in transport MUST be probed with a detached rollback: rolled back, it is an ordinary failure; gone, it is settled from the coordinator's ended detail when its `NOT_FOUND` carries one (B5.9); gone without it, the outcome is unknown, and none of the parked work runs. | `test_commit_lost_in_transport_then_rolled_back_is_an_ordinary_failure`, `test_commit_outcome_unknown`, `test_cancel_mid_commit_with_unknown_outcome_uses_the_handle_up` | "a commit lost in transport, then rolled back, is an ordinary failure", "a commit of unknown outcome runs none of the parked work", "a caller cancelled mid-commit with an unknown outcome uses the handle up" | `the_tier_over_the_wire` (the `COMMIT_UNAVAILABLE` cases; data.md D3.14) | `TestCommitOutcomeUnknown` (the coordinator answers without the ended detail) |
| B5.8 | A bidirectional-streaming method MUST NOT open a transaction: `begin` and `run` answer FAILED_PRECONDITION before any coordinator call, as Go does. | `test_a_bidi_method_cannot_open_a_transaction` | "a bidi method cannot open a transaction" | **no test** (`distx::begin` checks `Ctx::is_bidi`) | — |
| B5.9 | The settling rollback's `NOT_FOUND` with the coordinator's ended detail (`google.rpc.ErrorInfo{w17.distx, W17_TX_ENDED, ended}`, data.md D5.17) MUST settle the commit, as Go's (data.md D3.16): `committed` → the commit succeeds and the parked work runs (also for a caller cancelled mid-commit); `not_committed` → an ordinary failure, the parked work dropped. | `test_a_lost_commit_reply_settled_as_committed_runs_the_parked_work`, `test_a_lost_commit_reply_settled_as_not_committed_is_an_ordinary_failure`, `test_cancel_mid_commit_settled_as_committed_still_runs_the_parked_work` | "a lost commit reply settled as committed runs the parked work", "a lost commit reply settled as not committed is an ordinary failure" | `a_lost_commit_reply_settled_as_committed_runs_the_parked_work`, `a_lost_commit_reply_settled_as_not_committed_is_an_ordinary_failure` (`src/tests/distx.rs`) | `TestALostCommitReplyIsSettledAsCommitted` |
| B5.10 | A commit refused with `FAILED_PRECONDITION` (a call inside the transaction still holds it) MUST keep the parked work for the retry on the same handle (data.md D3.9), and `run` MUST roll such a transaction back before it reports the failure (data.md D3.15). | `test_a_busy_commit_keeps_the_parked_work_for_the_retry`, `test_run_rolls_back_a_busy_commit` | "a busy commit keeps the parked work for the retry", "run rolls back a busy commit" | `a_busy_commit_keeps_the_parked_work_for_the_retry`, `run_rolls_back_a_busy_commit` | — |
| B5.11 | A rollback answered `NOT_FOUND` with `ended=not_committed` MUST succeed (the transaction already ended the way it asked), so `run` notes no "rollback also failed"; `ended=committed` MUST be an error saying the transaction was already committed (data.md D3.17). | `test_rollback_of_a_transaction_that_ended_without_committing_is_done`, `test_run_does_not_note_a_rollback_failure_for_an_already_ended_transaction`, `test_rollback_of_a_committed_transaction_names_it` | "a rollback of a transaction that ended without committing is done", "run notes no rollback failure for an already ended transaction", "a rollback of a committed transaction names it" | `a_rollback_of_a_transaction_that_ended_without_committing_is_done`, `a_rollback_of_a_committed_transaction_names_it` | — |
| B5.12 | Every rollback sent on a detached context (the handle's rollback, the rollback-only commit, `run`'s rollback, Rust's drop guard) MUST be bounded by its own wait, 30 s, Go's (data.md D3.3): a coordinator that accepted the call and stalls cannot hold the caller forever. | `test_a_detached_rollback_is_bounded`, `test_the_rollback_bound_is_the_finish_wait` | "a detached rollback is bounded (…)", "the rollback bound is the finish wait" | `a_detached_rollback_is_bounded_*`, `the_rollback_bound_is_the_finish_wait` | — |

## B6. Work after commit

**Purpose.** `on_commit` / `onCommit`: a side effect that must not outrun the write it
describes; the event middleware parks its publish the same way.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B6.1 | Inside a transaction the work MUST run in order after the root commits and never after a rollback; inside a joined run it waits for the OUTER commit. | `test_on_commit_order_and_discard`, `test_on_commit_in_a_joined_run_waits_for_the_outer_commit` | "runs in order after the commit, never after a rollback", "in a joined run waits for the outer commit" | `parked_work_runs_after_commit_and_never_after_rollback`, `the_tier_over_the_wire` | `TestOnCommitRunsAfterCommit`, `TestRollbackDropsWritesEventsAndOnCommit` |
| B6.2 | Outside a transaction, or after its commit, the work MUST run before `on_commit` returns and its failure MUST reach the caller (Rust: `Err` with a `HookError` — `Failed` or `Panicked`), as Go's `OnCommitE` returns it. | `test_on_commit_outside_a_transaction_runs_now`, `test_after_the_transaction_ended` | "outside a transaction runs now", "after the transaction ended" | `on_commit_outside_a_transaction_runs_now_and_returns_its_failure` | — |
| B6.3 | A failure (or panic) of parked work MUST be reported per piece and never fail the committed call; the pieces after it still run. | `test_on_commit_failure_after_commit_does_not_fail_the_commit`, `test_one_hook_cannot_stop_the_rest`, `test_a_hooks_own_cancellation_is_still_caught_per_hook` | "a failure after the commit does not fail the commit", "one hook cannot stop the rest; each failure is reported", "each hook's failure is caught on its own" | `the_tier_over_the_wire` (the `panic-hook` case; data.md D6.5) | — |
| B6.4 | Parked work MUST NOT be cut off by the caller's cancellation, and the drain MUST wait for it (B10). | `test_a_cancelled_caller_does_not_cut_off_the_parked_work`, `test_drain_waits_for_work_that_outlived_its_request` | "a cancelled caller does not cut off the parked work", "the drain waits for work that outlived its request" | `the_drain_sends_goaway_and_lets_the_call_in_flight_finish` | — |

**Deliberate limits.**
- At-most-once, as in Go (data.md D6): a crash between the commit and the work loses it.

## B7. Events

**Purpose.** Build Go's envelope for an emitting method from its request and response, and
publish it after success (parked until commit inside a transaction) to the channel's bus.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B7.1 | The envelope MUST be Go's shape (field numbers, the payload bindings, `metadata` field 50001) and readable by Go's subscriber. | `test_envelope_is_the_go_shape`, `test_payload_from_an_unset_submessage_reads_zero` | "is Go's shape", "is written in field-number order, as Go marshals it", "a payload read through an unset submessage reads zero" | `the_envelope_is_built_from_request_and_response`, `a_binding_reads_nested_oneof_repeated_map_optional_and_enum_fields` | `TestEventAfterSuccessCarriesTheRequestMetadata` |
| B7.2 | The envelope's metadata MUST carry the request's application keys and never a credential (`authorization`, cookies, a DPoP proof (`dpop`, also `grpcgateway-dpop`), API keys, secret-named keys) or a transaction key (`w17-tx-id`, `w17-conn-id`); a gateway-owned key keeps its first value, any other its last. | `test_credentials_are_stripped`, `test_a_dpop_proof_never_rides_an_envelope`, `test_tx_keys_never_ride_an_envelope`, `test_metadata_first_for_gateway_owned_last_for_others` | "a DPoP proof (%s) never rides an envelope", "transaction keys never ride an envelope", "gateway-owned keys keep their first value, the others their last" | `credential_keys`, `a_dpop_proof_is_a_credential`, `context_data_as_go_flattens_it` | `TestEventAfterSuccessCarriesTheRequestMetadata` |
| B7.3 | An event MUST leave only after success, through `self` too; a direct call on the handler object skips it (Go's rule); a rolled-back transaction drops it; nested emits wait for the root commit. | `test_emit_after_success_and_through_self`, `test_direct_call_skips_the_emit_self_does_not`, `test_rolled_back_transaction_drops_its_events`, `test_nested_emits_wait_for_the_root_commit` | "emits after success, through self too", "a direct call skips the emit; self does not", "a rolled-back transaction drops its events", "nested emits wait for the root commit" | `the_tier_over_the_wire` | `TestNestedTransactionHoldsEventsUntilCommit`, `TestRollbackDropsWritesEventsAndOnCommit` |
| B7.4 | The NATS and Redis publishers MUST write what Go's write (stream, subject, entry fields, the domain stamp), each channel only to its declared bus, and a publish MUST never fail the call (bounded by the publish timeout). | `test_nats_publisher_stream_and_subject_are_gos`, `test_redis_publisher_writes_what_go_writes`, `test_router_sends_each_channel_to_its_declared_bus_only`, `test_fire_never_raises`, `test_a_hanging_broker_is_bounded_by_the_publish_timeout` | "the stream and the subject are Go's", "writes what Go writes", "each channel goes to its declared bus only", "fire never throws", "a hanging broker is bounded by the publish timeout" | `nats_publish_carries_the_domain_header`, `redis_entry_carries_the_domain_field`, `the_router_sends_each_channel_to_its_bus` | `TestEventAfterSuccessCarriesTheRequestMetadata` |
| B7.5 | Invalidate events MUST be bare and carry the request's labels. | `test_invalidate_events_are_bare_and_labelled` | "invalidate events are bare and labelled" | `invalidates_carry_the_labels` | — |
| B7.6 | A method reached over the wire inside a transaction another process runs (incoming `w17-tx-id`, no in-process scope) MUST hold its events until that transaction commits, as Go's `distx.RemoteCommits` does: it registers a wait with the coordinator's `W17TransactionOutcome.Await` before it answers (only `w17-conn-id` forwarded, the first answer within 10 s), publishes once on COMMITTED, drops on NOT_COMMITTED and publishes nothing for a commit refused while a call holds the transaction (its retry publishes once). A coordinator without the service publishes now and is reported; an unknown transaction, no answer in time or a cut stream drops and is reported; a tier with no coordinator publishes now. The wait is drained at shutdown like other after-commit work, and a wait the drain gives up on is cancelled before the dispatcher closes (it reports the drop and never publishes). | `test_remote_emit_waits_for_the_callers_commit`, `test_remote_emit_dropped_on_rollback`, `test_remote_emit_published_once_when_a_busy_commit_is_retried`, `test_remote_emit_echoes_only_the_conn_id_on_the_wait`, `test_remote_emit_with_a_coordinator_without_the_outcome_service_goes_out_now`, `test_remote_emit_unknown_transaction_is_dropped_and_reported`, `test_remote_emit_wait_is_drained_like_other_after_commit_work` | "publishes its event once, when that transaction commits, and not before", "drops its event when that transaction rolls back, silently", "a commit refused while a call holds the transaction publishes nothing; the retried commit publishes once", "echoes only the request's w17-conn-id on the Await call", "a coordinator without W17TransactionOutcome: published now, reported", "an id the coordinator does not know drops it, reported", "a wait the shutdown drain abandons is cancelled: it reports the drop and never publishes" | `remote_emit_published_once_after_the_callers_commit`, `remote_emit_nothing_after_the_callers_rollback`, `remote_emit_a_busy_commit_retried_is_announced_once`, `remote_emit_echoes_only_the_routing_token`, `remote_emit_a_coordinator_without_the_outcome_service_announces_now_and_says_so`, `remote_emit_an_unknown_transaction_is_dropped_and_said`, `remote_emit_a_wait_the_shutdown_abandons_stops_and_never_publishes` | `TestARemoteTransactionHoldsTheEventUntilItCommits` (py, ts), `TestARemoteTransactionHoldsTheCalleesEventUntilItsCommit` (rs) |

**Deliberate limits.**
- The envelope's `metadata` is the incoming request's metadata as each gRPC library hands it to
  the server, filtered: no transport key (`:`-pseudo-headers, `content-type`, `user-agent`,
  `te`, `host`, `grpc-*` — each library hands a server a different set, and an in-process Go
  call none), no credential, no transaction key, no empty scope or label; `x-w17-host` and
  `x-w17-audience` trimmed as their readers read them (report 01a280aa-0c94). What a library
  adds beyond those (Rust's `accept-encoding`) may still differ; the application keys — the
  principal, the labels, `x-w17-*`, the author's own — are the same in all four.

## B8. Principal relay and page position

**Purpose.** Relay the gateway-verified principal to every outgoing call, exactly Go's
`isRelayedKey` set, and relay a business method's page position from one forwarded storage
call.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B8.1 | Exactly the gateway's stamps MUST be relayed (`x-w17-user`, `-data-scope`, `-device`, `-dpop-jkt`, `-audience`, `-membership-kinds`, `-org-from`, `-host`, `-rest-prefix`, `-principal-kind`, `-client-addr`, `x-w17-scope-*`, `w17-label-*`), the whole set replacing the outgoing one with every value kept; nothing without an incoming principal. | `test_forward_relays_exactly_the_gateway_stamps`, `test_forward_replaces_the_whole_relayed_set_and_keeps_other_outgoing_keys`, `test_forward_keeps_every_value_of_a_multivalued_key`, `test_forward_without_incoming_principal_returns_ctx_unchanged` | "relays exactly the gateway stamps", "replaces the whole relayed set and keeps other outgoing keys", "keeps every value of a multivalued key", "without an incoming principal returns ctx unchanged" | `the_relay_replaces_the_outgoing_principal` | `TestHeaderForwarding` |
| B8.2 | The principal readers MUST fail closed (no principal, a malformed envelope, a device id that is not exactly one value); `act_as` MUST replace the principal on both sides and refuse malformed input. | `test_device_id_needs_exactly_one_value`, `test_act_as_replaces_the_principal_on_both_sides`, `test_act_as_refuses_malformed_input` | "deviceId needs exactly one value", "replaces the principal on both sides", "refuses malformed input (%j)" | `principal_readers_fail_closed`, `act_as_stamps_the_outgoing_side_only` | `TestPrincipalReadersAndConfig` |
| B8.4 | In a domain with more than one realm (an `AuthResp` per realm, `auth` + `admin_auth`), the readers that decode the envelope for its user id (`user_id` without a `user_id` scope, `act_as`) MUST work through every realm's type and refuse an envelope the types read as different users. Python and TypeScript take the type from the caller (`user_id(ctx, dst)`, `act_as` reads the message it is given); Rust resolves every `AuthResp` at boot. | — (the caller names the type) | — (the caller names the type) | `act_as_and_user_id_with_two_realms` | — |
| B8.3 | `paging.forward` MUST copy the page request onto the one forwarded call as a set, and only that call's page position MUST answer as the method's own. | `test_paging_forward_copies_incoming_onto_outgoing_only`, `test_paging_forward_replaces_stale_outgoing_as_a_set`, `test_paging_forward_reaches_the_one_call`, `test_paging_forward_relays_the_page_position` | "copies incoming onto outgoing only", "replaces stale outgoing keys as a set", "paging.forward reaches the one call", "paging.forward relays the page position" | `paging_is_forwarded_as_one_set` | `TestPagingThroughABusinessMethod` |

## B9. Clients of storage and of the tier itself

**Purpose.** Call storage (and the tier's own services through `self`) with the context's
deadline, principal and transaction, and retry only what never reached a server.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B9.1 | A trailers-only `UNAVAILABLE` MUST be retried (three attempts); a status after response headers MUST NOT be (gRPC A6). | `test_client_retries_unavailable_three_times`, `test_a_handlers_unavailable_is_answered_and_not_replayed` | "the client retries a trailers-only UNAVAILABLE, three attempts", "a handler's UNAVAILABLE is answered after headers and not replayed" | `the_tier_over_the_wire` (data.md D3.14) | — |
| B9.2 | A call on a done context MUST be refused before it is sent; a request without a context MUST be refused (Rust: FAILED_PRECONDITION). | `test_client_refuses_a_done_context` | "the client refuses a done context", "cancelling the context cancels the call" | `the_tier_over_the_wire` | — |
| B9.3 | Unreachable storage MUST answer `UNAVAILABLE`; `self` MUST hand the callee the caller's context unchanged. | `test_unreachable_storage_is_unavailable`, `test_self_hands_the_callee_the_callers_context_unchanged` | "unreachable storage is UNAVAILABLE", "hands the callee the caller's context unchanged" | `the_tier_over_the_wire` | — |
| B9.4 | A bidirectional-streaming call MUST send its request before it reads a reply (Python: grpclib refuses a read before the request). | `test_a_bidi_method_cannot_open_a_transaction` (drives the SDK's bidi client) | "every kind is served, and none can emit" | **no test** | — |

## B10. Drain

**Purpose.** On SIGTERM: refuse new calls `UNAVAILABLE`, let calls in flight and the work after
commit they started finish within one budget (the manifest's `shutdown_timeout_seconds`), then
close the channels and the bus.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B10.1 | A draining server MUST refuse a new call `UNAVAILABLE` and let the calls in flight finish. | `test_draining_refuses_new_calls`, `test_the_drain_waits_for_in_flight_calls` | "draining refuses new calls", "the drain waits for in-flight calls" | `the_drain_sends_goaway_and_lets_the_call_in_flight_finish` | — |
| B10.2 | The drain MUST wait for work after commit that outlived its request, including work that starts while it waits, before the bus closes, and the whole drain MUST stay within one budget. | `test_drain_waits_for_work_that_outlived_its_request`, `test_drain_waits_for_work_that_starts_while_it_waits`, `test_shutdown_drains_work_started_by_closing_the_server_before_closing_the_bus`, `test_the_whole_drain_stays_within_one_budget` | "the drain waits for work that outlived its request", "the drain waits for work that starts while it waits", "the drain waits for work the server's close started, before the bus closes", "the whole drain stays within one budget, however much of it hangs" | **no test** | — |

## B11. Business companion clients

**Purpose.** Reach the egress clients and file stores the business companion serves, without
the storage transaction or the page position.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B11.1 | A companion call MUST relay the principal and MUST NOT carry `w17-tx-id`, `w17-conn-id` or `x-w17-paging-*`; it MUST NOT be retried. | `test_companion_pairs_strip_the_transaction_and_paging_headers`, `test_egress_call_relays_the_principal_and_nothing_transactional`, `test_the_companion_connection_does_not_retry` | "the companion metadata loses the transaction and paging headers", "an egress call relays the principal and nothing transactional", "the companion connection does not retry" | **no test** | `TestCompanionEgressCall` |
| B11.2 | An egress error MUST pass through with its `ErrorInfo`; the caller's deadline MUST reach the upstream. | `test_egress_errors_pass_through_with_their_error_info` | "egress errors pass through with their ErrorInfo" | **no test** | `TestCompanionEgressErrorPassesThrough`, `TestCompanionEgressDeadline` |
| B11.3 | A file put MUST re-chunk its body and send the end marker only after the whole body; a body that fails or stalls MUST store nothing. | `test_file_round_trip`, `test_put_bodies_are_rechunked`, `test_put_refusals` | "a file round trip", "put bodies are re-chunked", "put refusals" | `a_put_is_header_64k_chunks_and_the_end`, `a_failed_body_never_sends_the_end` | `TestCompanionFileRoundTrip`, `TestCompanionFileRefusals`, `TestCompanionFailedBodyStoresNothing`, `TestCompanionStalledBodyStoresNothing` |
| B11.4 | A file call the SDK refuses before sending anything (an unknown or ambiguous field, a field stored on another connection, a put or delete on a connection the gateway writes) MUST answer `FAILED_PRECONDITION` when the handler lets it through — the Rust tier's `files::Error::Refused` and the companion's own refusal (data.md D18.2) — never a panic answered INTERNAL. Python's `FileRefusedError` is also the `KeyError` / `PermissionError` it was; TypeScript's is a `StatusError`. | `test_a_refused_file_call_answers_failed_precondition` | "a refused file call answers FAILED_PRECONDITION, not a panic" | **no test** (`files::Error::Refused` converts to `Status::failed_precondition`) | — |
| B11.5 | A `companion.stores` section MUST be accepted and refused exactly as the Go companion does (data.md D20.5): the section and `"stores"` in `requires` together, the service, store kinds and eviction, aliases on declared stores of their kind, placements only on object aliases the tier writes, each placement's `bucket_path` under its alias's `path` (both normalised as Go's `storage.ObjectPath` — surrounding whitespace, then a leading or trailing `/` ignored; at least one segment, none empty, `.` or `..`, none with NUL, a backslash or another byte below 0x20 or 0x7F; equal to the alias's path or below it at a `/`, checked after the alias is found and writable; the refusal names both paths normalised, and an alias whose own path is malformed is refused as `stores.aliases: <key>: …`), no store name or alias key starting with `w17` (any case). | `test_stores_section_is_read`, `test_stores_and_requires_go_together`, `test_stores_refusals_match_the_go_companion`, `test_stores_placement_under_its_alias_is_accepted`, `test_stores_types_match_the_go_companion`, `test_stores_keys_are_matched_exactly` | "reads the section", "refuses %s", "accepts a placement under its alias: %j" | `the_stores_section_is_read`, `the_stores_section_is_refused_as_go_refuses_it`, `a_placement_under_its_alias_is_accepted`, `stores_is_a_known_feature` | `TestLoadStores` |
| B11.6 | An object alias put MUST send the alias with the field (resolved like a file put, and on this alias) or a name, re-chunk the body and send the end marker only after the whole body; a KV call MUST send the alias and the caller's key. `set` has ONE shape in every SDK — `set(ctx, key, value, <options>)` with exactly two options, `ttl` (seconds, or a `timedelta` / `Duration`) and `no_expiry` (`noExpiry` in TS), excluding each other; neither is the alias's `default_ttl`: py `set(ctx, key, value, *, ttl=None, no_expiry=False)` (keyword-only), ts `set(ctx, key, value, { ttl?: number /* seconds */, noExpiry?: boolean })`, rs `set(&ctx, key, value, SetOptions { ttl, no_expiry })` (`SetOptions::default()`, `SetOptions::ttl(d)`, `SetOptions::no_expiry()`). Go's in-process `KVWriter.Set(ctx, key, value, ttl)` keeps `storage.NoExpiry`. A KV alias's default ttl reads back in the unit `set` takes, absent when the alias has none: py `default_ttl -> timedelta | None`, ts `defaultTtl: number | undefined` (seconds, fractions kept: 1500 ms is 1.5), rs `default_ttl() -> Option<Duration>`. | `test_object_alias_round_trip`, `test_object_put_by_name_and_short_field`, `test_object_failed_body_stores_nothing`, `test_kv_alias_round_trip`, `test_kv_default_ttl_is_a_timedelta_or_none` | "an object round trip by field", "an object put by name, with an iterable body", "a KV round trip", "a ttl in seconds is sent exactly", "the default ttl is in seconds, fractions kept" | `object_alias_calls_send_the_alias`, `a_failed_body_stores_nothing`, `kv_alias_calls_send_the_alias`, `the_default_ttl_is_a_duration_or_none` | `TestRegisterServesStores` (Go host) |
| B11.7 | A store call the SDK refuses MUST send nothing and answer `FAILED_PRECONDITION`: an unknown alias or one of the other kind, a write on an alias the tier only reads, a field placed on another alias, an object name or handle with a backslash or a control character (below 0x20, 0x7F — the companion refuses them too, D19.6), a ttl that is not positive or given with `no_expiry`, an option other than `ttl` / `noExpiry` (ts, `ttlMs` named). A write on an alias the tier only reads MUST be refused as that before its arguments are looked at, so the same bad call (a bad name or handle, a bad ttl) on a reader alias answers the read-only refusal in every SDK. A type error — a positional ttl (py), a value that is not bytes (py, ts), a ttl or `no_expiry` / `noExpiry` of the wrong type (py, ts) — is a programming error: it MUST send nothing and raise the language's `TypeError`. No SDK has a system-level store API. | `test_object_client_side_refusals_send_nothing`, `test_kv_client_side_refusals_send_nothing`, `test_unknown_and_wrong_kind_aliases_are_refused`, `test_object_names_and_handles_refuse_backslash_and_control`, `test_a_reader_alias_refuses_a_write_before_its_arguments` | "object refusals send nothing", "KV refusals", "unknown and wrong-kind aliases are refused naming the known ones", "a refused store call answers FAILED_PRECONDITION", "an object name or handle with a backslash or a control character is refused, sending nothing", "a reader alias refuses a write before looking at its arguments" | `aliases_are_opened_by_key_and_kind`, `an_object_alias_refuses_before_sending`, `a_kv_alias_refuses_before_sending`, `an_object_alias_refuses_a_backslash_or_a_control_character`, `a_reader_alias_refuses_a_write_before_its_arguments` | — |

**Deliberate limits.**
- The conformance suite proves the drain (B10) and a streaming method's refusals (B3.6, B5.8)
  per language only, through the unit tests above; it has no SIGTERM case. Its one streaming
  method (`Relay`, bidi) is there for the system events (B12.4).

## B12. System events

**Purpose.** Record every call the tier serves as ONE `w17.sysevents.SystemEvent`, exactly as
Go's recorder (`go/lib/sysevents`) records it, and write the batches to the domain's broker,
where Go's subscriber (`go/lib/sysevents/subscriber`: telemetry, marketing, audit) reads them
whatever language wrote them. The request path only hands the call's references (the request
and response messages — Rust: their gRPC frames —, the incoming metadata, the trace, the timing;
a stream's message counts) to one in-process queue; the encoding, the metadata filter and the
batching happen in the background writer.

**Redacted at the source.** Everything written to the stream goes through the compiler's
redaction plans: per message type, the fields left out (`sensitive` by label or type, and the
fields a credential travels in). Go links them as `_redact.pb.go`; a Python, TypeScript or
Rust tier gets the same plans in its manifest's `redaction` section, which the runtime
registers into the SDK's process-wide set at boot (`redact.DEFAULT` / `redact.defaultSet` /
`redact::register`). A unary call's request — and its response, when it succeeded — is encoded
through that set exactly as Go's `redact.Set.Append` encodes it: nothing for a type without a
plan (deny by default); at any depth no skipped field, no `Any` / `Struct` / `Value` /
`ListValue`, no nested message of a type without a plan (a list of them left out whole, a map
entry keeping its key with an empty value), no unknown field, no extension; a plain well-known
type written whole. A manifest without the section (codegen before 0.3, or a run that did not
know the credential fields) has no plans, and the tier writes no bodies. The repository's
`testdata/redact` vectors hold the four encoders together.

**What is recorded (0.4).** Go's recorder keeps a body only where a reader of it is declared:
an edge call's for its purpose, an inner call's unless the process running the domain's
subscriber declared that no consumer reads it (`sysevents.DeclareBodyReads`), each cut to the
record's 64 KiB ceiling (`SystemEvent.omitted`, `.truncated`). A Python, TypeScript or Rust
tier never runs the subscriber, so no declaration reaches it: it records every unary body, the
safe default, and needs no change; the subscriber reads its events as before.

**Configuration.** The broker is the manifest's: `events.nats.dsn_env` (NATS, or the Service
Bus connection string in its place), else `events.redis_streams.dsn_env`, each resolved
through the secrets chain, on a connection of the recorder's own. The service name is the
manifest's optional `system_events.service`, else its `bundle`. The environment is Go's
`ConfigFromEnv`: `W17_SYSEVENTS` (`on`/`off`, default on), `W17_SYSEVENTS_OVERLOAD`
(`drop`/`slow`, default drop), `W17_SYSEVENTS_HARD_MAX` (65536), `W17_SYSEVENTS_START_THROTTLE`
(half the hard max), `W17_SYSEVENTS_BATCH_BYTES` (256 KiB of encoded events, counted before any compression), `W17_SYSEVENTS_BATCH_WAIT` (a Go
duration, `1s`), `W17_SYSEVENTS_QUEUES` (1), `W17_SYSEVENTS_METRICS_INTERVAL` (a Go duration,
`15s`; `off` writes no snapshot), and `W17_ENV` / `W17_SERVICE_VERSION` stamped on every batch.

**Telemetry without OpenTelemetry (0.3).** A manifest codegen 0.3 wrote — `format` 2 with
`requires` or `env_legacy`, or format 2 without a companion (0.2 wrote format 2 only with one,
and never those keys) — boots the tier without OpenTelemetry: no tracer or meter provider, no
propagator, no exporter, the `OTEL_*` / `W17_OTEL_*` variables ignored (said once). Python
imports no `opentelemetry` module and TypeScript no `@opentelemetry/*` package (both load them
lazily, only on the pre-0.3 path; the packages stay dependencies, so an install does not
change); Rust keeps the crates linked but builds and installs nothing of the SDK (no cargo
feature). The trace context is the system events' and the metrics are the `KIND_METRICS`
snapshots. An older manifest keeps OpenTelemetry as it was, with the in-process registry
mirrored onto its meter provider.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B12.1 | Every served call MUST be one `SystemEvent` (origin `business`) in a `SystemEvents` batch (`service`, the host name as `instance`) written to channel `w17-system`, topic `sysevents.<service>`, stamped with the manifest's domain, on a stream kept 24 hours (Go's `StreamMaxAge`); Go's subscriber MUST read it and name its method. | `test_one_unary_call_is_one_event`, `test_open_stream_shares_one_recorder_per_broker` | "a unary call: no bodies, the caller's trace continued, storage its child", "open: off, no broker, and one queue per process" | `the_middleware_records_unary_calls_and_streams` | `TestSystemEventUnaryTraced`, `TestSystemEventRoot` |
| B12.2 | The type id MUST be Go's `TypeID`: FNV-1a 64 of `/pkg.Service/Method` (the vectors of `TestTypeID_Vectors`). | `test_type_id_matches_go` | "are FNV-1a 64 of the full method, as Go's TypeID" | `type_ids_are_go_fnv1a_64` | every `TestSystemEvent*` |
| B12.3 | The trace MUST continue an incoming W3C `traceparent` (its trace id, its span as the parent, its flags) and start a new sampled trace without one (or with a malformed one, Go's `ParseTraceparent` rules); every call MUST have its own span id, and the handler's own calls MUST carry `traceparent` naming it (OpenTelemetry's propagator, when it is on, sends its own). | `test_parse_traceparent`, `test_new_trace_continues_or_starts_one`, `test_a_served_tier_records_unary_and_streaming_calls` | "parses W3C traceparent as Go does", "continues the caller's trace with a span of its own, or starts a root", "a root call, and the handler reads its trace" | `traceparent_parses_as_go_does`, `a_call_continues_the_callers_trace_or_starts_one`, `the_event_carries_the_filtered_metadata_and_the_trace` | `TestSystemEventUnaryTraced`, `TestSystemEventRoot` |
| B12.4 | A unary call MUST carry its request and, when it succeeded, its response, each encoded through the redaction plans (B12.12); every call MUST carry the code and status message its caller received (a deadline or cancel included); a streaming call (server, client or bidi) MUST be `KIND_STREAM` with the messages received and sent and no bodies; the metadata MUST be the incoming metadata filtered as an envelope's (B7.2). | `test_one_unary_call_is_one_event`, `test_a_failed_call_carries_its_status_and_no_response`, `test_a_served_tier_records_unary_and_streaming_calls`, `test_a_call_cut_off_by_its_deadline_records_it` | "a unary call: …", "a failed call: the code and message the caller got, no response", "a bidi stream: KIND_STREAM, the counts, no bodies", "filters the metadata as an event envelope's: no credential, no transaction key" | `the_middleware_records_unary_calls_and_streams`, `grpc_messages_are_counted_across_chunks`, `the_event_carries_the_filtered_metadata_and_the_trace`, `a_call_dropped_unfinished_is_cancelled` | `TestSystemEventUnaryTraced`, `TestSystemEventError`, `TestSystemEventStream` |
| B12.5 | A batch MUST close at `W17_SYSEVENTS_BATCH_BYTES` or `W17_SYSEVENTS_BATCH_WAIT` after its first event; a failed write MUST be retried with backoff (100 ms doubling to 10 s); `W17_SYSEVENTS_QUEUES` MUST split the queue by type id, each queue with its writer. | `test_batches_close_by_size_and_by_time`, `test_close_drains_and_a_stuck_sink_is_abandoned`, `test_queues_split_by_type_id` | "closes a batch at BatchBytes", "closes a batch BatchWait after its first event", "splits the queue by type id", "retries a failed write with backoff" | `a_batch_closes_at_its_size_or_its_wait` | — |
| B12.6 | Under `drop` an event MUST be kept with probability (hard max − depth) / (hard max − start throttle) from the start throttle and dropped at the hard max, the drops counted on the next batch (`SystemEvents.dropped`); under `slow` a call MUST wait for room before its handler, up to 50 ms, and then answer `RESOURCE_EXHAUSTED` without running it (a caller whose deadline ends the wait gets that). | `test_overload_drop_counts_on_the_next_batch`, `test_drop_samples_between_start_and_hard_max`, `test_overload_slow_refuses_before_the_handler`, `test_slow_waits_for_room` | "OverloadDrop: a full queue drops, and the count rides on the next batch", "OverloadSlow: a call waits SlowWait for room, then RESOURCE_EXHAUSTED before its handler", "OverloadSlow at a full queue answers RESOURCE_EXHAUSTED without running the handler" | `a_full_queue_drops_and_the_next_batch_says_so`, `the_slow_overload_refuses_before_the_handler_at_a_full_queue` | — |
| B12.7 | The environment MUST be read as Go's `ConfigFromEnv` reads it (a value that does not parse is logged and takes its default); `W17_SYSEVENTS=off`, or a manifest naming no broker DSN, MUST record nothing and say so once. | `test_config_from_env`, `test_parse_go_duration`, `test_open_stream_is_off_without_a_dsn_or_when_disabled`, `test_manifest_system_events_section` | "reads Go's durations", "reads the W17_SYSEVENTS* environment as Go's ConfigFromEnv", "fills the defaults and clamps as Go's withDefaults", "the manifest's system_events names the service; absent, the bundle does", "open: off, no broker, and one queue per process" | `config_from_env_reads_what_go_reads`, `durations_parse_as_go_parses_them`, `system_events_name_the_service_or_default_to_the_bundle` | `run.sh` (`W17_SYSEVENTS_BATCH_WAIT=200ms`) |
| B12.8 | The drain MUST write what is queued after the calls ended and before the buses close, within the drain budget; what it cannot write in time is counted dropped; after it a call only calls through. | `test_close_drains_and_a_stuck_sink_is_abandoned` | "close writes what is queued; a stuck sink is abandoned at the deadline and counted" | `close_writes_what_is_queued_or_drops_it_at_the_budget` | — |
| B12.9 | The process's in-process metrics (Go's `lib/metrics`: counters, histograms with `DurationBounds`, int gauges, string attributes; the recorder's `w17.sysevents.enqueued`/`dropped`/`batches`/`write_failures` with `service`, Go's names, units and descriptions) MUST be recorded as one cumulative `KIND_METRICS` event (origin `business`, type id 0) every `W17_SYSEVENTS_METRICS_INTERVAL` and once more at the drain, never sampled out by the overload rule (a full queue skips a tick; the drain's snapshot waits for room within the budget); every batch MUST carry `W17_ENV` and `W17_SERVICE_VERSION`. | `test_metrics_every_interval_and_at_close`, `test_metrics_are_not_dropped_by_overload`, `test_config_from_env_metrics_and_build`, `test_metrics.py` | "a snapshot every interval and one more at close, in batches stamped with the build", "a snapshot is not sampled out by the overload rule", "reads the metrics interval, W17_ENV and W17_SERVICE_VERSION", "in-process metrics" | `metrics_every_interval_and_at_close_in_batches_stamped_with_the_build`, `a_metrics_snapshot_is_not_sampled_out_by_the_overload_rule`, `config_from_env_reads_the_metrics_interval_and_the_build`, `a_counter_sums_per_attribute_set_whatever_their_order` | `TestSystemEventMetrics` |
| B12.10 | Each call through the business companion (an egress client, a file store) MUST be one `KIND_CLIENT` event: a child span of the call being served (its trace, its span as the parent; a root without one), its peer the egress client's or the upload connection's name, one attempt, the code and message the caller got (`CANCELLED` for a stream its reader dropped), the upstream HTTP status an egress error carries; the companion MUST receive the outbound span as its `traceparent`. Without an open recorder nothing is recorded; an outbound event is subject to the drop rule whatever the overload mode. | `test_companion_calls_are_outbound_calls_of_the_system_events`, `test_outbound_is_a_child_of_the_call_and_carries_its_trace`, `test_outbound_root_and_without_a_recorder` | "companion calls are outbound calls of the system events", "an outbound call is a child of the call, carrying its trace", "an outbound call without a recorder records nothing; without a parent it is a root" | `an_outbound_call_is_a_child_of_the_call_carrying_its_trace`, `an_outbound_call_without_a_recorder_records_nothing_and_without_a_parent_is_a_root` (the channel: conformance only) | `TestSystemEventClient` |
| B12.11 | A manifest on the 0.3 contract MUST boot without OpenTelemetry (nothing of its SDK built or installed; Python and TypeScript load none of its modules) and an older one MUST keep it, the in-process registry mirrored onto the meter provider. | `test_contract_03_tells_a_manifest_codegen_0_3_wrote`, `test_a_0_3_tier_loads_no_opentelemetry`, `test_a_pre_0_3_tier_mirrors_the_sdk_metrics_onto_the_meter_provider` | "contract03 tells a manifest codegen 0.3 wrote", "loads no OpenTelemetry package" (`otelfree.test.ts`), "traces and metrics reach /v1/traces and /v1/metrics with the headers" | `contract_03_tells_a_manifest_codegen_0_3_wrote`, `a_mirror_takes_every_measurement_of_existing_and_later_instruments` | — (the suite's manifest is on the 0.3 contract) |
| B12.12 | A body MUST be encoded through the process-wide plans the runtime registered from the manifest as Go's `redact.Set.Append` encodes it, and decode to exactly what Go's encoding decodes to for every case of `testdata/redact/vectors.json` (none of a case's `secrets` in it): nothing for a top-level type without a plan or for anything that does not encode; at any depth no skipped field, no `Any`/`Struct`/`Value`/`ListValue`, no nested type without a plan (a list of them left out whole, a map entry keeping its key with an empty value), no unknown field, no extension; the message itself left unchanged. | `test_the_bodies_are_what_go_writes`, `test_encoding_leaves_the_message_alone`, `test_no_plan_no_message_nothing`, `test_bodies_are_redacted_and_an_unplanned_type_is_not_written` | "the bodies are what Go writes", "encoding leaves the message alone", "no plan, nothing; a leading dot is the same name; register replaces a plan", "an unplanned type writes nothing, a skipped field is left out" | `the_bodies_are_what_go_writes`, `encoding_leaves_the_message_alone`, `no_plan_no_bytes_and_register_replaces`, `the_middleware_records_unary_calls_and_streams` | `TestSystemEventUnaryTraced`, `TestSystemEventRoot` (go: `TestVectors`) |

**Deliberate limits.**
- The metadata is filtered exactly as an envelope's is (B7's limit): no transport key.
- Only the methods the registry serves are recorded: the health and reflection services are
  not (Go's interceptor sees every method of its server).
- Every recorder reads the trace context from the `traceparent` header alone (Go's no longer
  falls back to an OpenTelemetry span on the context: since 0.3 the system events own the trace).
- The SDKs make no outbound HTTP call of their own: their `KIND_CLIENT` events are the companion
  calls (whose egress retries and HTTP attempts the companion itself sees), so `attempts` is 1
  and `method` / `url_template` are empty; an author records another outbound call with
  `start_outbound` / `startOutbound`. No SDK serves its registry in the Prometheus text format
  (Go's `metrics.Handler`): the domain's telemetry subscriber exports the snapshots.
- With Sentry on, TypeScript's `@sentry/node` may load OpenTelemetry packages of its own (Sentry's
  internals); the SDK installs none of them as a provider on a 0.3 tier.

## B13. Load reporting

**Purpose.** Report the tier's load as every Go binary reports its own (`go/lib/loadstat`,
started by `bootstrap.Run`), so a Go gateway's adaptive limit whose target is the tier backs
off a saturated one. Every second the runtime samples the container — CPU over the cgroup v2
quota (`cpu.stat` `usage_usec` over `cpu.max`, else the CPUs the process may run on), memory
over its limit (`memory.current` over `memory.max`), the used share of `/` — and puts the
sample in the NATS JetStream key-value bucket `w17_load` (memory storage, TTL 10 s, history 1)
under `<bundle>.<host name>`. The tier only reports: a Go business handler gets no view of the
other services' load (the view is the process's pressure source, read by the limits), so
neither does a Python, TypeScript or Rust handler, and these SDKs run no adaptive limit.

**Configuration.** `W17_LOAD_DSN`, read from the environment as Go reads it (no secrets chain):
`nats://` or `tls://` (the stack's NATS on swarm, its token as the user part); unset or empty,
nothing starts. The cloud targets set a provider's metric service there (`cloudwatch://`,
`gcm://`, `azmon://`), which only the Go binaries link: the tier logs once that its load is not
reported and runs on.

**Guarantees.**

| ID | Guarantee | Python | TypeScript | Rust | Conformance |
|---|---|---|---|---|---|
| B13.1 | A sample's JSON MUST be byte for byte Go's `json.Marshal` (field order, Go's float forms, `at` as RFC 3339 with nanoseconds in UTC, HTML characters and U+2028/2029 escaped, the database fields only when not 0), its key `<service>.<instance>` with one `_` per character outside `[-_=a-zA-Z0-9]`, its pressure the busiest of CPU, memory, a database's connections and its replica lag over 10 s (-1 when none is known, disk never counted), and a sample Go writes MUST decode to the same — every case of `testdata/loadstat/vectors.json`. | `test_sample_vectors`, `test_decode_vectors`, `test_go_floats` | "sample: …", "decode: …", "goFloat writes Go's forms" | `vector_samples`, `vector_decode`, `go_floats_and_unknown_disk` | — (go: `TestVectors_Samples`, `TestVectors_Decode`) |
| B13.2 | The cgroup shares MUST be the vectors' (`sampler`): CPU unknown on the first reading, clamped to [0, 1], unknown without `usage_usec`; memory unknown without a limit. | `test_sampler_vectors` | "sampler: …" | `vector_sampler` | — (go: `TestVectors_Sampler`) |
| B13.3 | A bucket the tier creates first MUST be the vectors' `stream`, the one Go's `CreateOrUpdateKeyValue` makes, so a Go binary opens and writes it unchanged; a bucket that exists (made by Go) MUST be used as it is; a bucket gone after a put failed (a NATS restarted loses its memory streams) MUST be made again by the next put. | `test_constants`; the re-make: **no test** | "constants and the bucket's stream"; the re-make: **no test** | `vector_constants_and_stream`; the re-make: **no test** | — (go: `TestVectors_Stream`, `TestNATSStore_PutRemakesAGoneBucket`) |
| B13.4 | With `W17_LOAD_DSN` unset, empty or without a service name nothing MUST start; a scheme other than `nats`/`tls`, or no scheme, MUST be logged once and given up; an unreachable store MUST be retried (1 s doubling to 30 s, logged once) until the drain stops it; a failed report MUST be logged once per streak, and its recovery once. | `test_start_without_dsn`, `test_start_unlinked_scheme_gives_up`, `test_start_retries_until_stopped`, `test_report_puts_and_logs_a_streak_once` | "start without a DSN starts nothing", "start gives up on …", "start retries an unreachable store until stopped, logging once", "report puts samples and logs a failing streak once" | `start_without_a_dsn_starts_nothing`, `start_gives_up_on_an_unlinked_scheme`, `start_retries_an_unreachable_store_until_stopped`, `report_puts_and_logs_a_streak_once` | — |
| B13.5 | Against a real NATS the sample MUST land in the bucket under its key, and a Go view (`loadstat.NewView`) MUST read the tier's instance and keep it live past the TTL while the tier reports. | `test_live_report_into_the_bucket` (`W17_TEST_NATS_DSN`) | "live: the report lands in the bucket" (`W17_TEST_NATS_DSN`) | `live_report_into_the_bucket` (`W17_TEST_NATS_DSN`) | go: `TestLive_ForeignReporter` (`W17_LOAD_LIVE_DSN`, `W17_LOAD_LIVE_SERVICE`) beside a tier reporting |

**Deliberate limits.**
- No cloud store: on aws-ecs, gcp-cloudrun and azure-containerapps a non-Go tier reports
  nothing, so a limit whose target is it reads no pressure (0, which never holds a limit back)
  and relies on its latency and overload rules. Go's cloud stores sign with each provider's SDK
  or token source; three more implementations of each are not built until a target needs them.
- The live checks need a NATS server (the env variables above); CI runs the vectors only.

## The author API across the four SDKs (0.3)

The names an author calls, side by side. Each old name in the last column keeps working through
0.3 with a deprecation (Go `// Deprecated:`, Python `DeprecationWarning`, TypeScript
`@deprecated`, Rust `#[deprecated]`) and is removed in 0.4.

| What | Go | Python | TypeScript | Rust | Deprecated in 0.3 |
|---|---|---|---|---|---|
| Refuse with a sentence for a person: `(code, detail code, msgid, options{params, field, dev})`; `dev` defaults to the msgid with its params filled in, and the operator's copy is prefixed with the method being served | `grpcerr.User(ctx, c, code, msgid, WithParams(…), WithField(…), WithDev(…))` | `user_error(code, detail_code, msgid, *, params, field, dev)` | `userError(code, detailCode, msgid, { params, field, dev })` | `user_error(code, detail_code, msgid).params(…).field(…).dev(…)` | Go `ForUser`, `ForUserWith`; Python `for_user`, `for_user_with`; TS `forUser`, `forUserWith`; Rust `for_user`, `for_user_dev`, `for_user_with` |
| The unnamed-organization refusal | `grpcerr.OrganizationRequired` | `organization_required` | `organizationRequired` | `organization_required` | — |
| The upstream HTTP status of an egress error | `egress.UpstreamStatus` | `egress.upstream_status` | `egress.upstreamStatus` | `egress::upstream_status` | — |
| Register a directory of catalogs → `{languages, problems}` | `i18n.RegisterDir` | `i18n.register_dir` | `i18n.registerDir` | `i18n::register_dir` | Go `RegisterFS`, Python `load_dir` |
| Work after commit that can fail (B6) | `distx.OnCommitE` | `on_commit` | `onCommit` | `on_commit` | — |
| The gRPC code enum | `codes.Code` | `Code` | `Code` | `tonic::Code` | Python, TS `Status` |
| Is the context done; why | `ctx.Err()` | `is_done()`, `err() → CtxError` | `isDone()`, `err() → CtxError` | `is_done()`, `err() → CtxError` | Python, TS `done()` |
| The coordinator client; the outcome client | `DistributedTransaction()` | `TxCoordinator`, `transaction_outcome()` | `TxCoordinator`, `transactionOutcome()` | `TxCoordinator` | TS `txOutcome()`, Rust `Coordinator` |
| The project's AuthResp types the principal readers decode through | — (typed `dst`) | `set_auth_resp_types` | `setAuthRespTypes` | `set_auth_resp_types` | `set_auth_resp_type` / `setAuthRespType` |
| No principal | `principal.ErrNoPrincipal` | `NoPrincipalError` | `NoPrincipalError` | `NoPrincipalError` | Python `ErrNoPrincipal`, TS `Err*` aliases, Rust `NoPrincipal` |

**Go-only at 1.0.** These stay in the Go SDK alone: `grpcerr.UserMsgid` and `Vocabulary`, the
`grpcerr.Code*` / `Msgid*` vocabulary other than `ORGANIZATION_REQUIRED`, `grpcerr.ReplaySafe` /
`IsReplaySafe` / `AnsweredHeader` (a non-Go tier answers `w17-answered` itself, B3.5), and
everything in `grpcerr/gen` (the generated code's runtime, no LTS promise).
