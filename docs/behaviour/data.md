# Data layer

The runtime data packages that generated services link against: database session
settings, boot-time readiness, distributed and nested transactions, SQL shape helpers,
paging, bounded materialization, SQLite collation, blob and Redis entity storage, column
encryption and secrets. PostgreSQL, MySQL and SQLite are all reachable from this area;
the tests listed here run against in-process SQLite or fakes unless stated otherwise.
Packages: `go/lib/dbsession`, `go/lib/pgdsn`, `go/lib/dbwait`, `go/service/tx/distx`,
`go/service/tx/txregistry`, `go/service/tx/txscope`, `go/service/tx/grpcrollback`,
`go/lib/dqlbind`, `go/lib/paging`, `go/lib/listsort`, `go/lib/materialize`,
`go/lib/sqlitecollate`, `go/lib/kvfs`, `go/lib/storage` (with `go/lib/storage/system` and
`go/lib/storage/storagegrpc`), `go/lib/kvhash`, `go/lib/kvposture`,
`go/lib/fieldcrypt`, `go/service/secret`, `go/lib/secretseal`, `go/lib/redis`, `go/lib/kvfs/crypted`.

## Features

| ID | Feature | Code |
|---|---|---|
| D1 | Per-dialect session pins | `go/lib/dbsession/dbsession.go`; `go/lib/pgdsn/pgdsn.go` — `Parse`, `Append`, `WithoutPassword` |
| D2 | Wait for the database at boot | `go/lib/dbwait/dbwait.go` — `Ping` |
| D3 | Transaction lifecycle (`distx.Run`) | `go/service/tx/distx/run.go` — `Run` |
| D4 | Nested transactions | `go/service/tx/distx/client.go` — `Begin`, `TxHandle`; `go/service/tx/txscope/txscope.go` |
| D5 | Transaction registry and coordinator server | `go/service/tx/txregistry/memory.go` — `Memory`; `go/service/tx/txregistry/txregistry.go` — `AdoptTx`, `AdoptTxIsolated`; `go/service/tx/distx/server.go` — `Server` |
| D6 | After-commit work (emit deferral) | `go/service/tx/txregistry/txregistry.go` — `DeferUntilCommit`; `go/service/tx/txregistry/memory.go` — `Memory.Commit`, `WaitAfterCommit`; `go/service/tx/txscope/txscope.go` |
| D7 | Auto-rollback interceptor | `go/service/tx/grpcrollback/grpcrollback.go` — `Interceptor` |
| D8 | Runtime SQL shape and binding helpers | `go/lib/dqlbind/dqlbind.go` |
| D9 | Cursor (keyset) paging, limit, totals | `go/lib/paging/cursor.go`, `keyset.go`, `metadata.go` |
| D10 | Admin column sort selector | `go/lib/listsort/metadata.go` |
| D11 | Bounded app-side materialization | `go/lib/materialize/guard.go` — `Guard`; `go/lib/materialize/batch.go` — `FetchBatches` |
| D12 | SQLite Unicode collation and stamp | `go/lib/sqlitecollate/sqlitecollate.go` — `Register`; `stamp.go` — `EnsureStamp`, `VerifyStamp` |
| D13 | Blob store for uploads | `go/lib/kvfs/kvfs.go` — `BuildKey`, `OpenSeekableSized`; `go/lib/kvfs/local_fs/local_fs.go`; `go/lib/kvfs/memory`; `go/lib/kvfs/s3`; `go/lib/kvfs/store` — `Open` |
| D14 | Redis HASH entity codec | `go/lib/kvhash/kvhash.go` |
| D15 | Redis eviction check | `go/lib/kvposture/kvposture.go` |
| D16 | Column encryption (`CRYPTED_SECRET`) | `go/lib/fieldcrypt/fieldcrypt.go`, `shared.go` — `Init` |
| D17 | Secret values and sources | `go/service/secret/secret.go` — `Secret`; `source.go` — `Resolver`; `sealed.go` — `Seal`, `OpenSealed`; `go/service/secret/sopsenv`; `go/lib/secretseal` |
| D18 | Business companion file server | `go/lib/kvfs/kvfsgrpc` — `NewServer`, `Conn`, `Placement` |
| D19 | Named stores and aliases | `go/lib/storage` — `Open`, `Registry`, `ObjectReader`, `ObjectWriter`, `KVReader`, `KVWriter`; `go/lib/storage/system` — `Open` |
| D20 | Business companion store server | `go/lib/storage/storagegrpc` — `NewServer`, `Placement`; `go/service/companion` — `StoreSection` |
| D21 | Redis client from a DSN | `go/lib/redis` — `Open`, `IsCluster`, `Client`; `go/internal/redisclient` — `Parse`, `Driver` |
| D22 | Encrypted object store (upload `crypted`) | `go/lib/kvfs/crypted` — `Wrap`, `Encrypt`, `PlainSize`, `StoredSize`; `go/lib/kvfs/put.go` — `KeyFor`; `go/lib/storage` — `StoreSpec.Crypted` |

## D1. Per-dialect session pins

**Code.** `go/lib/dbsession/dbsession.go` — the SQLite, MySQL and PostgreSQL pin lists and their DSN appliers.

**Purpose.** One declaration of the connection settings the emitted SQL depends on for its
meaning. The migration applier, the dev-database tooling and every generated runtime read
it, so all of them open the database the same way.

**Configuration.** No environment variables.

| Dialect | Pins | Applier rule |
|---|---|---|
| SQLite | `_pragma=case_sensitive_like(1)`, `_pragma=foreign_keys(1)`, `_time_format=sqlite` | appends a pin unless the DSN already runs that pragma (keyed by the pragma's name, whatever its spelling: `foreign_keys(0)`, `foreign_keys=0`, `main.foreign_keys = off`) or sets `_time_format` |
| MySQL | `sql_mode=REPLACE(@@sql_mode,'NO_BACKSLASH_ESCAPES','')`, `parseTime=true`, `collation_connection=utf8mb4_0900_as_cs` | appends a pin unless the operator already set that parameter (an operator `collation` counts as setting `collation_connection`); parameters are read from the list after the first `?` that follows the last `/` (the database name), as the driver reads them |
| PostgreSQL | `standard_conforming_strings=on`, `search_path=public` | as MySQL; URL form (`postgres://…?k=v`, query plus `-c k=v` entries in `options`) and libpq keyword form (`host=… user=…`, quoted values honoured), both read by `go/lib/pgdsn` exactly as pgx v5.13 reads them (see below) |

**PostgreSQL DSN rules (pgx ≥ v5.11, libpq's).** pgx parses a connection URI with a port of
libpq's parser, and `go/lib/pgdsn` mirrors it, so what w17 reads and rewrites is what pgx sees:

- `+` is a literal plus sign, never a space. Write a space as `%20`:
  `options=-c%20search_path%3Dapp`, not `options=-c+search_path=app` (pgx sends that as
  `-c+search_path=app` and the server refuses the connection).
- A query value may hold no raw `=`; encode it as `%3D`. A raw space inside a component is
  refused; leading and trailing spaces are dropped.
- A parameter named twice takes its LAST value.
- `#` starts no fragment; it is part of the component it is in. `ssl=true` means
  `sslmode=require`.
- The userinfo ends at the first `@` before the first `/`; `postgres://h1:5432,h2:5433/db`
  names two hosts.
- Keyword/value form: a backslash takes the next character literally, bare or quoted, so a
  Windows path is `sslrootcert=C:\\certs\\ca.pem` or `sslrootcert='C:\\certs\\ca.pem'`.

Pins are appended after everything the operator wrote, percent-encoded in a URL and quoted
when needed in keyword form, so the operator's text stays byte for byte. A DSN pgx would refuse
to parse is passed through unchanged, and pgx reports it. The same reading strips the password
for `pg_dump`/`psql` (`PGPASSWORD`) and validates a declared PostgreSQL `dsn` config value.

The DSN is parsed the way its driver parses it, never searched as text. An operator's value is
kept on every dialect. When it differs from the pin, one warning per process and parameter is
logged, naming the dialect, the parameter and the pinned value, never the DSN.

**Shares.** The "applier and runtime must agree" contract with D12; the migration tooling; generated DSN builders.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D1.1 | Applying a pin list twice MUST be idempotent. | `TestApply_IsIdempotent` |
| D1.2 | MySQL: a parameter the operator named MUST keep the operator's value. | `TestApplyMySQLDSNParams_KeepsAnOperatorCollation` |
| D1.3 | MySQL: a bare DSN MUST receive every pin, including the collation. | `TestMySQLDSNParams_PinsCollation`, `TestApplyMySQLDSNParams_AddsCollationToABareDSN` |
| D1.4 | PostgreSQL: a parameter the operator named MUST keep the operator's value, in URL and keyword form, including a `search_path` set through `options`. | `TestApplyPGDSNParams_KeepsAnOperatorParameter`, `TestApplyPGDSNParams_SearchPathInOptionsIsKept` |
| D1.5 | The applier MUST recognise an operator parameter by its name, not by matching text elsewhere in the DSN (a password, a database name). | `TestApply_NameInsideAPasswordDoesNotSuppressThePin`, `TestApplyMySQLDSNParams_QuestionMarkInPasswordDoesNotStartTheQuery` |
| D1.6 | SQLite: on a DSN that does not set them, foreign keys MUST be enforced, LIKE MUST be case-sensitive, and `time.Time` MUST be stored in a format SQLite date functions parse. | `TestApplySQLitePragmas_LiveConnection`, `TestApplySQLitePragmas_PinsABareDSN` |
| D1.7 | MySQL: backslash doubling MUST stay correct, DATETIME MUST scan into `time.Time`, and literal comparisons MUST be case- and accent-sensitive. | `TestMySQLPins_LiveServer`, `TestURLToDriverDSN_CollationPinAndOperatorChoice` (`go/tooling/migrate/internal/mysql`) |
| D1.8 | PostgreSQL: single-quote-doubling escaping MUST stay correct and bare table names MUST resolve in `public`. | `TestPGPins_LiveServer` |
| D1.9 | The helpers MUST NOT log the DSN. A kept operator value that differs from the pin MUST be logged once per process and parameter, naming the parameter only. | `TestApplySQLitePragmas_OperatorPragmaWinsAndIsLogged` |
| D1.10 | SQLite: a pragma the operator set MUST keep the operator's value on the live connection, whatever its spelling; an equal value spelled differently is not a difference. | `TestApplySQLitePragmas_OperatorPragmaWinsAndIsLogged`, `TestApplySQLitePragmas_LiveConnection` |
| D1.11 | PostgreSQL: every setting the pin applier reads from a DSN MUST be the value pgx v5.13 reads (`+` literal, last repeated parameter wins, no fragment, libpq backslash escapes), a DSN pgx refuses MUST be refused, and an appended setting MUST read back exactly through pgx without changing the connection target. | `TestParse_AgreesWithPgx`, `FuzzParse_AgreesWithPgx`, `TestAppend_PgxReadsItBack`, `TestWithoutPassword` (`go/lib/pgdsn`), `TestApplyPGDSNParams_ReadsTheURLAsPgxDoes` |

## D2. Wait for the database at boot

**Code.** `go/lib/dbwait/dbwait.go` — `Ping(ctx, p, label, budget, logf)`.

**Purpose.** Retry the initial ping instead of exiting, so a database that is still starting does not cause a container restart.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `budget` | — | `<= 0` → 60 s |
| backoff | first attempt immediate, then 100 ms × 1.5 per attempt, capped at 2 s and at the remaining budget | — |
| `logf` | — | `nil` silences logging |
| `p` | required | `nil` → error |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D2.1 | A database that is already up MUST cost one ping and no sleep. | `TestPing_ReadyDatabaseIsImmediate` |
| D2.2 | A database that comes up within the budget MUST be accepted. | `TestPing_RetriesUntilTheDatabaseComesUp` |
| D2.3 | Each attempt MUST be bounded by the overall deadline, so a hanging dial cannot outlive the budget. | `TestPing_HangingAttemptIsBoundedByTheBudget` |
| D2.4 | Exactly one "not ready" and one "accepted after" log line MUST be written, not one per attempt. | `TestPing_AnnouncesOnceNotPerAttempt` |
| D2.5 | The final error MUST name the label, the time waited, the attempt count and the last driver error, and wrap it for `errors.Is`. | `TestPing_GivesUpAndSaysWhat` |
| D2.6 | Cancelling the parent context MUST stop the wait immediately. | `TestPing_CancelledContextStopsTheWait` |

**Deliberate limits.** Boot only; a database lost mid-life is handled by `database/sql` pool reconnects.

## D3. Transaction lifecycle (`distx.Run`)

**Code.** `go/service/tx/distx/run.go` — `Run`; `go/service/tx/distx/client.go` — `TxHandle`, `ErrHandleFinished`.

**Purpose.** Run a function inside a distributed transaction held by a storage binary: commit on success, roll back otherwise.

**Model.** A storage binary holds an in-memory registry of open transactions (D5) and exposes
Begin/Commit/Rollback over gRPC (`distx.Server`). A business-tier caller uses `distx.Run` or
`distx.Begin`; the returned context carries `w17-tx-id` (and `w17-conn-id` when a routing proxy
minted one) as outgoing metadata. A generated storage handler adopts that transaction, or opens
its own per-method transaction when no header is present.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D3.1 | MUST commit when the function returns nil and roll back when it returns an error. | `TestRunCommitsWhenTheFunctionSucceeds`, `TestRunRollsBackWhenTheFunctionFails` |
| D3.2 | MUST roll back on panic and then re-panic; the panic is never swallowed. | `TestRunRollsBackOnPanicAndKeepsPanicking` |
| D3.3 | Rollback MUST run on a context detached from cancellation, so a caller that hung up still releases its transaction, and MUST still be bounded (30 s, `txregistry.DefaultFinishWait`): detaching drops the caller's deadline, and a coordinator that accepted the call and stalls must not hold the caller's goroutine forever. This holds for `TxHandle.Rollback`, the rollback-only Commit (D4.2) and `Run`'s rollback. | `TestRunRollsBackEvenWhenTheCallersContextIsDead`, `TestRollback_TheDetachedRollbackIsBounded` |
| D3.4 | MUST NOT commit when the caller's context is already done (it rolls back instead), identically on network and in-process transports. | `TestRunDoesNotCommitOnBehalfOfAVanishedCaller` |
| D3.5 | A commit error MUST be returned and labelled as a commit failure. | `TestRunReturnsTheCommitError` |
| D3.6 | When both the function and the rollback fail, the function's error MUST stay the `errors.Is` target and the rollback failure MUST be appended as text. | `TestRunKeepsTheFunctionErrorAndNamesAFailedRollback` |
| D3.7 | A nil client or nil function MUST be an error. | `TestRunRefusesNils` |
| D3.8 | The function MUST NOT be called when Begin fails. | `TestRunDoesNotCallTheFunctionWhenBeginFails` |
| D3.9 | A root `TxHandle` MUST be single use: after a successful Commit or Rollback, a further call returns `ErrHandleFinished` naming how the transaction ended, without an RPC. A failed attempt does not use the handle up. A Commit the coordinator refused because a call still holds the transaction (`FailedPrecondition`, D5.3) leaves the transaction open AND its parked after-commit work intact, so the retried Commit runs that work; every other failed Commit drops it. | `TestTxHandle_SecondFinishSaysTheTransactionAlreadyEnded`, `TestTxHandle_RefusedFinishCanBeRetried` |
| D3.10 | A Commit that fails in transport (Unavailable, DeadlineExceeded, Canceled) MUST be settled with a Rollback on a detached context. When the Rollback succeeds, the caller gets an ordinary failure saying the transaction was rolled back. | `TestCommit_ATransportFailureBeforeTheCommitIsSettledByRollingBack` |
| D3.11 | When that Rollback fails too and the coordinator cannot say how the transaction ended (D3.16), Commit MUST return `ErrCommitOutcomeUnknown` wrapping the transport error (its status code kept), MUST NOT run the parked after-commit work, and MUST report the ambiguity through `observx` with the transaction id and the amount of work not run. | `TestCommit_AnUnsettledTransportFailureIsReportedAsUnknown` |
| D3.12 | Any other commit failure (a coordinator answer such as Aborted or NotFound, or a non-status error) MUST NOT be settled by a Rollback or reported as unknown; it is an ordinary commit failure. | `TestCommit_ARefusalIsNotSettled` |
| D3.13 | The Rust business SDK's `distx::run` MUST roll back, detached, a root transaction whose future is dropped before it ended (the caller's deadline passed or the caller hung up mid-handler); the work parked on it never runs. | `rs/w17-business/src/tests/wire.rs` — `the_tier_over_the_wire` (the `hang` case) |
| D3.14 | The Rust business SDK's storage channel MUST send a Commit again only when it was answered with a trailers-only `UNAVAILABLE` (at most three attempts), and never once the server's response headers arrived: a status in the trailers is settled as an unknown outcome after exactly one Commit. | `rs/w17-business/src/tests/wire.rs` — `the_tier_over_the_wire` (the two `COMMIT_UNAVAILABLE` cases) |

| D3.15 | `Run` MUST roll back (detached and bounded, D3.3) a transaction whose Commit the coordinator refused as busy (`FailedPrecondition`: a call inside it still held it past the finish wait), and return the commit error; the coordinator dooms it at once and rolls it back when the holder releases, so it does not keep its locks until the orphan timeout, and its parked work never runs. Every other commit failure already ended the transaction and gets no rollback (D3.5, D3.12). | `TestRun_ABusyCommitRollsTheTransactionBack`, `TestRun_ABusyCommitIsFollowedByARollback` |
| D3.16 | When the settling Rollback (D3.10) answers `NotFound` with the coordinator's ended detail (D5.17), Commit MUST settle on it: `committed` → Commit succeeds and the parked work runs (only the reply was lost); `not_committed` → an ordinary failure saying the transaction did not commit, the parked work dropped. Only a `NotFound` without the detail leaves the outcome unknown (D3.11). | `TestCommit_ALostReplyOfALandedCommitIsSettledAsCommitted`, `TestCommit_ALostReplyOfAnEndedTransactionIsSettledAsNotCommitted` |
| D3.17 | `TxHandle.Rollback` MUST treat a `NotFound` whose ended detail says `not_committed` as success (the transaction already ended the way the rollback asked — the auto-rollback interceptor discarded it after a failed call, or its orphan bound ran out), so `Run` does not report "rollback also failed" for it; `committed` is an error saying so; a `NotFound` without the detail stays an error (the transaction may be open on another replica). | `TestRun_ARollbackOfAnAlreadyRolledBackTransactionIsNotAFailure`, `TestRollback_AnIDTheCoordinatorDoesNotKnowIsStillAFailure` |

**Deliberate limits.**
- No automatic retry on serialization failures or deadlocks; such errors surface to the caller, and inside a distributed transaction they discard it (D7).
- No outcome-query RPC. A lost Commit reply is settled from the coordinator's record of the id (D3.16), which it keeps for its last 256 drained ids and loses on restart; a commit still running when the settling Rollback arrives is not settled either. Then the outcome is unknown (`ErrCommitOutcomeUnknown`): the write may or may not have landed, the caller decides whether to re-read or retry, and the after-commit work for it is not run (at-most-once).
- The Python, TypeScript and Rust business SDKs follow D3.3, D3.9 and D3.15–D3.17 the same way (business-sdks.md B5.9–B5.12).
- `TxHandle.Commit` itself does not roll back a transaction the coordinator refused as busy (D3.9): the handle stays retryable. A hand-driven handle that gives up must call Rollback; `Run` does (D3.15).

## D4. Nested transactions

**Code.** `go/service/tx/distx/client.go` — `Begin`, `TxHandle`, `ErrRollbackOnly`, `ErrNestedMismatch`; `go/service/tx/txscope/txscope.go` — `Detach`.

**Purpose.** A Begin inside an active root transaction joins it instead of opening a second one; `txscope` is the in-process face of the root (joins, rollback-only marking, after-commit hooks).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `distx.ConnIDHeader` | `w17-conn-id` | must equal the routing proxy's constant |
| nested `tx_timeout_ms` | ignored; the root's bound governs | — |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D4.1 | A Begin on a context whose root is active MUST join it without an RPC; the nested Commit is a no-op and the nested Rollback marks the root rollback-only. | `TestNested_InnerRunJoinsTheOuterTransaction`, `TestNested_ThreeLevelsAreOneTransaction` |
| D4.2 | After any nested rollback, the root Commit MUST roll back the whole transaction and return `ErrRollbackOnly`. | `TestNested_InnerFailureSwallowedRollsBackAndSaysSo`, `TestNested_InnerPanicRollsBackAndStillPanics`, `TestNested_OneParallelFailureMakesTheRootRollBack`, `TestCommit_RollbackOnlyRollsBackOnADoneContext` |
| D4.3 | A join MUST require the same `connection_name` and an unspecified or identical isolation; otherwise `ErrNestedMismatch` and the outer transaction is untouched. | `TestNested_AnotherConnectionIsRefusedAndTheOuterIsUntouched`, `TestNested_IsolationMustMatchOrBeUnspecified` |
| D4.4 | A nested request's timeout MUST NOT cut the root short. | `TestNested_AnInnerTimeoutDoesNotCutTheRootShort` |
| D4.5 | Routing headers MUST be set, never appended: a context carries exactly one `w17-tx-id`. | `TestNested_AJoinRestoresHeadersTheCallerOverwrote` |
| D4.6 | A composed (single-process) binary MUST mean the same as a split one: the in-process hop hides the scope. | `TestComposed_AHopInsideATransactionMeansWhatTheWireMeans` |
| D4.7 | A finished transaction's context MUST open a fresh transaction, not join the finished one. | `TestNested_AFinishedTransactionsContextOpensAFreshOne` |
| D4.8 | Parallel joins under one root MUST be one transaction. | `TestNested_ParallelJoinsAndEmitsUnderOneRoot` |

**Deliberate limits.**
- No savepoints: any nested failure dooms the whole root transaction.

## D5. Transaction registry and coordinator server

**Code.** `go/service/tx/txregistry/memory.go` — `Memory`, `WithFinishWait`; `go/service/tx/txregistry/txregistry.go` — `AdoptTx`, `AdoptTxIsolated`, `IsolationFor`, `HeaderName`, `ErrTxBusy`, `ErrTxDoomed`; `go/service/tx/distx/server.go` — `Server`, `WithDefaultTxTimeout`, `DefaultOrphanTimeout`.

**Purpose.** An in-memory `tx_id → *sql.Tx` map with one `*sql.DB` per declared connection, served over gRPC, that generated storage handlers adopt.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `BeginRequest.tx_timeout_ms` | `0` → server default | negative → `InvalidArgument` |
| `WithDefaultTxTimeout(d)` | `DefaultOrphanTimeout` = 5 min | `0` disables the orphan guard |
| `BeginRequest.isolation` | unspecified → driver default | unknown values → driver default |
| `BeginRequest.connection_name` | — | unknown → `ErrUnknownConnection` → `InvalidArgument` |
| `WithFinishWait(d)` | 30 s; bounds both "second adopter waits for the first" and "Commit/Rollback waits for a running adopter" | `<= 0` → do not wait |
| `txregistry.HeaderName` | `w17-tx-id` | — |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D5.1 | Transaction ids MUST be random UUIDv4. | `TestMemory_Begin_IdsAreRandomUUIDv4` |
| D5.2 | Adoption on another connection MUST fail with `ErrConnectionMismatch` and an unknown id with `ErrUnknownTxID`; neither may silently open a fresh transaction. | `txregistry_test.go`, `adopt_unknown_txid_test.go` |
| D5.3 | The adoption lease MUST be exclusive: a second adopter waits (bounded) for the first, Commit/Rollback wait (bounded) for a running adopter, so a method is never split; on expiry `ErrTxBusy` with the transaction intact and retryable (a Rollback is the exception, D5.12). | `TestAdoptedHandler_FinisherCannotSplitAMethod`, `TestFinisher_WaitsForTheAdopterToRelease`, `TestSecondAdopter_WaitsForTheFirst` |
| D5.4 | A waiting finisher MUST block new adopters, so it cannot starve. | `TestWaitingFinisher_RefusesNewAdopters`, `TestWaitingFinisher_GivingUpReopensTheTransaction` |
| D5.5 | One `*sql.Tx` MUST NOT be used from two goroutines at once. | `TestMemory_ConcurrentBeginCommit`, `TestMemory_ConcurrentDoubleCommit_OneWinner`, `TestMemory_ConcurrentLookupVsCommit` |
| D5.6 | With a timeout, a watcher MUST drain and roll back the entry when the deadline fires, even under a held lease. | `TestTimeoutWatcher_DrainsUnderALease`, `TestMemory_Begin_TxTimeout_*`, `TestServer_Begin_DefaultTxTimeout_OrphanCleanup`, `TestServer_Begin_DefaultTxTimeout_OptOut`, `TestServer_Begin_CallerTimeoutOverridesDefault` |
| D5.7 | A failed Commit MUST roll back to release the connection and drop the deferred work. | `outcome_test.go` |
| D5.8 | Recently drained ids (last 256) MUST remember why they are gone, so a later NotFound names the cause. | `outcome_test.go` |
| D5.17 | The remembered outcome MUST also record whether the transaction committed (`txregistry.Memory.EndedAs`): `committed` only once the database commit returned success (before the after-commit work runs), `not_committed` for every rollback, doom, orphan-watcher drain or failed database commit, `unknown` for an id it holds, never held or evicted, and while the database commit is still running. The coordinator's `NotFound` for Commit and Rollback MUST carry it as an `ErrorInfo` (domain `w17.distx`, reason `W17_TX_ENDED`, metadata `ended`) when it is not `unknown`. | `TestMemory_EndedAs_PerDrainPath`, `TestMemory_EndedAs_CommittedBeforeTheHooksAndTimedOutIsNotCommitted`, `TestCommit_ALostReplyOfALandedCommitIsSettledAsCommitted` |
| D5.18 | A COMMIT that fails on a deferred key a statement of the transaction left broken (`(w17.db.column).deferrable`; a foreign key, unique, check, not-null or exclusion violation raised at COMMIT) MUST be answered as the same violation at a statement is: `InvalidArgument` with the detail code `CONSTRAINT_AT_COMMIT` (`grpcerr.CommitConstraint`), not `Internal`; the transaction did not commit. | `TestServer_Commit_AConstraintBrokenAtCommitIsInvalidArgument`, `TestCommit_ADeferredKeyStillBrokenIsAConstraintViolation_Live` (PostgreSQL) |
| D5.9 | `AdoptTxIsolated` MUST refuse a transaction whose isolation is weaker than, or unknown relative to, the method's declared level (`ErrIsolationTooWeak`). | `TestAdoptTxIsolated_RefusesWeakerOrUnknownLevels`, `TestAdoptTxIsolated_RegistryThatCannotReportRefuses`, `TestAdoptTxIsolated_MemoryReportsTheOpenedLevel`, `TestAdoptTxIsolated_NoTransactionIdOpensFresh` |
| D5.10 | Isolation levels MUST be honoured on PostgreSQL and MySQL. | `TestBegin_IsolationIsHonoured_Live` |
| D5.11 | A transaction id MUST be adoptable only by trusted internal callers; the storage gRPC port is an internal endpoint. | `TestSanitizeGatewayMD_StripsTransactionKeys`, `TestHeaderName_IsGatewayOwned`, `TestConnIDHeader_IsGatewayOwned` (no edge forwards a client's transaction id; keeping the storage port internal is deployment and not covered) |
| D5.12 | A Rollback MUST doom the transaction before it waits for the lease. A doomed transaction refuses Commit (`ErrTxDoomed`) and new adoptions, and is rolled back by whoever reaches it first: the rollback itself, a Commit that finds it idle, the release of the last lease, or the timeout watcher. A rollback that cannot run at once returns `ErrTxDoomed` wrapping `ErrTxBusy`, whatever the state of its context or the finish wait. | `TestRollbackBehindALease_CancelledContext_DoomsTheTransaction`, `TestRollbackBehindALease_ZeroFinishWait_DoomsTheTransaction`, `TestDoom_ACommitQueuedBeforeTheRollbackDoesNotCommit` |
| D5.13 | The coordinator server MUST answer a Commit of a doomed transaction with `Aborted` (not retryable) and a Rollback of one with success, since the rollback is already decided. | `TestServer_DoomedTransaction_CommitAbortsAndRollbackSucceeds` |
| D5.14 | A COMMIT that fails with a serialization failure or a deadlock (PostgreSQL 40001 / 40P01, MySQL 1213 / 1205) MUST be answered as the same failure at a statement is: `Aborted` with `CONFLICT_RETRY`, not `Internal`; any other COMMIT failure that is not a deferred constraint stays `Internal`. | `TestServer_Commit_ASerializationFailureAtCommitIsAborted` |
| D5.15 | The storage routing proxy (`rs/storage-proxy`) MUST route every call carrying a transaction's `w17-conn-id` to the replica its Begin was pinned to, and never re-balance it: a pinned replica that is gone answers `UNAVAILABLE`, an unknown or expired id `FAILED_PRECONDITION`, neither reaching another replica. Its affinity TTL is an idle timeout, started again by every routed call. | `rs/storage-proxy/tests/integration.rs` — `begin_pins_followup_routes_commit_evicts`, `unknown_conn_id_rejected_without_upstream`; `tests/failure_modes.rs` — `ttl_counts_from_the_last_call_not_from_begin`, `a_dead_pinned_replica_is_unavailable_never_rebalanced`; `affinity.rs` — `lookup_refreshes_ttl` |
| D5.16 | The proxy MUST keep a transaction's route after a Commit or Rollback the replica refused with a trailers-only `UNAVAILABLE` (or that failed in transport), so the caller's retry and its settle Rollback (D3.10) reach the replica that holds the transaction; any other answer ends the route. Response trailers (`grpc-status`, `grpc-status-details-bin`) MUST reach the caller unchanged. A Begin the replica refused (a trailers-only non-OK status) or that failed in transport opened nothing: its route MUST be dropped at once and the answer MUST carry no `w17-conn-id`; while the affinity map holds its cap of live entries (100 000) a Begin MUST be refused `RESOURCE_EXHAUSTED` without an upstream call, so the map cannot grow without bound. | `tests/failure_modes.rs` — `an_unavailable_commit_keeps_the_route`, `trailers_are_forwarded`, `a_refused_begin_is_relayed_without_a_conn_id`; `router.rs` — `a_failed_begin_drops_its_route`, `a_begin_past_the_cap_is_refused_resource_exhausted`; `affinity.rs` — `a_full_map_refuses_until_an_entry_expires` |

**Deliberate limits.**
- In-memory registry: a restart loses every open transaction, and the coordinator's Commit gets NotFound without a cause.
- One instance per domain; multi-replica routing relies on a proxy honouring `w17-conn-id` (`rs/storage-proxy`, D5.15–D5.16).
- Isolation support depends on the driver; SQLite accepts only its default (serializable) level.
- With the orphan guard disabled and no caller timeout, an abandoned transaction holds its connection until process exit.

## D6. After-commit work (emit deferral)

**Code.** `go/service/tx/txregistry/txregistry.go` — `DeferUntilCommit`; `go/service/tx/txregistry/memory.go` — `Memory.Commit`, `WaitAfterCommit`, `AwaitEnd`; `go/service/tx/distx/remote_commits.go` — `RemoteCommits`; `go/service/tx/distx/outcome_server.go` — `OutcomeServer`; `go/service/tx/txscope/txscope.go`; `go/service/tx/distx/oncommit.go` — `OnCommit`, `OnCommitE`; `go/service/runtime/runtime.go` — `GRPCComponent`.

**Purpose.** Work such as event emission runs only after the write it announces has committed.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D6.1 | `DeferUntilCommit` MUST run the work now when no transaction is involved, park it until commit when one is, and drop it (with an operator report) when the transaction ended without committing. | `oncommit_test.go`, `phantom_emit_test.go` |
| D6.2 | In-process hooks MUST run once, in registration order, after a successful commit; a panicking hook is recovered and reported and does not stop the others or undo the commit. | `txscope_test.go`, `TestEmit_APanickingHookAfterCommitDoesNotUndoTheCommit` |
| D6.3 | A panic in a registry after-commit hook MUST be recovered under its own recover and reported; the later hooks still run and `Commit` returns success for the committed transaction. | `TestCommit_APanickingHookIsRecoveredAndTheRestRun` |
| D6.4 | Nothing MUST be announced for a rolled-back or cancelled root, or for a commit the server refused. | `TestEmit_NothingIsAnnouncedForARolledBackTransaction`, `TestEmit_ACancelledRootAnnouncesNothing`, `TestEmit_ACommitTheServerRefusesDropsTheParkedWork` |
| D6.5 | In the Rust business SDK, a panic in a piece of after-commit work (`on_commit`, the event middleware's publish) MUST be caught per piece and reported: the pieces after it still run, the call answers the committed outcome, and the panic text never reaches the caller. Work run at once outside a transaction is caught the same way. | `rs/w17-business/src/tests/wire.rs` — `the_tier_over_the_wire` (the `panic-hook` case) |
| D6.6 | The coordinator's Commit MUST NOT hold its reply past the caller's deadline for the registry's after-commit work: the work starts after the database commit, in registration order, and the reply waits for it only until a margin before the deadline (a fifth of the time left, between 20 ms and 1 s; without a deadline, until the work ends or the caller cancels). Work still running then finishes after the reply, so a committed transaction is never answered as an unknown outcome because its work is slow. | `TestServer_Commit_ASlowAfterCommitHookDoesNotDelayTheReply` |
| D6.7 | A gRPC server built by `runtime.GRPCComponent` MUST wait (bounded by the 30 s teardown) for after-commit work that outlived its Commit reply before it runs the shutdown hooks that close what the work uses; `txregistry.WaitAfterCommit` is that wait for any other host. | `TestGRPCComponent_ShutdownWaitsForAfterCommitWork` |
| D6.8 | `distx.OnCommit(ctx, fn)` MUST run `fn` at once on the calling goroutine outside a transaction (and on a context a hop to another method handed its callee, in-process or over the wire: the callee is not inside its caller's transaction); inside one, once after the ROOT commits (a joined nested `Run` waits for the outer commit), in registration order; never after a rollback, a refused or failed commit, a caller that hung up before the commit, or a commit whose outcome is unknown; registered after the transaction ended, it runs at once when it committed and is dropped with an `observx` report when it rolled back. | `TestOnCommit_OutsideATransactionRunsAtOnce`, `TestOnCommit_WaitsForTheCommit`, `TestOnCommit_InANestedRunWaitsForTheOuterCommit`, `TestOnCommit_DroppedOnRollback`, `TestOnCommit_DroppedWhenTheCommitFails`, `TestOnCommit_DroppedForACallerThatHungUp`, `TestOnCommit_NotRunWhenTheOutcomeIsUnknown`, `TestOnCommit_AfterTheTransactionEndedIsNotParked`, `TestOnCommit_ACalleeAcrossAnInProcessHopIsOutsideTheCallersTransaction` |
| D6.9 | An emit of a method reached over the wire inside a transaction ANOTHER process runs (incoming `w17-tx-id`, no in-process scope) MUST wait for that transaction's commit, as one inside a single process does: the business tier's hook (`distx.RemoteCommits`) registers a wait with the coordinator (`W17TransactionOutcome.Await`, served by `distx.OutcomeServer` beside the coordinator, echoing only the request's `w17-conn-id`) before the method answers, publishes once on COMMITTED and never on NOT_COMMITTED; a commit refused while a call holds the transaction answers nothing, so its retry publishes once. A coordinator without the service publishes at once and is reported; one that does not know the transaction, or cannot be asked within 10 s, drops the emit and is reported. `Memory.AwaitEnd` answers each waiter exactly once, from the one place every end of a transaction is recorded. The 10 s bound covers only the first answer: the wait then lasts as long as the transaction. It carries the routing token alone (not the caller's principal), and a shutdown drain waits for it like other after-commit work (`txregistry.TrackAfterCommit`). | `TestRemoteEmit_PublishedOnceAfterTheCallersCommit`, `TestRemoteEmit_ATransactionLongerThanTheRegisterBoundIsAnnounced`, `TestRemoteEmit_TheShutdownDrainWaitsForAParkedEvent`, `TestRemoteCommits_TheWaitCarriesOnlyTheRoutingToken`, `TestRemoteEmit_NothingAfterTheCallersRollback`, `TestRemoteEmit_ABusyCommitRetriedIsAnnouncedOnce`, `TestOutcomeServer_AnEndedAndAnUnknownTransaction`, `TestDeferUntilCommit_ARemoteTransactionParksOnTheRemoteHook`, `TestMemory_AwaitEndAnswersOnceWhenTheTransactionSettles` |
| D6.10 | `distx.OnCommitE(ctx, fn)` MUST follow D6.8 for when `fn` runs, hand `fn` a context without its cancellation, return `fn`'s error when it ran at once, and report (never return into the commit) an error of `fn` run after the commit; the hooks after it still run. | `TestOnCommitE_AtOnceReturnsTheError`, `TestOnCommitE_ParkedFailureDoesNotFailTheCommit` |

**Deliberate limits.**
- `OnCommit`'s `fn` has no error return: a side effect that fails after the commit is the caller's to report (the write it describes has landed either way). `OnCommitE` takes work that can fail, under the rule every SDK's `on_commit` follows (business-sdks.md B6.2, B6.3): run at once, its error is returned; parked, it is reported and the commit stands.
- Publication after commit is at-most-once: there is no transactional outbox, so a crash between the database commit and the publish loses the event. A business process that stops while it waits for another process's transaction (D6.9) loses the events it was holding the same way. A commit whose outcome is unknown (D3.11) runs none of its parked work.
- After-commit work of different transactions runs in commit order only while each finishes within its Commit's reply budget (D6.6); work that outlives it overlaps the next transaction's, so their events may publish out of commit order.

## D7. Auto-rollback interceptor

**Code.** `go/service/tx/grpcrollback/grpcrollback.go` — `Interceptor`.

**Purpose.** Roll back the caller's distributed transaction whenever any unary handler inside it fails.

**Configuration.** `grpcrollback.RollbackWait` (= `txregistry.DefaultFinishWait`, 30 s) bounds how
long the failing call's reply waits for the rollback. The rollback runs on a context detached from
the request's cancellation (values and metadata kept). Correctness does not depend on the bound:
the registry dooms the transaction before waiting (D5.12).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D7.1 | A failing unary handler whose request carries `w17-tx-id` MUST trigger a rollback of that transaction; the handler's own error is returned unchanged. | `grpcrollback_test.go` |
| D7.2 | A failed participant MUST doom the transaction regardless of concurrent participants or the state of the failing call's context; the coordinator's later Commit fails and nothing is committed. | `TestInterceptor_DoneContextBehindASiblingStillDiscardsTheTransaction`, `TestInterceptor_ZeroFinishWaitDoomsTheTransaction` |
| D7.3 | Control-plane calls (Begin, Commit, Rollback) MUST NOT trigger it. | `controlplane_test.go` |
| D7.4 | The recorded cause MUST name only the method and status code, never the handler's error text. | `cause_test.go` |
| D7.5 | A rollback deferred behind a sibling (`ErrTxDoomed`) or a failed rollback MUST be reported through `observx`; `ErrUnknownTxID` (already drained) is ignored; the handler's error is never masked. | `TestInterceptor_ZeroFinishWaitDoomsTheTransaction`, `TestInterceptor_ReportsAFailedRollbackOnly` |

**Deliberate limits.**
- Any failure inside a transaction discards it, including a benign `NotFound` read; a coordinator cannot tolerate a failed call and continue.
- Streaming RPCs are not covered.

## D8. Runtime SQL shape and binding helpers

**Code.** `go/lib/dqlbind/dqlbind.go` — `ExpandIn`, `ExpandValuesPG`, `ExpandValuesQM`, `scanSQL`, `Arr`, `Bytes`, `NullIfEmpty`, `EnumFieldOrNull`, `TimestampOrNull`, `DedupKeys`; `go/lib/dqlbind/timescan.go` — `ScanTime`, `ScanNullTime`.

**Purpose.** Runtime rewrites the generator cannot do statically, and value coercions at the bind boundary.

**Behaviour.**

| Function | Behaviour |
|---|---|
| `ExpandIn(sql, occurrence, n)` | MySQL/SQLite: replaces the n-th `?` placeholder with `?, ?, …`; `n == 0` → `EmptyList` (`SELECT NULL FROM (SELECT 1) AS w17_empty_list WHERE 1 = 0`); `n == 1` → unchanged; missing occurrence → unchanged (the driver reports the argument mismatch). Callers expand in descending binding order. PostgreSQL uses `= ANY($n)` instead. |
| `ExpandValuesPG`, `ExpandValuesQM` | Multi-row INSERT: clone the single `VALUES (…)` tuple `n` times; PostgreSQL renumbers `$k`. |
| `ExpandInChecked`, `ExpandValuesQMChecked`, `ExpandValuesPGChecked` | As the unchecked forms, but refuse with `ErrTooManyValues`, before building the statement, when the expanded statement would carry more than `MaxPlaceholders` (32766, SQLite's limit) bind parameters, counting placeholders already in the SQL. |
| `scanSQL` | The one byte scanner: single-quoted literals (with `''` escapes) are data, never placeholders. |
| `Arr`, `Bytes` | nil repeated/bytes → non-nil empty, so NOT NULL array/bytea columns store empty, not NULL. |
| `NullIfEmpty` | `""` or empty `[]byte` → SQL NULL. |
| `EnumFieldOrNull` | Unset optional enum at any depth, including an absent parent message → NULL; set → `int32`. |
| `TimestampOrNull` | nil Timestamp → NULL, never year 1. |
| `DedupKeys` | Deduplicates KV multi-fetch keys, first occurrence wins; no allocation without duplicates. |
| `DateOrNull`, `TimeOfDayOrNull`, `PlainDateTimeOrNull`, `YearMonthOrNull`, `MonthDayOrNull`, `PeriodOrNull` | Bind a `w17.time` value (w17/time/time.proto): a date / plain date-time / month as the `time.Time` DATE and TIMESTAMP take (a month as its first day), a time of day as `"09:30:00"`, a day of the year as `"MM-DD"`, a period as its canonical ISO 8601 text. nil → NULL. |
| `ScanDate`, `ScanTimeOfDay`, `ScanPlainDateTime`, `ScanYearMonth`, `ScanMonthDay`, `ScanPeriod` | Scan straight into the `w17.time` field, every driver shape `ScanTime` takes; NULL leaves the field nil. |
| `ZonedScan`, `*RangeScan` | A ZONED_DATETIME and a RANGE are two SQL values (the instant and the zone; the start and end — PostgreSQL's `lower()` / `upper()`): a pair of scanners filling one field. A NULL instant leaves a zoned date-time nil; a NULL bound is unbounded. |
| `ScanTime`, `ScanNullTime` | Scan a temporal column into `time.Time` / `sql.NullTime` whatever shape the driver hands back: `time.Time`, or the text / bytes form (pgx returns PostgreSQL TIME and TIMETZ as text, MySQL sends TIME as bytes, SQLite stores it as text). A time of day is dated 0000-01-01. `ScanTime` refuses NULL; `ScanNullTime` leaves `Valid` false. |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D8.1 | Placeholder counting MUST ignore string literals; a `?` or `$k` inside a literal is never expanded or renumbered. | `TestNthPlaceholder`, `literalscan_test.go`, `TestExpandIn_LiveSQLite_LiteralQuestionMark` |
| D8.2 | Literal bytes MUST be copied verbatim into every cloned VALUES tuple. | `TestExpandValuesPG`, `TestExpandValuesQM` |
| D8.3 | The helpers MUST insert only `?`, `$k`, `EmptyList`, `, ` and copies of the input, never caller data; all values travel as bind parameters. | `TestExpandIn`, `TestExpandValuesPG`, `TestExpandValuesQM` |
| D8.9 | An empty list MUST match nothing under `IN` and exclude nothing under `NOT IN` and `NOT (… IN …)`, for every row including NULLs in other columns. | `TestExpandIn_EmptyListMeansNoneOfThese` |
| D8.10 | The checked expansions MUST refuse, with `ErrTooManyValues`, a statement that would bind more than `MaxPlaceholders` values, and accept one at the limit. | `TestExpandInChecked_RefusesPastTheBindLimit` |
| D8.11 | `grpcerr.Wrap` MUST map `ErrTooManyValues`, and each driver's own too-many-parameters error, to InvalidArgument with detail code `TOO_MANY_VALUES`, not to Internal. | `TestWrap_TooManyBindValuesIsTheCallersFault` |
| D8.4 | KV multi-fetch multiplicity MUST equal SQL's. | `TestDedupKeys` |
| D8.5 | `NullIfEmpty` and `TimestampOrNull` MUST bind NULL for empty values. | `TestNullIfEmpty`, `TestTimestampOrNull` |
| D8.6 | `Arr` and `Bytes` MUST NOT bind NULL into NOT NULL array or bytea columns. | `TestArr_EmptyBindsTheEmptyArrayNotNull`, `TestBytes_EmptyIsStoredInANotNullColumn` |
| D8.7 | `EnumFieldOrNull` MUST bind NULL for an unset enum under an absent parent message. | `TestEnumFieldOrNull_AbsentParentAndUnsetFieldAreNull` |
| D8.8 | Expanded SQL MUST execute correctly on MySQL. | `TestExpandedSQL_RunsOnMySQL_Live` |
| D8.13 | The `w17.time` binders MUST bind NULL for nil, and a value MUST read back equal through its scanner on PostgreSQL, MySQL and SQLite (a period keeps its weeks). | `TestTemporalBinds_NilIsNull`, `TestTemporalScans_EveryDriverShape`, `TestZonedAndRangeScans`; the live round trip is the platform's |
| D8.12 | `ScanTime` and `ScanNullTime` MUST accept a temporal value as `time.Time`, text or bytes, and MUST refuse a MySQL TIME outside a day (negative or past 24 h) rather than wrap it. | `TestScanTime_DriverShapes`, `TestScanTime_Refusals` |

**Deliberate limits.**
- The scanner understands only single-quoted literals; it relies on the emitter never producing double-quoted strings, dollar-quoted bodies, comments or backslash-escaped quotes.
- The unchecked expansions do not cap the list length. The SDK guarantee in D8.10 holds only where the caller uses the `…Checked` forms, so generated storage code must call them; without them a list past the driver's bind limit still reaches the driver, and `grpcerr.Wrap` reports the driver's refusal as InvalidArgument (D8.11).

## D9. Cursor (keyset) paging, limit, totals

**Code.** `go/lib/paging/cursor.go` — `EncodeCursor`, `DecodeCursor`, `PageCursor`; `go/lib/paging/keyset.go` — `ClampLimit`; `go/lib/paging/metadata.go`; `go/lib/paging/forward.go` — `Forward`, `Forwarded`, `WithoutForward`; `go/lib/paging/position.go` — `SetPosition`, `PositionFromHeader`, `RelayPosition`, `RelayPositionUnaryInterceptor`.

**Purpose.** Opaque, tamper-proof page cursors at the REST boundary, plus the metadata that carries boundaries, limit and the cached total from the gateway to storage.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `<PREFIX>_CURSOR_SECRET` | unset → random per-boot key and a warning; cursors then do not survive a restart or validate across replicas (decode fails closed with `ErrCursorMalformed`) | HMAC key is SHA-256 of the secret |
| `CallerKey(key, caller...)` | — | derives a per-caller key (HMAC of the deployment key over the length-prefixed caller parts); passed to `EncodeCursor` and `DecodeCursor` in place of the deployment key |
| `ClampLimit(requested, def, max)` | `0` → `def` | above `max` → `max`; `max == 0` or above `MaxLimit` → `MaxLimit` |
| `MaxLimit` | 10000 | the largest page any paged query returns; an endpoint declaring a larger maximum gets pages of `MaxLimit` rows and its cursors walk the rest |
| `LimitFromIncomingMD` | absent, malformed or `0` → absent | above `MaxLimit` → `MaxLimit` |
| metadata keys | `x-w17-paging-boundaries`, `x-w17-paging-limit`, `x-w17-paging-total` | — |
| position response headers | `NextMDKey`, `PrevMDKey`, `TotalMDKey`: the boundary a forward cursor resumes after (the page's last row), the one a backward cursor resumes before (its first row), the total | set by the storage handler of a paged query (`SetPosition`); read by the gateway (`PositionFromHeader`) |

**Wire format.** `base64url(PageCursor) "." base64url(HMAC-SHA256)`. `PageCursor` carries the
serialized request, boundary values, total, direction, schema version and sort selector.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D9.1 | A forged or tampered cursor MUST be rejected by a constant-time MAC check before any of its bytes reach the request. | `TestDecodeCursor_RejectsForgedCursor`, `TestDecodeCursor_RejectsTamperedPayload` |
| D9.2 | A cursor from another build or another endpoint MUST fail with `ErrCursorExpired`. | `TestSchemaVersion_Rejection` (the version check); the version itself is computed by generated code from the endpoint's request message, so two endpoints over one request type share a version — that half is not covered in the SDK |
| D9.3 | On resume the request MUST be replaced by the minted one; filters cannot change mid-session and the cursor's sort selector is authoritative. | `TestDecodeCursor_ResumeReplacesTheRequest`, `TestEncodeDecode_SortSelectorRoundtrip` |
| D9.4 | An empty boundary oneof MUST be rejected as malformed on both the cursor and metadata paths, without panicking. | `metadata_test.go`, `TestScalarOf_*` |
| D9.5 | `uint64` keys above `MaxInt64` MUST round-trip without sign wrap. | `keyset_uint64_test.go` |
| D9.6 | COUNT(*) MUST run on the first page only; resumed pages reuse the total cached in the signed cursor. | `TestEncodeTotalMD_AndDecodeRoundtrip`, `TestEncodeDecode_Roundtrip` (the total's carriage); skipping the COUNT on a resumed page is the generated query's — not covered in the SDK |
| D9.7 | Empty boundaries MUST produce an empty token (no next/previous link). | `cursor_test.go` |
| D9.8 | Paging metadata MUST NOT be forwarded hop-to-hop by the principal relay. | `TestForwardToOutgoing_ExcludesNonPrincipal` in `go/lib/principal` |
| D9.9 | The limit MUST be clamped to the configured maximum, and never above `MaxLimit` even when the endpoint declares no maximum. | `TestClampLimit` |
| D9.10 | Each resumed page MUST re-apply authorization and data scopes from the caller's verified identity, never from request fields carried in the cursor. | no test |
| D9.11 | No caller MUST receive an unbounded result set: the storage side clamps the `x-w17-paging-limit` header to `MaxLimit` and treats `0` as absent, whoever sent it. | `TestLimitFromIncomingMD_ClampsToMaxLimit`, `TestClampLimit` |
| D9.12 | Keyset pages MUST stay stable under concurrent inserts (requires a unique ORDER BY tiebreak, emitted by the generator). | no test in the SDK: the tiebreak is generated code |
| D9.13 | The cursor secret MUST be read from the environment. | `TestCursorKeyFromEnv` |
| D9.14 | A cursor encoded under `CallerKey(key, parts…)` MUST decode only under the same key and caller parts; for any other caller it fails as `ErrCursorMalformed`. | `TestCallerKey_ACursorDoesNotDecodeForAnotherCaller` |
| D9.15 | `Forward(ctx)` MUST copy the incoming paging keys (boundaries, limit, total) onto the outgoing side as one set — dropping all three outgoing copies first, so a first-page request does not go out with stale boundaries; keeping every other outgoing key; not writing through to the parent context — and mark the context; with no incoming paging key it returns ctx unchanged. | `TestForward_CopiesIncomingPagingOntoOutgoing`, `TestForward_ReplacesStaleOutgoingPagingAsASet`, `TestForward_NothingWhenIncomingCarriesNoPaging`, `TestForward_DoesNotWriteThroughToTheParentsOutgoingMetadata` |
| D9.16 | `RelayPositionUnaryInterceptor` (and the in-process bridge, S21.19) MUST relay the page position a call made with a forwarded context answered with onto the calling method's response headers, only when the call succeeded; a call without the mark relays nothing. Position headers MUST round-trip through `PositionMD` / `PositionFromHeader`; `SetPosition` without a server transport is a no-op. | `TestRelayPositionUnaryInterceptor`, `TestPosition_RoundTrip`, `TestSetPosition_WithoutTransportIsANoop`, `TestConn_Invoke_RelaysThePagePositionOfAForwardedCall` |

**Deliberate limits.**
- Cursors are integrity-protected, not confidential: list request fields are visible to anyone who sees the URL.
- Cursors carry no expiry; they stay valid until the key or schema changes, and the cached total can be stale.
- A relayed position is set with `grpc.SetHeader`: once the calling method's response headers went out (it sent a header or a stream message), the relay is silently lost and the gateway builds no next/previous cursor. Two forwarded calls in one method both set the keys; `PositionFromHeader` takes the LAST value, so which page wins is the order the calls finished — forward the one call that serves the page.
- `Forward` is not refused on a direct call to the method's own served methods (`s.self`): the callee gets the marked context as it is, and its storage calls relay their positions onto the caller's response. Documented on `Forward`; nothing enforces it.
- The SDK binds a cursor to a caller only when the code that encodes and decodes it passes `CallerKey`; generated gateway code must use it for D9.14 to hold. Binding is a second line: D9.10 still requires authorization and scopes from the verified identity on every page.

## D10. Admin column sort selector

**Code.** `go/lib/listsort/metadata.go`.

**Purpose.** Carry `?sort_by=&sort_dir=` from the admin gateway to storage as a small integer
index in metadata `x-w17-sort-by`: `0` default, `2i+1` ascending, `2i+2` descending.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D10.1 | An unknown field MUST map to `0` (default order). | `TestIndexForField_UnknownFieldIsTheDefaultOrder` |
| D10.2 | A malformed or negative header MUST map to `0`. | `TestSortByFromIncomingMD_MalformedOrNegativeIsTheDefault` |
| D10.3 | Only an index travels, never a column name. | `TestEncodeSortByMD_OnlyAnIndexTravels` |

**Deliberate limits.**
- Storage evaluates the sort through a `CASE` expression in ORDER BY, which cannot use an index: every sorted admin page sorts the whole filtered set.
- An index beyond the column set falls back to the default order.

## D11. Bounded app-side materialization

**Code.** `go/lib/materialize/guard.go` — `NewGuard`, `Guard`; `go/lib/materialize/batch.go` — `FetchBatches`, `effectiveParallel`.

**Purpose.** Runtime safety for narrow-then-fetch plans: a row counter with a hard ceiling and a bounded-parallel batch fetcher.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `NewGuard(limit)` | — | `0` or a nil `*Guard` → unbounded but still counted |
| `batchSize` | — | `< 1` → one window |
| `maxParallel` | — | clamped to `[1, MaxOpenConnections-1]` when the pool size is finite |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D11.1 | Crossing the ceiling MUST return `RESOURCE_EXHAUSTED` naming the ceiling; the count is shared across goroutines. | `TestGuard_CrossingLimit_ResourceExhausted`, `TestGuard_Concurrent` |
| D11.2 | Parallel and sequential runs MUST return identical results in window order. | `TestFetchBatches_ParallelPreservesOrder` |
| D11.3 | The first error, or a recovered worker panic, MUST cancel the shared context, stop launching and discard partial results. | `TestFetchBatches_ErrorAborts`, `TestFetchBatches_ParallelPanicBecomesError` |
| D11.4 | Parent cancellation MUST surface as an error, never as a partial result. | `TestFetchBatches_PreCancelledContextNoLaunch` |
| D11.5 | A single call MUST NOT take the whole pool (one connection is reserved). | `TestEffectiveParallel*` |
| D11.6 | Inside a transaction, fetch windows MUST run sequentially on that transaction: when the request carries `w17-tx-id` or the context is marked with `WithinTx`. | `TestFetchBatches_InsideATransactionRunsSequentially` |

**Deliberate limits.**
- The ceiling counts rows, not bytes.
- Pool headroom is per call; many concurrent requests can still use the whole pool between them.
- Narrow and fetch are separate statements; on separate pooled connections they see different snapshots.
- A transaction the caller opened itself (a locked query on its own `*sql.Tx`) is invisible to the package; D11.6 holds for it only when the caller marks the context with `WithinTx`, so generated locked-query code must do so.

## D12. SQLite Unicode collation and stamp

**Code.** `go/lib/sqlitecollate/sqlitecollate.go` — `Register`, `Compare`; `go/lib/sqlitecollate/stamp.go` — `EnsureStamp`, `VerifyStamp`; `go/lib/sqlitecollate/fingerprint.go`.

**Purpose.** Register `W17_UNICODE` (UCA root, accent- and case-sensitive) and Unicode-aware
`upper()`/`lower()` on every SQLite connection, and stamp which collator built a database's indexes.

**Configuration.** `Register()` once per process before opening connections (idempotent).
`EnsureStamp` on the write side (migration applier), `VerifyStamp` on the read side (runtime).
Stamp table: `w17_collation`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D12.1 | `'Foo' != 'foo'`, `'a' != 'á'`, ordering follows UCA root (as MySQL `utf8mb4_0900_as_cs`), and `upper('café') = 'CAFÉ'`. | `TestRegister_UnicodeOrderingAndEquality`, `TestRegister_UnicodeUpperLower`, `TestCompare`, `TestFoldCase_TypeHandling` |
| D12.2 | Comparisons MUST be safe for concurrent use. | `TestCompare_SafeForConcurrentUse` |
| D12.3 | A database built with different Unicode tables MUST be reported with both fingerprints and a fix; an unstamped database is accepted. | `TestVerifyStamp_UnstampedAcceptedForeignTablesReported` |
| D12.4 | The fingerprint MUST derive from behaviour, not from a module version. | `TestFingerprint_StableAndOrderingDerived` |
| D12.5 | Equality and UNIQUE behaviour for canonically equivalent (NFC/NFD) strings and for strings differing only in ignorable characters MUST match PostgreSQL's deterministic collations: ties under UCA are broken by bytes. | `TestCompare_EqualityIsDeterministic` |
| D12.6 | `EnsureStamp` MUST recognise a database stamped by the comparison without the byte tie-break (same Unicode tables), rebuild every index using the collation and restamp it in one transaction; `VerifyStamp` MUST report such a database as a mismatch until then. | `TestEnsureStamp_UpgradesAPlainUCADatabase`, `TestLegacyFingerprint_IsThePlainUCABuildsStamp` |
| D12.7 | `EnsureStamp` MUST stamp a fresh database with `INSERT OR IGNORE` and judge the stamp it reads back, so appliers racing on one fresh database all succeed (the losers read the winner's stamp) instead of failing on the stamp row's primary key. | `TestEnsureStamp_TwoWritersOnAFreshDatabaseBothSucceed` |

**Deliberate limits.**
- SQLite does not order like PostgreSQL, which follows the database locale.
- MySQL `utf8mb4_0900_as_cs` still treats canonically equivalent and ignorable-character look-alikes as equal; D12.5 aligns SQLite with PostgreSQL, not with MySQL.
- `VerifyStamp` has no caller in the SDK: the generated runtime calls it at connect, so its read-side refusal is proven here only as a function (D12.3, D12.6).

## D13. Blob store for uploads

**Code.** `go/lib/kvfs/kvfs.go` — `BuildKey`, `Reader`, `SizedSeekableOpener`, `OpenSeekableSized`; `go/lib/kvfs/put.go` — `Put`, `Placement`, `ObjectKey`, `StageTempFile`; `go/lib/kvfs/local_fs/local_fs.go` — `New`, `EnsureRoot`, `PutFromTempFile`; `go/lib/kvfs/memory`; `go/lib/kvfs/s3/s3.go` — `ParseDSN`, `New`, `EnsureBucket`, `Driver`; `go/lib/kvfs/azblob/azblob.go` — `ParseDSN`, `New`, `EnsureContainer`, `Driver`; `go/lib/kvfs/store/store.go` — `Open`; the `W17Files` server is D18.

**Purpose.** Driver interface for uploaded files: atomic publish from a temp file, streaming and seekable reads, stat, delete, hash-sharded keys. `store.Open` picks the driver (a directory, an S3-compatible bucket or an Azure Blob container) from one URL; `kvfsgrpc` serves a business tier's stores over the `w17.common.files.W17Files` service for the non-Go business SDKs.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `BuildKey(bucketPath, objectKey, expectedObjects, maxPerBucket)` | `<bucket>/<hh>/<hh>/…/<objectKey>`; depth `ceil(log256(expected/maxPerBucket))`, `0` when flat | capped at 16 |
| `local_fs.New(root)`, `EnsureRoot(root)` | root created with mode 0755; published objects 0644; staging under `<root>/.w17-staging` | A key under `.w17-staging` is not an object key (D13.17) |
| `store.Open(ctx, url, ensure)` | `file:///<dir>` or an absolute path → `local_fs`; `s3://[<key-id>:<key>@]<bucket>[/<prefix>][?endpoint=…&region=…&profile=…&path_style=…]` → `kvfs/s3` (path-style whenever `endpoint` is set); `azblob://<account>/<container>[/<prefix>][?key=…\|sas=…][&endpoint=…][&client_id=…]` → `kvfs/azblob`; `ensure` (the writer) creates a missing directory, bucket or container | empty, relative, `file://host/…`, another scheme, half a key pair, a non-boolean `path_style` → error |
| S3 DSN (`s3.ParseDSN`) | default AWS credential chain, region `us-east-1` | `s3://[<key id>:<key>@]<bucket>[/<prefix>]?endpoint=…&region=…&profile=…&path_style=…`; half a key pair, no bucket, another scheme or a `path_style` that is not a boolean → error. An `endpoint` (a non-AWS store) implies path-style addressing unless `path_style=false` |
| Azure Blob DSN (`azblob.ParseDSN`) | endpoint `https://<account>.blob.core.windows.net`; without `key` or `sas` an Entra ID token — workload identity when `AZURE_FEDERATED_TOKEN_FILE` is set, the managed identity otherwise (`client_id` picks a user-assigned one) | `azblob://<account>/<container>[/<prefix>]?key=<account key>\|sas=<token, percent-encoded as one value>&endpoint=…&client_id=…`; query values are percent-decoded but a `+` stays a `+`; no or invalid account or container name, userinfo, an unknown or repeated parameter, a key that is not base64, a SAS without `sv`/`sig`, key with sas, `client_id` with key or sas, an endpoint that is not http(s) or has a query, an http endpoint without key or sas → error |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D13.1 | Readers MUST NOT observe a partially written object (same-filesystem rename; the cross-device fallback copies into a temp file in the destination directory, then renames). | `TestPutFromTempFile_CrossFS_ReaderNeverSeesPartialBody` |
| D13.2 | A failed cross-device publish MUST NOT truncate or delete an existing object. | `TestPutFromTempFile_CrossFS_CopyErrorPreservesPublishedObject` |
| D13.3 | Keys resolving outside the root MUST be refused: reads report `ErrNotFound`, writes and deletes error. | `TestLocalFS_PathTraversalContained` |
| D13.4 | A key MUST NOT reach outside the root through a symlink. | `TestLocalFS_DirectorySymlinkOutOfRootIsContained`, `TestLocalFS_NestedSymlinkOutOfRootIsContained`, `TestLocalFS_DanglingSymlinkOutOfRootIsRefused`, `TestLocalFS_ObjectSymlinkOutOfRootIsContained`, `TestLocalFS_SymlinksInsideRootStillWork`, `TestLocalFS_StagingDirSymlinkOutOfRootIsRefused` |
| D13.5 | A key that names the bucket root (empty, `.`, `a/..`) or a directory MUST NOT be treated as an object: Open, OpenSeekable and Stat return `ErrNotFound`, and Delete refuses it. | `TestLocalFS_RootAndDirectoryKeysAreNotObjects` |
| D13.6 | Delete MUST be idempotent; Open, Stat and OpenSeekable of a missing key MUST return `ErrNotFound`. | `local_fs_test.go`, `memory/*_test.go` |
| D13.7 | Keys MUST NOT carry a leading `/`, so upload and download paths agree across drivers. | `kvfs_test.go` |
| D13.8 | The published mode MUST NOT depend on which publish branch ran. | `TestPutFromTempFile_PublishedModeIsBranchIndependent` |
| D13.9 | A connection has ONE writer: the gateway for an upload connection, the business tier for one whose fields declare `upload.writer: BUSINESS`. Every other holder MUST receive only the `Reader` half. | `TestReader_CarriesNoWriteMethod` (the interface; the generated business `ClientSet` is not covered here) |
| D13.10 | `Put` MUST store the body under `BuildKey(placement.BucketPath, KeyFor(driver, sha256), …)` — `ObjectKey(sha256)`, or for an encrypting store (D22) a random value in the hash's place; the key an upload of the same field gets — and return that handle; two puts of one body MUST be two objects. | `TestPut_PlacesUnderTheFieldsLayoutAndReadsBack`, `TestPut_IdenticalBodiesAreDistinctObjects` |
| D13.11 | A body past `MaxSizeBytes`, or a failing driver, MUST store nothing and leave no staging file. | `TestPut_TooLargeStoresNothing`, `TestPut_DriverErrorCleansUp` |
| D13.12 | `Put`'s commit MUST be its own: a context that ends before it stores nothing, and once it returned a handle the object is stored whatever happens to the caller's distributed transaction afterwards (see the limits). | `TestPut_CancelledBeforeCommitStoresNothing` |
| D13.13 | `store.Open` MUST pick the driver from the URL alone and refuse anything else; a reader (`ensure` false) is refused a directory that does not exist rather than creating an empty one; no error repeats the URL's credentials. | `TestOpen_PicksTheDriverByURL`, `TestOpen_Refuses`, `TestParseDSN`, `TestParseDSN_Refuses` |
| D13.14 | The S3 DSN MUST carry the bucket, the key prefix, the endpoint, the region, the profile and an optional key pair (percent-encoded), with path-style addressing on for an endpoint unless turned off; a half key pair MUST be refused, and no refusal MUST echo the secret. | `TestParseDSN`, `TestParseDSN_Refuses` |
| D13.15 | The S3 driver's `PutFromTempFile` MUST be one PutObject and remove the staging file only after the store accepted it; a failed put leaves the staging file for the caller; a staging file that cannot be removed after a successful put is reported through `observx` and the put succeeds (the object is stored). | `TestLive_PutOpenStatDelete`, `TestLive_FailedPutKeepsTheStagingFile`, `TestPutFromTempFile_AStagingFileThatCannotBeRemovedIsNotAFailedPut` |
| D13.16 | The S3 driver MUST map a missing object to `ErrNotFound` — `NoSuchKey` on any call, a 404 without a body only on a HEAD (`Stat`, the bucket check) — and any other 404 (a wrong endpoint or path) to a store error, so a misconfigured store is not reported as a missing file and a Delete through it does not report success. | `TestLive_MissingIsErrNotFound`, `TestNotFound_ABare404IsMissingOnlyForAHead` |
| D13.17 | A `local_fs` key naming a file under the staging area (`.w17-staging/…`, however spelled) MUST be refused like a key outside the root: reads report `ErrNotFound`, Delete errors and removes nothing. | `TestLocalFS_StagingAreaIsNotAnObjectKey` |
| D13.18 | `OpenSeekableSized` MUST hand the size the caller already has to a driver that needs one (S3 opens without a second HEAD) and fall back to `OpenSeekable` for any other; the S3 reader MUST fetch lazily from the current offset and replay the first 512 bytes after a rewind instead of fetching them again. | `TestServeDownload_AnS3ImageIsOneHeadAndOneGet`, `TestServeDownload_S3RangesAreExact` (through the download handler, against a counting S3 endpoint) |
| D13.19 | The Azure Blob DSN MUST carry the account, the container, the key prefix, the endpoint and exactly one credential (account key, SAS, or a managed / workload identity with an optional client id); no refusal MUST echo a value of the DSN, and no store error MUST carry the account key or a SAS signature. | `TestParseDSN`, `TestParseDSN_Refuses`, `TestNew_ManagedIdentityDialsNothing`, `TestClean_CutsTheSASOutOfATransportError`, `TestLive_AWrongKeyIsRefused`, `TestLive_ContainerSAS` (`kvfs/azblob`) |
| D13.20 | The Azure Blob driver's `PutFromTempFile` MUST publish atomically — one Put Blob up to 32 MiB, staged blocks with ids unique to the upload committed by one Put Block List past it — and remove the staging file only after the store accepted it, with the S3 driver's failure rules (D13.15). | `TestLive_PutOpenStatDelete`, `TestLive_ALargeFileGoesInBlocks`, `TestLive_FailedPutKeepsTheStagingFile`, `TestPutFromTempFile_AStagingFileThatCannotBeRemovedIsNotAFailedPut` (`kvfs/azblob`) |
| D13.21 | The Azure Blob driver MUST map only `BlobNotFound` to `ErrNotFound` (Delete: success); a missing container or a 404 without that code is a store error. `EnsureContainer` MUST create the container only on `ContainerNotFound`, probing with a blob read so a container SAS passes. Ranged reads MUST behave as the S3 reader's (D13.18). | `TestNotFound_OnlyBlobNotFoundIsMissing`, `TestLive_MissingIsErrNotFound`, `TestLive_AMissingContainerIsNotAMissingFile`, `TestLive_EnsureContainerCreatesOnlyWhatIsMissing`, `TestLive_ContainerSAS`, `TestLive_RangeThroughServeContent` (`kvfs/azblob`) |

**Deliberate limits.**
- No `fsync` before or after rename; durability across power loss is not guaranteed.
- `local_fs` ignores the context (file I/O is not cancellable).
- The memory driver reads whole files into memory (test and development use).
- A file a business method stores with `kvfs.Put` is not part of its distributed transaction: when the transaction rolls back afterwards, the object stays, referenced by no row, and nothing collects it. Storing it from `distx.OnCommit` instead inverts the risk (the row commits, the store can still fail). Which order a method needs is its own decision; the upload path's `RollbackUploads` has no business-tier counterpart.
- The S3 driver's live tests run only against a reachable S3-compatible store (`W17_S3_ENDPOINT`); without one they skip unless `W17_REQUIRE_LIVE_S3=1`.
- The Azure Blob driver's live tests run only against Azurite or an account given by an account-key DSN (`W17_TEST_AZBLOB_DSN`); without one they skip unless `W17_REQUIRE_LIVE_AZBLOB=1`. Managed and workload identity are proven only to build without dialling; their token exchange needs Azure.

## D14. Redis HASH entity codec

**Code.** `go/lib/kvhash/kvhash.go`.

**Purpose.** Flatten a flat proto message into `HSET` field/value pairs and back. The stored layout is a public wire contract.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D14.1 | Field name MUST be the proto field name, with fixed text encodings per kind (bool `true`/`false`, decimal integers, `FormatFloat 'g' -1`, base64 bytes, enum by label with numeric fallback, Timestamp RFC 3339 nano UTC, Duration via protojson). | `TestMarshalUnmarshalRoundTrip`, `kvhash_extra_test.go` |
| D14.2 | Unset presence-bearing fields MUST be omitted so that null and zero stay distinct across a round trip. | `TestMarshalEntity_Proto3OptionalPresence` |
| D14.3 | Repeated, map, nested (non-WKT) and group fields MUST be refused on marshal and unmarshal. | refusal tests in `kvhash_test.go`, `kvhash_extra_test.go` |
| D14.4 | Durations MUST round-trip exactly across the `durationpb` range; an out-of-range Duration is refused on write. | `TestKvHash_Duration*` |
| D14.5 | A value that could not be read back (a Timestamp outside years 0001–9999 or with invalid nanos) MUST be refused on write. | `TestMarshalEntity_RefusesATimestampThatCannotBeReadBack` |
| D14.6 | `ClearedFields` MUST name every unset presence-bearing field `MarshalEntity` omits, so a writer that HDELs them in the same MULTI as its HSET removes the stored value of a cleared field. | `TestClearedFields_AnUpdateThatClearsAFieldRemovesIt` |

**Deliberate limits.**
- Missing hash fields read as proto defaults; unknown hash fields are ignored.
- `MarshalEntity` output written with HSET merges into an existing hash. A write that replaces an entity must DEL the key first or HDEL the `ClearedFields` in the same MULTI/EXEC; the codec does neither itself, so the generated writer must.

## D15. Redis eviction check

**Code.** `go/lib/kvposture/kvposture.go` — `WarnIfEvicting`.

**Purpose.** Warn at boot when a Redis that stores entities would evict keys without a TTL (`allkeys-*`).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D15.1 | The check MUST only warn and never block boot; an unreadable policy logs at debug level only. | `TestWarnIfEvicting_UnreadablePolicyLogsAtDebugOnly` |
| D15.2 | A nil client MUST be a no-op. | `TestWarnIfEvicting_NilClientIsSafe` |
| D15.4 | The policy MUST be read with `CONFIG GET maxmemory-policy` through the connection's `rueidis.Client` and judged on the live server. | `TestWarnIfEvicting_ReadsTheServersPolicy_Live` |
| D15.3 | Policy matching MUST be case- and space-insensitive. | `TestEvictsUntaggedKeys` |

**Deliberate limits.** Persistence (RDB/AOF) and `maxmemory` are not checked.

## D16. Column encryption (`CRYPTED_SECRET`)

**Code.** `go/lib/fieldcrypt/fieldcrypt.go` — `Parse`, `FromEnv`, `Keyring.EncryptDeterministic`, `Keyring.Decrypt`, `DevKeys`; `go/lib/fieldcrypt/shared.go` — `Init`.

**Purpose.** Encrypt column values so that the database alone, without the key, yields nothing. Deterministic mode for `unique` columns, randomised otherwise.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `W17_FIELD_KEYS=1:<b64 32 bytes>,2:<…>` | highest version encrypts randomised values, lowest version (`Keyring.DeterministicVersion`) encrypts deterministic values, all versions decrypt | empty → error; versions must be positive and unique; keys exactly 32 bytes (std, raw or URL base64) |
| `Init()` | installs the process keyring at boot | an error must fail the boot; shared helpers used before `Init` return a clear error |
| `DevKeys` | a fixed, public development keyring | `FromEnv` (and so `Init`) returns `ErrDevKeys` when any version of the keyring is the development key and `W17_ENV` is not `dev`; `Parse` does not check |
| `W17_ENV` | unset | only `dev` admits the development key |

**Construction.** HKDF-SHA256 derives an AES-256-GCM key and a separate MAC key from each
configured key. Randomised mode uses a 96-bit random nonce; deterministic mode derives the
nonce from an HMAC of the plaintext, truncated to 96 bits. Stored form: `w17c.<ver>.<r|d>.<base64url(nonce||ct||tag)>`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D16.1 | Randomised and deterministic values MUST round-trip, including the empty string; decryption is mode-agnostic. | `TestRandomised_*`, `TestDeterministic_*`, `TestDecrypt_IsModeAgnostic`, `TestRoundTrip_TheEmptyStringIsAValue` |
| D16.2 | A plaintext row (a value without the four-part `w17c.<version>.<mode>.<body>` envelope) MUST yield `ErrNotEncrypted`, distinct from a tampered or wrong-key value (authentication error) and from a value that carries the envelope but cannot be read as one — a non-numeric version, an unknown mode, a body that is not base64 or is shorter than the nonce — which MUST yield `ErrMalformed`. | `TestDecrypt_PlaintextIsReportedAsNotEncrypted`, `TestDecrypt_ATamperedValueIsDistinguishedFromPlaintext`, `TestDecrypt_AWrongKeyDoesNotSilentlyProduceGarbage` |
| D16.3 | An unknown key version MUST yield `ErrUnknownKeyVersion` naming the versions held. | `fieldcrypt_test.go` |
| D16.4 | After rotation, old versions MUST stay decryptable and new randomised writes MUST use the newest key. | `TestRotation_OldValuesStayReadableAndNewOnesUseTheNewestKey`, `TestDeterministic_StableAcrossRotation` |
| D16.5 | Deterministic values MUST be written under the lowest key version, so adding a key (in any listing order) leaves the ciphertext of a plaintext unchanged and equality lookups and UNIQUE enforcement keep working. | `TestDeterministic_StableAcrossRotation` |
| D16.6 | Error messages MUST NOT include plaintext, the stored value or key material, for every decryption failure (tampered, wrong key, unknown version, malformed, not encrypted). | `TestDecryptErrors_CarryNoStoredBytesPlaintextOrKey` |
| D16.7 | A missing or malformed keyring MUST fail the boot, not the first query. | `TestParse_*`, `shared_test.go` |
| D16.8 | `DevKeys` MUST be refused outside development: `FromEnv` and `Init` return `ErrDevKeys` unless `W17_ENV=dev`. | `TestInit_RefusesTheDevelopmentKeyOutsideDev` |
| D16.9 | Dropping the lowest key MUST move deterministic writes to the next lowest version, which `DeterministicVersion` names so a re-encryption can target it. | `TestDeterministic_DroppingTheLowestKeyMovesToTheNext` |

**Deliberate limits.**
- No protection against a compromised application host, which holds both data and key.
- Deterministic mode reveals equality of values by design.
- No associated data: an encrypted value is not bound to the row or column it is stored in. Adding it would change the stored format.
- Deterministic columns cannot be re-keyed gradually. They move to a new key only when the lowest key is dropped; before that, every deterministic value has to be rewritten under the version that becomes the lowest, as a maintenance step with writes to those columns stopped, not a background job.
- The deterministic nonce is a 96-bit truncated HMAC: two different plaintexts share a nonce with the probability of a 96-bit collision (around 2^48 distinct values under one key before it becomes likely).

## D17. Secret values and sources

**Code.** `go/service/secret/secret.go` — `Secret`, `New`; `go/service/secret/source.go` — `Resolver`, `NewResolver`; `go/service/secret/sopsenv/sopsenv.go` — `Rekey`; `go/service/secret/sealed.go` — `Seal`, `OpenSealed`, `CheckRecipient`; `go/lib/secretseal/secretseal.go` — `Seal`, `Open`, `ErrOpen`.

**Purpose.** `Secret[T]` makes accidental printing of a secret redact; `Resolver` loads declared secrets from the environment, an age-encrypted file or a plain dotenv file. `secret.Seal` puts a credential on an event as ciphertext to one age recipient; `secretseal` seals one environment value to a short-lived write grant's HPKE key (DHKEM(X25519), HKDF-SHA256, AES-256-GCM), bound to its address.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `W17_SECRETS_MODE` | `auto` | `plain`, `age`; anything else → error |
| `W17_SECRETS_FILE` | `.secrets` | unreadable → boot error |
| `W17_SECRETS_AGE_FILE` | `.secrets.age` | corrupt → boot error |
| `W17_SECRETS_AGE_KEY`, `W17_SECRETS_AGE_KEY_FILE` | fall back to `SOPS_AGE_KEY`, `SOPS_AGE_KEY_FILE` | bad key, or `age` mode without a key → boot error |

Precedence: environment, then age file, then plain file.

Deprecated since w17 0.3, removed in 0.4: the age file and `W17_SECRETS_MODE=age`. The console
is the only source of secret values (`w17ctl secrets set`; the deploy's `w17ctl secrets fetch`
hands them to the process as environment variables). A process that finds an age file (mode
`auto`) or runs in mode `age` logs `secret.AgeDeprecation` once, before anything can fail, and
otherwise behaves as before.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D17.1 | Every fmt verb, `String`, `GoString`, JSON and text marshalling and slog `LogValue` MUST emit `***` for a `Secret`. | `TestFmtVerbsRedact`, `TestJSONMarshalRedacts`, `TestSlogRedacts` |
| D17.2 | A `Secret` in an exported struct field MUST redact when the struct is printed. | `TestStructRedacts` |
| D17.3 | A `Secret` in an unexported struct field MUST redact under every fmt verb and through slog's text handler. | `TestUnexportedFieldRedactsInEveryVerb`, `TestUnexportedFieldRedactsInSlog` |
| D17.4 | Unmarshalling MUST load the value while it stays unprintable. | `TestUnmarshalLoadsButStaysRedacted` |
| D17.5 | Construction-time failures MUST fail the boot; lookups never fail. | `source_test.go`, `coverage_extra_test.go` |
| D17.6 | Source precedence MUST be environment, then age file, then plain file; the `SOPS_*` key variables are honoured as fallbacks. | `TestResolver_EnvWins`, `TestResolver_AgeRoundTripAndPrecedence`, `TestConfigFromEnv_SOPSInterop` |
| D17.7 | `sopsenv` MUST be byte-compatible with the sops dotenv format, bind each value to its key name as associated data, and verify the whole-file MAC before returning values. | `TestRoundTrip`, `TestDecrypt_RefusesTampering` |
| D17.8 | `Rekey` MUST refuse a tampered file and open the result for the new key only. | `TestRekey_KeepsValuesOpensForTheNewKeyOnly` |
| D17.9 | `Reveal`, `IsZero` and the unmarshalling methods MUST return the held value regardless of how it is stored. | `TestPointerRepresentationKeepsSemantics` |
| D17.10 | An age file found in mode `auto`, or mode `age`, MUST log the deprecation (naming `w17ctl secrets set` / `secrets fetch`) once per process, before a construction-time failure; a process that takes no age path MUST log nothing. | `TestResolver_AgePathWarnsDeprecation`, `TestAgeDeprecation_OnceAndNamesTheConsole` |
| D17.10 | The plain and age file sources MUST parse every line of the file whatever its length: a value longer than a line buffer neither ends the parse nor makes the keys after it resolve as absent. | `TestParseDotenv_ALongLineDoesNotDropTheKeysAfterIt` |
| D17.11 | `secret.Seal` MUST produce randomised base64 ciphertext to one age X25519 recipient that carries no part of the credential; `OpenSealed` MUST open it with the recipient's identity (a key file's content, comments and several identities included) and refuse another identity, an altered or non-base64 value, and a plaintext over 64 KiB. `CheckRecipient` refuses anything but an `age1…` recipient, so a configured recipient fails the boot rather than the first seal. | `TestSealOpen`, `TestOpenSealed_RefusesAValueOverTheCap`, `TestCheckRecipient` |
| D17.12 | `secretseal.Seal` MUST bind each value to its address — the grant id, the service and the key, with a version prefix, as the HPKE info — so it opens only with the grant's private key for the same address; every failure to open (wrong key, another address or grant, a tampered ciphertext) is the one `ErrOpen`. Two seals of one value differ, and a malformed public key is refused. | `TestSeal_OpensOnlyWithTheGrantAndTheAddress`, `TestSeal_IsRandomized`, `TestSeal_RefusesABadPublicKey` |

**Deliberate limits.**
- Plain dotenv values are taken literally: no quote stripping, inline comments or `export` prefix (`KEY="x"` yields `"x"` with the quotes).
- `Resolver.Lookup` returns a plain `string`; wrapping it in `Secret` is the caller's job.
- The value is held behind a pointer, so `==` on two `Secret`s compares identity, not content; compare `Reveal()` results where content equality is meant.

## D18. Business companion file server

**Code.** `go/lib/kvfs/kvfsgrpc/kvfsgrpc.go` — `NewServer`, `Conn`, `Placement`, `Reason*`, `Domain`.

**Purpose.** Serves a business tier's upload connections over gRPC (`w17.common.files.W17Files`:
Put, Open, Stat, Delete), mapped one to one onto the kvfs calls a Go business tier makes in-process,
so a business tier in another language stores and reads files exactly as a Go one does.

**Configuration.** None from the environment. `NewServer(conns, placements)`: the opened stores by
connection name (`Writable` for a connection the business tier writes) and the placement of every
field it writes files for. Put chunks are at most `MaxChunkBytes` (1 MiB).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D18.1 | The `W17Files` server MUST store a Put through `kvfs.Put` with the field's placement, so the handle and layout are a Go tier's byte for byte, and MUST store only after the end marker whose size matches the chunks: a stream that closes or is cancelled before it, even after half-close, stores nothing. | `TestRoundTrip`, `TestPutChunkingDoesNotChangeTheBody`, `TestPutEmptyBodyStoresAnEmptyObject`, `TestPutStoresOnlyAfterTheEnd`, `TestCancelledPutStoresNothing`, `TestCancelAfterHalfCloseStoresNothing` |
| D18.2 | The `W17Files` server MUST refuse a Put or Delete on a connection the business tier does not write (`FailedPrecondition`, `READ_ONLY_CONNECTION`), an unknown field or connection (`InvalidArgument`), a malformed stream or a chunk over 1 MiB (`BAD_REQUEST`), and a body past the placement's `MaxSizeBytes` (`FILE_TOO_LARGE`); every refusal carries an `ErrorInfo` in domain `w17.files`. | `TestPutRefusals`, `TestPutPlacementOnAMissingConnection`, `TestOpenStatDeleteRefusals`, `TestPutTooLarge`, `TestPutNoCap` |
| D18.3 | No `W17Files` status MUST carry a driver's own error text (a store root, a bucket URL, a credential); it goes to the process's error sink, the caller gets `STORE_ERROR`. | `TestStoreErrorsDoNotLeakTheDriverText`, `TestOpenReadFailureMidStream` |
| D18.4 | A handle with a dot-segment (`.`, `..`, the local driver's `.w17-staging`) MUST be refused `INVALID_ARGUMENT` `BAD_REQUEST` before the driver is asked: no call reads or deletes another request's in-flight upload. | `TestDotSegmentHandlesAreRefused` |

**Deliberate limits.**
- No idle timeout: a stalled Put holds the call and its staging file until the caller's deadline or
  cancellation, as `kvfs.Put` on a stalled reader does in a Go tier.
- Delete removes the original alone; its stored image variants go when they are next requested
  (E21.11).

## D19. Named stores and aliases

**Code.** `go/lib/storage/storage.go` — `EnvName`, `ObjectPath`, `KVPath`, `Kind`, `Eviction`,
`Feature`, `Access`, `NoExpiry`, `Err*`; `registry.go` — `Open`, `Config`, `StoreSpec`, `AliasSpec`,
`Registry` (`Instance`, `ObjectReader`, `ObjectWriter`, `KVReader`, `KVWriter`); `object.go`;
`kv.go`; `eviction.go`; `go/lib/storage/system/system.go` — `Open`, `Store`;
`go/lib/dpop/dpopstore/redis.go` — `NewRedisJTIStoreOnAlias`; `go/lib/geoip/gate.go` —
`FromEnvAlias`, `SharedAlias`.

**Purpose.** A store is a named storage declared once for the project (`(w17.project).stores`): an
object store (a directory, an S3 bucket, an Azure Blob container) or a KV store (a Redis). An alias
is a namespace on a store — a path with one writer. Generated wiring builds one `Registry` per tier
from the aliases that tier uses and injects the tier's handles; system features (DPoP replay, the
SSR page cache, the GeoIP cache) receive their alias's raw driver client by feature through
`storage/system`.

**Configuration.**

| Setting | Effect | Invalid / edge |
|---|---|---|
| `W17_STORE_<NAME>_DSN` | Where the store is, the same variable in every process: `file:///<dir>` or an absolute path, `s3://…[/<prefix>]`, `azblob://…[/<prefix>]` (an object store, D13's `store.Open`); `redis://`, `rediss://`, `?cluster=true` (a KV store, `lib/redis`). `<NAME>` is the store name upper-cased, every other character `_` | unset → "store `<name>` is not configured: set W17_STORE_<NAME>_DSN"; a scheme of the other kind → refused naming the store, the variable and the scheme |
| `StoreSpec.Legacy` | The 0.2 variables read when the store's own is unset, in order, with one warning | two set ones that differ → refused |
| `StoreSpec.DevOptional` + `Config.Dev` | Under `W17_ENV=dev` the store may stay unset; its system alias answers `ErrNotConfigured` | outside dev, as any unset store |
| `Config.ProjectStores` | Every store name of the project, the implicit `w17-dpop` included: a `W17_STORE_*` variable naming none of them is logged once with the declared names | a list without `w17-dpop` logs a shared env file's `W17_STORE_W17_DPOP_DSN` as a typo in every tier that does not open it |
| `AliasSpec.DefaultTTL` | A KV alias's `default_ttl` | on an object alias → refused |
| `StoreSpec.Crypted` + `Config.Keys` | The object store keeps every object encrypted (D22) with the field keyring: `Config.Keys`, else `W17_FIELD_KEYS` read through `Config.LookupEnv` (D16's rules, the development key only under `W17_ENV=dev`) | no keyring, or the development key outside dev → the boot is refused naming the store; on a KV store → refused |

**What codegen resolves before it builds a `Config`.** A tier's `Config` carries exactly the aliases
that tier opens, so the feature resolution happens in codegen, not here: per feature the domain's
own alias, else the project file's, else (DPoP replay only) the implicit `w17-dpop-replay` on the
implicit store `w17-dpop` — **one alias per feature per tier**, since two aliases of one feature
are refused (D19.11). `ProjectStores` (and a companion manifest's `project_stores`) lists every
store of the project including `w17-dpop`; the companion's `stores[]` and `aliases[]` never do
(`w17*` is reserved there, D20.5).

**Shares.** The kvfs drivers and `store.Open` (D13); `lib/redis`; D15 judges an entity
connection's Redis, D19 a store's declared eviction. Warnings are de-duplicated per process, so
two tiers of one composed process log each once.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D19.1 | A store's variable MUST be `W17_STORE_` + its name upper-cased with every character other than A–Z and 0–9 turned into `_` + `_DSN`; two stores of one variable MUST be refused. | `TestEnvName`, `TestCheckConfig_Refusals` |
| D19.2 | A store the tier needs whose variable is unset MUST refuse the boot with "store `<name>` is not configured: set W17_STORE_<NAME>_DSN" (`ErrNotConfigured`); only the store's own variable (and its declared legacy ones) is read, so a misspelt variable never opens another place. A set `W17_STORE_*` variable naming no store of the project MUST be logged once with the declared names; one naming another process's store MUST NOT; no value is ever logged. | `TestOpen_AnUnsetStoreIsNotConfigured`, `TestOpen_AMisspeltVariableIsNotReadAndIsLogged` |
| D19.3 | A value whose scheme does not fit the declared kind MUST refuse the boot, saying the declared kind and naming the store and the variable the value was read from (a legacy one as `<OLD> (the old name of W17_STORE_<NAME>_DSN)`), never the value. A driver's refusal of the value MUST name the store and that variable too, and MUST NOT repeat a credential the value carries: every driver error is redacted by one rule — `dsnredact` (userinfo, and `name=value` of a secret parameter: `password`, `secret_key`, an Azure `key` or `sas`, a SAS token's `sig`, `client_secret`, `AccountKey`, …), plus the value's own secrets (its userinfo password and the value of each secret query parameter, as written and as decoded) wherever they occur, a `file://` URL included. A secret shorter than 8 bytes MUST be replaced only as a whole token, never inside a word or a number, so a password `e` or `6` leaves the message readable. | `TestOpen_KindMustFitTheScheme`, `TestOpen_RefusalsNameTheVariableThatWasRead`, `TestOpen_DriverRefusalsAreRedacted`, `TestStoreErr_RedactsQueryCredentials`, `TestStoreErr_AShortSecretDoesNotGarbleTheMessage`, `TestOpen_Refuses` (kvfs/store) |
| D19.4 | A KV store's boot check MUST read `maxmemory` and `maxmemory-policy` (every master of a cluster): with `maxmemory 0` nothing is judged; with `maxmemory > 0` an `EvictionNone` store on a policy other than `noeviction` MUST refuse the boot naming the policy and the variable, and an `EvictionAllowed` store on `noeviction` MUST be logged once. A server that does not answer `CONFIG GET` MUST be logged once with the policy the store needs, and the boot goes on. On a cluster every answer that arrives MUST be judged, however many masters there are: a master that does not answer is logged once by address and does not hide one that did. A boot whose context is done MUST fail with the context's error (no registry), without logging a server as silent or spending that once-per-process warning. | `TestJudgePolicy`, `TestReadPolicy`, `TestEviction_AHiddenConfigIsLogged`, `TestReadMasters_ManyMastersDoNotBlock`, `TestCheckMasters_JudgesEveryAnswer`, `TestOpen_ADoneContextFailsAndKeepsTheWarning`, `TestCheckMasters_ADoneContextIsNotSilence`, `TestLive_RedisEviction`, `TestLive_RedisClusterEviction` |
| D19.5 | With the store's variable unset, its legacy variables MUST be read in order with one warning naming the old and the new variable; two set ones that differ MUST refuse the boot; the new variable MUST win over them. Values are compared byte for byte: `redis://h:6379` and `redis://h:6379/0` differ, and refuse. | `TestOpen_LegacyVariables` |
| D19.6 | An object handle MUST be the object's key under the STORE root (`<path>/<…>`, the DSN's bucket prefix below it), so a handle stored before aliases resolves unchanged; every object call MUST refuse a key that is not under the alias's path at a `/` boundary, that has an empty, `.` or `..` segment, a NUL, a backslash or another control byte (below 0x20, 0x7F), or whose part below the path has a segment starting with `.` (`ErrOutsideAlias`) — on the handle, on its `Reader()` (its seekable opens included) and on its writer `Driver()` alike. On a local store the key MUST also RESOLVE under `<root>/<path>`: a symbolic link inside one alias's directory, an alias directory that is itself a link, or a dangling link MUST NOT reach another alias of the store (`ErrOutsideAlias`). Any other resolve failure (a key below a file, `ENOTDIR`; an unreadable directory, `EACCES`) MUST be returned as itself, wrapped, never as `ErrOutsideAlias`. | `TestObject_HandlesAreStoreRootKeys`, `TestObject_KeysOutsideTheAliasAreRefused`, `TestObject_LocalSymlinksDoNotCrossAliases`, `TestObject_ResolveErrorsAreNotEscapes`, `TestLive_S3`, `TestLive_AzureBlob` |
| D19.7 | A tier that does not write an alias MUST get a reader of a distinct concrete type with no write method; neither it nor the `kvfs.Reader` it hands out can be asserted into a writer, and `ObjectWriter`/`KVWriter` on it MUST be refused. | `TestReadersCannotBecomeWriters`, `TestLive_S3` |
| D19.8 | Only a store opened for a writer (or a system alias) MUST create a missing directory, bucket or container; a reader MUST be refused a missing root. | `TestObject_OnlyTheWriterEnsuresTheRoot`, `TestLive_S3`, `TestLive_AzureBlob` |
| D19.9 | A KV handle MUST read and write the caller's key `k` as `<path>:<k>`; `Set` MUST apply the one TTL rule: `ttl > 0` is the TTL, `0` the alias's `default_ttl` and `ErrTTLRequired` without one (nothing written), `NoExpiry` (the smallest `Duration`, so no computed ttl means it by accident) no expiry, any other negative refused. | `TestKV_KeysArePrefixedAndTheTTLRuleHolds`, `TestLive_RedisKVAndDPoP` |
| D19.10 | A system feature's alias MUST NOT be reachable from the registry's app-facing API (`Instance`, the getters, `Aliases`); `system.Open` MUST resolve it by feature only, give a KV alias's client with the prefix `<path>:` and an object alias's driver confined to its path, and answer `ErrNotConfigured` for a dev-optional store left unset; a nil `*Store` (a typed nil in a feature's alias parameter) MUST answer an error, never panic. | `TestSystemAliasesAreNotAppHandles`, `TestOpenResolvesByFeature`, `TestDevOptionalStoreFallsBack`, `TestOpen_DevOptionalStore`, `TestANilStoreIsAnError` |
| D19.11 | A configuration codegen must never produce MUST be refused: an alias on an undeclared store, a key twice, a feature twice, DPoP replay on anything but a KV store of eviction NONE, GeoIP on a KV store, `default_ttl` on an object alias, eviction on an object store, a path that breaks the object (`/`-separated, no empty, `.` or `..` segment, no NUL, backslash or other control byte) or KV (`:`-separated `[a-z0-9_-]+`, so never a hash tag) rules. | `TestCheckConfig_Refusals`, `TestObjectPath`, `TestKVPath` |
| D19.12 | The DPoP replay store on an alias (`NewRedisJTIStoreOnAlias`) MUST key exactly as the 0.2 store with `WithRedisPrefix("w17:dpop:" + sub)` when the alias path is `w17:dpop`, so both see each other's jti entries; a sub-prefix that is empty, does not end in `:` or holds a brace MUST be refused. Its client is the store's (D21), which honours a request context's deadline: it cuts a replay-check call. | `TestDPoPOnTheImplicitAliasKeepsTheKeys`, `TestNewRedisJTIStoreOnAliasRefusesABadSubPrefix`, `TestLive_RedisKVAndDPoP` |
| D19.13 | With a GeoIP alias the last good database MUST be cached at `<path>/<source>.mmdb` (and its identity at `<path>/<source>.id`, `<source>` = `dbip`, `maxmind` or `file`), read back by a new process before any download; `<PREFIX>_GEOIP_CACHE_DIR` is then not used. A save MUST remove the old identity before it writes the database and the new identity, so no failure between the writes leaves a database under another's identity. The first `Shared`/`SharedAlias` call for a prefix decides its cache; a later call asking for the other MUST be logged once. | `TestAliasCacheIsOnTheStoreUnderTheSourcesKey`, `TestFromEnvAliasNamesTheCacheBySource`, `TestFromEnvAliasRefusesAnAliasThatIsNotAnObjectStore`, `TestAliasCacheNeverLabelsADatabaseAsAnother`, `TestSharedLogsACacheChoiceItIgnores` |

**Deliberate limits.**
- No process-global registry and no lookup by name: a tier holds only what generated wiring gave it.
- `storage/system` is importable by any Go code; keeping hand-written code from importing it is
  codegen's gate, not the language's. The guarantee is against reaching another tier's or a system
  feature's storage by accident, not against hostile code in the same process.
- Every process of a store reads the same value: a reader with read-only credentials is not
  supported.
- Two stores whose values name one bucket or one Redis server, or an S3 prefix changed between
  deploys, cannot be seen here.
- An object written with `Put(key, …)` replaces one already at that key; `PutPlaced` (the upload
  layout) never does.
- On a local store the resolved-path check and the driver's call are two steps: a link swapped in
  between by someone with filesystem access is not caught there (the store root's own containment,
  D13, still holds). The alias boundary is against API callers, not against the filesystem's owner.
- The eviction check runs once, at boot, against the masters of that moment: a replica promoted by a
  failover, or a master added later, is checked by the next boot only.

## D20. Business companion store server

**Code.** `go/lib/storage/storagegrpc/storagegrpc.go` — `NewServer`, `Placement`, `Reason*`,
`Domain`; `go/service/companion/companion.go` — `StoreSection`, `Register`.

**Purpose.** Serves a business tier's store aliases over gRPC (`w17.common.stores.W17Stores`: Put,
Open, Stat, Delete, KvGet, KvSet, KvDelete), mapped onto the D19 handles of the business tier's
registry, for a business tier in another language. It is served beside `W17Files` (D18), which
keeps serving 0.2 upload connections. The companion opens the registry from the manifest's
`companion.stores` section, reading each store's variable through the secret chain.

**Configuration.** `NewServer(reg, placements, opts...)` with `WithMaxPutBytes(n)`; the manifest's
`companion.stores` (`service`, `project_stores`, `stores[]` with `kind`, `eviction`, `legacy_env`,
`crypted` (the store's files kept encrypted with the field keyring, `W17_FIELD_KEYS`),
`aliases[]` with `kind`, `writable`, `default_ttl_ms`, `placements[]` with `bucket_path` under the
alias's path), which requires `"stores"` in the manifest's `requires`.

| Setting | Effect | Invalid / edge |
|---|---|---|
| `W17_STORES_MAX_PUT_BYTES` (companion, read through the secret chain) | Caps the body of a Put by name, every alias; unset or blank, `DefaultMaxPutBytes` (64 MiB). A field Put is capped by its placement's `max_size_bytes` | not a positive byte count (`0`, `-1`, `64MB`) → the companion refuses to start, naming the variable |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D20.1 | A Put MUST store by the field's placement (`kvfs.Put`, the field on the header's alias) or at `<path>/<name>`, and only after the end marker whose size matches the chunks; a body past the placement's cap (a field) or past the server's max put bytes (a name: `WithMaxPutBytes`, else `DefaultMaxPutBytes`) MUST be `TOO_LARGE` with `limit_bytes`, storing nothing and leaving no staging file. | `TestObjectRoundTrip`, `TestPutStoresOnlyAfterTheEnd`, `TestPutByNameIsCapped`, `TestRegisterCapsPutByName` |
| D20.2 | The server MUST serve only the registry's app-facing aliases with their access: a write to a reader alias is `READ_ONLY_ALIAS`, a system or unknown alias `UNKNOWN_ALIAS`, the other kind `WRONG_KIND`, a handle or name outside the alias `OUTSIDE_ALIAS`, a field of another alias `UNKNOWN_FIELD`; a handle below a stored object (`ENOTDIR` on a local store) `NOT_FOUND`, an unreadable directory `STORE_ERROR` — neither is `OUTSIDE_ALIAS`; every refusal carries an `ErrorInfo` in domain `w17.stores`. | `TestObjectRefusals`, `TestKV`, `TestResolveErrorsAreNotOutside` |
| D20.3 | `KvSet` MUST apply D19.9's TTL rule: no `ttl` is the alias's default (`TTL_REQUIRED` without one), `no_expiry` keeps the key, both together and a non-positive `ttl` are `BAD_REQUEST`. | `TestKV` |
| D20.4 | No status MUST carry a driver's own error text; it goes to the error sink, the caller gets `STORE_ERROR`. | `TestStoreErrorsDoNotLeakTheDriverText` |
| D20.5 | The companion MUST refuse a `companion.stores` section without `"stores"` in `requires` (and the reverse), a section that breaks its rules (service, kinds, eviction, unknown store or alias, a placement on an alias it does not write or whose `bucket_path` is not its alias's path or beneath it, a store name or alias key starting with `w17` in any case — the platform's), and a store left unconfigured, naming its variable; `W17_ENV` is read through the secret chain like the stores' variables. | `TestLoadStores`, `TestLoadStores_PlacementAtTheAliasPath`, `TestRegisterServesStores`, `TestRegisterRefusesAnUnconfiguredStore`, `TestStoresDevIsReadThroughLookup` |

**Deliberate limits.**
- No system access level over the wire: a companion tier cannot reach a system feature's store.
- No idle timeout on a stalled Put, as D18.

## D21. Redis client from a DSN

**Code.** `go/lib/redis/redis.go` — `Open`, `IsCluster`, `Client`, `Tx`, `ErrNil`, `ErrClusterServer`;
`go/internal/redisclient` — `client.go` (the `Client` and its operations, `Wrap`, `Driver`), `dsn.go` (`Parse`).

**Purpose.** Every Redis the runtime talks to — a KV store (D19), a generated KV connection, the
DPoP replay stores, the Redis bus and the request stream — is opened from one DSN by one parser,
into a `redis.Client`: w17's own type over the driver (rueidis). Generated code and every exported
SDK signature see only that type and its operations (GET, SET, DEL, EXPIRE, PERSIST, the hash
commands, MGET, a pipelined HGETALL batch, a MULTI … EXEC transaction); the SDK's own packages
that need more of Redis reach the driver through `redisclient.Driver`, which nothing outside the
SDK can import. A driver upgrade or replacement is therefore a change inside the SDK, never a
regeneration. Commands that goroutines issue at once are pipelined onto a few shared
connections (rueidis's auto-pipelining); a blocking read (`XREADGROUP BLOCK`) takes a connection of
its own from a bounded pool.

**Configuration.** `redis://` or `rediss://` (TLS, the host's name verified),
`[user:password@]host[:port][/db]`, and options:

| Option | Effect | Default | Invalid / edge |
|---|---|---|---|
| `cluster` | `true`: a cluster client that follows the slots from the host and every `addr=`; else one server | one server | not a boolean, or given twice → refused; a cluster with a database other than 0 → refused |
| `addr` | more cluster seed addresses (repeatable, comma-separated) | — | without `cluster=true` → refused |
| path `/N`, `db` | the database (`db` wins) | 0 | not a number → refused |
| `protocol` | RESP version | 3 (falls back to 2 on a server without `HELLO 3`) | other than 2 or 3 → refused |
| `client_name` | `CLIENT SETNAME` | — | — |
| `dial_timeout` | one connection's dial | 5 s | a number of seconds or a Go duration; not positive → the default |
| `read_timeout`, `write_timeout` | one timeout, the larger of the two: how long a connection waits for replies before it is closed and its commands fail | 3 s | not positive (`-1`, `0`) → no timeout |
| `max_retries` | retries of a read-only command after a network error | 3 | `0` or `-1` → none. A write is never retried |
| `min_retry_backoff`, `max_retry_backoff` | the wait between retries, doubling | 8 ms, 512 ms | not positive → no wait |
| `pool_size` | connections of the blocking-read pool | 10 × GOMAXPROCS | not positive → the default |
| `conn_max_lifetime` (`max_conn_age`) | a connection's lifetime | none | — |
| `conn_max_idle_time` (`idle_timeout`) | a blocking-pool connection idle this long is closed | 30 min | `-1` → never |
| `skip_verify` | skip the TLS name check | false | without `rediss://` → refused |
| `pool_fifo`, `pool_timeout`, `min_idle_conns`, `max_idle_conns`, `max_active_conns`, `max_concurrent_dials`, `conn_max_lifetime_jitter`, `read_only`, `route_by_latency`, `route_randomly`, `max_redirects` | go-redis pool and routing options: no meaning for a multiplexed client | — | refused, naming the option |
| any other option | — | — | refused, naming it |

Each connection has 128 KiB read and write buffers. Client-side caching is off.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D21.1 | Every option above MUST be mapped as stated, and every option it does not list, or lists as refused, MUST fail `Open` naming the option: no DSN option is dropped silently. | `TestParse` |
| D21.2 | Without `cluster=true` the client MUST talk to the one server (never guess a cluster from the server's answers); a MOVED reply MUST fail with `ErrClusterServer`, which says to add `cluster=true`. | `TestOpen_PicksTheClientTheDSNNames`, `TestHint_SaysToAddClusterOnMOVEDOnly`, `TestRedisBus_Cluster_ASingleServerDSNSaysToAddCluster` |
| D21.3 | A single-server client MUST be returned even while the server is unreachable (it dials again on use); a cluster client MUST fail `Open` when no seed answers. | `TestOpen_PicksTheClientTheDSNNames` |
| D21.4 | A read-only command MUST be retried at most `max_retries` times with the backoff; a write (a script included) MUST NOT be retried. | `TestRetryDelay_StopsAfterMaxAndBacksOff` |
| D21.5 | A context's deadline and its cancellation MUST end a call, a blocking read included; a call whose context is done already MUST fail at once without reaching a connection, and the next live call MUST be served. | `TestOpen_ADoneContextFailsAtOnce`, `TestRedisBus_FanOutGroupDestroyedOnClose_Embedded` |
| D21.6 | No exported SDK declaration MUST name a Redis driver type, and each `Client` operation MUST allocate no more than the driver calls it stands for. | `TestPublicAPI_NamesNoRedisDriverType`, `TestFacade_AllocatesNoMoreThanTheDriverCalls`, `TestClient_Operations` |

**Deliberate limits.**
- One multiplexed pipe per server is shared by every caller of a client: a large reply delays the
  commands queued behind it on that pipe.
- A pipelined connection is opened (or reopened after a failure) by the first call that needs it,
  and every call waiting on it shares the outcome. The dial ignores that call's cancellation, but
  the handshake does not: a call cancelled in the middle of a reconnect fails the calls waiting on
  it, once; the next call reconnects. (go-redis gave every call a connection of its own.)
- A cluster client's command builder panics on a multi-key command whose keys hash to different
  slots; every multi-key command the SDK and the generated code send is same-slot by construction
  (hash tags), each package's `…SameSlot…` test runs its commands through a cluster client.
- No Sentinel, no Unix socket.

## D22. Encrypted object store (upload `crypted`)

**Code.** `go/lib/kvfs/crypted/crypted.go` — `Wrap`, `Driver`, `Encrypt`, `PlainSize`, `StoredSize`,
`ErrCorrupt`; `go/lib/kvfs/put.go` — `KeyFor`, `ContentBlindKeyer`; `go/lib/storage/registry.go` —
`StoreSpec.Crypted`, `Config.Keys`; `go/service/companion` — `StoreEntry.Crypted`.

**Purpose.** Keep a store's objects encrypted, so that the bucket or the volume alone, without the
field keyring (D16), yields nothing. A process holding the keyring reads and writes through the
wrapper as through any driver (D13): uploads, downloads with Range, image variants, `Put`, the
companion's store server (D20).

**Format** (`W17CF1`). A 256-byte header — magic `W17CF1\n\0`, the length and text of the object's
random 256-bit data key sealed by the keyring (D16 randomised), an 8-byte random nonce base, zero
padding — then AES-256-GCM chunks of 64 KiB plaintext (the last shorter, possibly empty), nonce =
base ‖ uint32 index, additional data = sha256(header) ‖ uint32 index ‖ final flag.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| D22.1 | What a put stores MUST read back byte for byte (empty, one byte, chunk boundaries, several chunks); the store MUST hold no plaintext; `Stat`, `List` and `PlainSize` MUST report the plaintext size and `StoredSize` the stored one. | `TestDriver_RoundTripAndTheStoreHoldsNoPlaintext` |
| D22.2 | `OpenSeekable` and `OpenSeekableSized` (which takes the plaintext size) MUST seek to any offset without reading the chunks before it, and serve `http.ServeContent` Range requests. | `TestDriver_SeeksAndRanges` |
| D22.3 | A flipped byte, a cut-off last chunk, swapped chunks, another object's header, an extended object and a plain object MUST fail to read rather than return bytes. | `TestDriver_AnAlteredObjectIsRefused` |
| D22.4 | An object MUST open only with a keyring holding its key version; a rotated keyring MUST read old objects and seal new ones under its newest version. | `TestDriver_KeysAndRotation` |
| D22.5 | `PutFromTempFile` MUST remove the plaintext staging file only after a successful store, leave it after a failure, and leave no ciphertext staging file either way. | `TestDriver_AFailedPutLeavesTheStagingFile` |
| D22.6 | A key from `KeyFor` for an encrypting store, through the registry's confinement too, MUST carry nothing of the content's hash. | `TestKeyFor_ACryptedStoreGetsContentBlindKeys`, `TestOpen_ACryptedStoreKeepsItsFilesEncrypted` |
| D22.7 | `storage.Open` MUST open a `Crypted` store encrypted for a writer and a reader alike, and refuse the boot without a usable keyring, naming the store. | `TestOpen_ACryptedStoreKeepsItsFilesEncrypted`, `TestOpen_ACryptedStoreNeedsTheKeyring` |

**Deliberate limits.**
- A compromised process that holds the keyring reads everything, as with D16.
- A store is encrypted as a whole: a plain object put into it by other means does not open (D22.3),
  and nothing re-encrypts objects on a rotation.
- The object's size, its modification time and its key's bucket layout stay visible in the store.
