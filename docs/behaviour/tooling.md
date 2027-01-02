# Tooling

The tools a generated project uses to bring its stores up to date (schema and data migrations,
fixtures), to run its end-to-end and load suites, to mint development certificates, and to
digest plugin trees. Packages: `go/tooling/migrate` (with `migratecli`, `factory`, `binroots` and
the dialect appliers under `internal/`), `go/tooling/datamigrate`, `go/tooling/fingerprint`,
`go/tooling/e2e/runner`, `go/tooling/e2e/internal/runtime`, `go/tooling/e2e/stress`,
`go/tooling/certgen`, `go/tooling/pathguard`, `go/tooling/plugindigest`.

Database-backed tests for Postgres and MySQL run against the servers `W17_PG_DSN` and
`W17_MYSQL_DSN` (`mysql://user:pass@host:port/db`) name, and skip without them unless
`W17_REQUIRE_LIVE_MIGRATOR=1`, which CI sets so the lane cannot pass by skipping. Tests that
need a specially configured server start their own under the `dockertest` build tag. Redis
and NATS tests use embedded servers.

```
<binary> migrate apply|status|fetch|rollback      <binary> fixtures apply
 └─ migratecli.Dispatch → Main / Fixtures
     ├─ LoadLockView(w17/lock.yaml) → connection, pinned target id, target hash
     ├─ owned connections → warn about unpinned ones → DSNs from W17_TARGET_<CONN>
     ├─ artefacts: --migrations DIR  |  --fetch (gRPC, held in memory)
     └─ migrate.Run / RunRollback / Plan
          Plan: load *.json → recompute content hash → walk chain back from pinned target
                → replaced / off-chain head refusals → applied-head cutoff → squash-adopt decision
          Run:  extension preflight → schema prep → per migration:
                take run lock → re-read head under lock (moved forward → plan the connection again)
                → fake | adopt | drift gate → apply (or resume post-tx on Postgres)

generated e2e test → runner.RunScenario(steps, callers, opts)
  per step: expand input → pick token (+ device with WithSigner) → subscribe events (before the call)
            → REST / MCP / SSE call → expect | expect_error | expect_transport_error
            | expect_stream → await events
```

## Features

| ID | Feature | Code |
|---|---|---|
| T1 | Command dispatch of built-in roots | `go/tooling/migrate/migratecli/migratecli.go` — `Dispatch`; `go/tooling/migrate/binroots/binroots.go` — `Reserved` |
| T2 | `migrate apply` (CLI) | `go/tooling/migrate/migratecli/migratecli.go` — `Main`, `parseFlags`, `warnUnpinned`, `dsnSpecs`; `go/tooling/migrate/lockview.go` — `LoadLockView`, `TargetEnvVar` |
| T3 | `migrate status` | `go/tooling/migrate/migratecli/migratecli.go` — `reportStatus` |
| T4 | Artefact fetch (`migrate fetch`, `--fetch`) | `go/tooling/migrate/migratecli/fetch.go` — `fetchMigrations`, `fetchMigrationsReporting`, `appliedHeads`, `databaseID`, `transportFor`, `consoleTLSConfig`, `bearerCreds`; `go/tooling/migrate/migratecli/migratecli.go` — `runFetch`, `fetchHeads`; `go/tooling/migrate/lockview.go` — `MigrationSetFS`; `go/tooling/migrate/orchestrator.go` — `WriteMigration`; `go/tooling/migrate/replaced.go` — `WriteReplaced` |
| T5 | `migrate rollback` (CLI) | `go/tooling/migrate/migratecli/migratecli.go` |
| T6 | `fixtures apply` | `go/tooling/migrate/migratecli/fixtures.go` — `Fixtures`, `refuseStaleRender`; `go/tooling/migrate/fixtureseed.go` |
| T7 | Content hash | `go/tooling/migrate/content_hash.go` — `ContentHash`, `ContentHashWithPreflight`, `ContentHashMatches` |
| T8 | Chain selection | `go/tooling/migrate/orchestrator.go` — `chainFromTarget` |
| T9 | Artefact sources | `go/tooling/migrate/orchestrator.go` — `migrationsFSOf` |
| T10 | Plan, squash adopt and replaced heads | `go/tooling/migrate/orchestrator.go` — `Plan`, `planConnection`, `refuseReplacedHead`, `refuseHeadOffChain`; `go/tooling/migrate/replaced.go` — `ReadReplaced` |
| T11 | Apply run: ordering of side effects | `go/tooling/migrate/orchestrator.go` — `Run`, `runApplierCache`, `applyOrResume`; `go/tooling/migrate/extpreflight.go`; `go/tooling/migrate/schemaprep.go` |
| T12 | Fake apply | `go/tooling/migrate/orchestrator.go` — `applyFake`; `go/tooling/migrate/content_hash.go` — `preflightBound` |
| T13 | Drift gate | `go/tooling/migrate/pre_fingerprint.go` — `checkPreFingerprint` |
| T14 | Rollback planning and execution | `go/tooling/migrate/orchestrator.go` — `PlanRollback`, `RunRollback` |
| T15 | Dialect appliers and run locks | `go/tooling/migrate/internal/{postgres,mysql,sqlite,redis,nats,s3}/`; `go/tooling/migrate/factory/factory.go` — `FromTargets`, `SeedCandidate`; `go/lib/dsnredact` |
| T16 | Data migrations | `go/tooling/datamigrate/`; `go/tooling/migrate/internal/redis/datamigrate.go`; `go/tooling/migrate/internal/s3/datamigrate.go` |
| T17 | Dev apply, store state, snapshots, render provenance | `go/tooling/migrate/dev_apply.go` — `DevApply`; `store_state.go` — `StoreSchemaStateOf`; `snapshot.go`; `renderprov.go` — `StaleRenders` |
| T18 | Fingerprint and observation | `go/tooling/fingerprint/` — `Format`, `FingerprintHex`, `Observe` |
| T19 | E2E scenario and step contract | `go/tooling/e2e/runner/scenario.go` — `RunScenario` |
| T20 | E2E auth token threading | `go/tooling/e2e/runner/scenario.go`, `caller.go`, `stream.go` |
| T21 | E2E inputs, captures, generators | `go/tooling/e2e/internal/runtime/` — `context.go`, `interpolate.go`, `generator.go` |
| T22 | E2E matchers | `go/tooling/e2e/internal/runtime/matcher.go` |
| T23 | E2E REST caller | `go/tooling/e2e/runner/caller.go` — `ResolveREST`, `Call` |
| T24 | E2E MCP caller | `go/tooling/e2e/runner/mcp.go` |
| T25 | E2E streams and events | `go/tooling/e2e/runner/stream.go`, `events.go` — `Await` |
| T26 | Stress | `go/tooling/e2e/stress/` — `engine.go`, `report.go` — `Check` |
| T27 | Dev PKI | `go/tooling/certgen/certgen.go` — `EnsureCerts` |
| T28 | Path guard | `go/tooling/pathguard/pathguard.go` — `Join`, `Contains`, `ValidateRel` |
| T29 | Plugin digest | `go/tooling/plugindigest/plugindigest.go` — `Of`, `Check`, `Classify`, `ToolchainWritten`, `UncoveredSamples`, `Uncovered`, `Prune` |
| T30 | E2E device keys (DPoP) | `go/tooling/e2e/runner/devices.go` — `Devices`, `Signer`; `go/tooling/e2e/dpope2e/dpope2e.go` — `Signer`; `go/tooling/e2e/stress/caller.go` — `WithSigner`, `FireAs` |

## T1. Command dispatch of built-in roots

**Code.** `go/tooling/migrate/migratecli/migratecli.go` — `Dispatch`; `go/tooling/migrate/binroots/binroots.go` — `Reserved`

**Purpose.** The one entry a generated `main` calls: answers `migrate`, `fixtures` and help, and
refuses unknown bare words so that a mistyped verb never starts the server.

**Configuration.**

| Setting | Behaviour |
|---|---|
| `argv[0]` = `migrate` / `fixtures` | handled |
| `-h`, `--help`, `help` | usage printed, reported as handled |
| any other bare word | error "unknown command" |
| leading `-` | falls through to the generated main |
| no arguments | falls through; the server starts |

**Shares.** `binroots.Reserved`; the `health` command of `go/service/healthcheck`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T1.1 | An unknown verb MUST NOT start the server. | `TestDispatch_UnknownVerbIsRefused` |
| T1.2 | `--help` MUST NOT bind a port. | `TestDispatch_HelpDoesNotStartAServer` |
| T1.3 | Flags MUST fall through to the generated main. | `TestDispatch_FlagsStillFallThrough` |
| T1.4 | Every root listed in `binroots.Reserved` MUST be answered by the binary; a root the generated main relies on (such as `health`) MUST NOT be refused as unknown, and `Reserved` MUST list only roots that exist. | `TestDispatch_AnswersForEveryReservedRoot`, `TestDispatchChain_AnswersEveryReservedRoot` |

## T2. `migrate apply` (CLI)

**Code.** `go/tooling/migrate/migratecli/migratecli.go` — `Main`, `parseFlags`, `warnUnpinned`, `dsnSpecs`; `go/tooling/migrate/lockview.go` — `LoadLockView`, `TargetEnvVar`

**Purpose.** Apply every pending migration up to each owned connection's pinned target.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `--lock` | `w17/lock.yaml` | — |
| `--migrations` | `w17/migrations` | `apply` and `status` read the replaced list beside the connection directories (`w17-replaced.json`, written by `migrate fetch`, see T4.10); a pinned connection it does not cover is named in a warning, an unreadable one is refused (T2.17) |
| `--fetch` | off | see T4 |
| `--console ADDR` | `W17_CONSOLE_ADDR` | flag overrides the variable |
| `--dry-run` | off | refused together with `--fake` |
| `--fake` | off | see T12 |
| `--checks` | off; `W17_MIGRATE_CHECKS=1` (also `true`/`yes`/`on`) turns it on | `apply` and `rollback`; runs each migration's checks for that direction before its body: forward checks on `apply` (see T2.11–T2.15), down checks on `rollback` (T5.5–T5.7) |
| `--log-format` | `text` | `text` or `json`; anything else refused |
| `--parallel N` | the data migration's own setting | `<= 0` keeps the migration's own setting |
| `--lock-wait D` | 5m (`migrate.DefaultLockWait`) | how long `apply` and `rollback` wait for another run's run lock; `0` fails at once |
| `--allow-no-dsn` | — | `fixtures apply` only; on `apply`, `status`, `rollback` and `fetch` refused with a message naming `fixtures apply` |
| DSN | `W17_TARGET_<CONN>` (connection name upper-cased, `-` → `_`) | no flag accepts a DSN or a token |
| `--timeout D` | 30m (`fixtures apply`: 10m, see T6) | `apply` and `rollback`: deadline of the whole run; `0` = no deadline. A run it stops is stopped mid-migration (Postgres rolls the body back and resumes a skirt from its cursor; MySQL may stop mid-DDL), so a migration known to run long needs a longer `--timeout`, not a retry |
| A flag the verb does not read | — | refused, naming the verbs that read it (`status --fake`, `apply --to`, `apply --domain`, …) |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T2.1 | A served connection without a pin MUST be named in a warning before DSNs are resolved or artefacts fetched. | `TestApplyAndStatus_WarnAboutAServedConnectionWithNoPin`, `TestUnpinned_IsReportedBeforeDSNsAndFetching` |
| T2.2 | A pinned connection without a DSN MUST fail, naming the variable. | `TestDsnSpecs_MissingDSNNamesTheVariable` |
| T2.3 | An unpinned connection MUST NOT require a DSN. | `TestDsnSpecs_UnpinnedConnectionNeedsNoDSN` |
| T2.4 | No flag MUST accept a DSN or a token. | `TestFlags_OfferNoWayToPassADSN` |
| T2.5 | A bundle that matches no lock connection MUST fail instead of reporting "nothing pending". | `TestBuildConfig_NoMatchingConnectionIsAnError` |
| T2.6 | Fetched artefacts MUST pass the same loader and hash check as artefacts on disk. | `TestMigrationSetFS_RefusesATamperedBody` |
| T2.7 | Two distinct connections MUST NOT resolve to the same DSN variable. | `TestDSNVariable_TwoConnectionsCannotShareOne`, `TestDSNVariable_DistinctNamesPass` |
| T2.8 | A connection listed twice in the lock MUST be refused by planning and rollback planning before any applier is used. | `TestRun_RefusesAConnectionListedTwice` |
| T2.9 | Every flag a verb accepts MUST take effect on that verb. | `TestParseFlags_AllowNoDSNOnlyOnFixtures`, `TestParseFlags_AFlagTheVerbDoesNotReadIsRefused`, `TestFlagVerbs_CoversEveryDefinedFlag` |
| T2.10 | `--allow-no-dsn` on any verb other than `fixtures apply` MUST be refused with a message naming where it applies. | `TestParseFlags_AllowNoDSNOnlyOnFixtures` |
| T2.11 | With `--checks` (or `W17_MIGRATE_CHECKS=1`), a forward check of a pending migration that counts rows MUST refuse that migration before its body runs, naming the check, the row count and its rationale. | `TestRun_ChecksRefuseAViolatingMigration`, `TestApply_ChecksReachTheRun` |
| T2.12 | Without `--checks` and the setting, no check MUST run. Down checks MUST NOT run before an apply. | `TestRun_ChecksAreOptIn`, `TestRun_ChecksPassAndSkipDownChecks`, `TestChecksFlagAndSetting` |
| T2.13 | With `--checks`, a store that cannot run checks MUST refuse a migration that carries some, not skip them. | `TestRun_ChecksRefuseWhereTheyCannotRun` |
| T2.14 | A check MUST be bound by the migration's content hash (the loader refuses an artifact carrying unbound checks; `--checks` asks again before one runs), MUST be a single SELECT built only from the words and functions the planner's probe templates use (an allowlist, tokenized per dialect; any identifier, quoted or not, before a `(` is a call) or a call or parenthesized group the same migration's up body contains token for token outside its strings and comments (an expression index's probe repeats the author's expression; a `;` and unbalanced parentheses stay refused; the body is tokenized as its server reads it — non-ASCII dollar tags, MySQL `/*! */`/`/*+ */` as comments, SQLite `[…]` identifiers — or admits nothing), and MUST run on its own connection — never the run lock's, which is asked again after the checks — read-only with a statement timeout, reporting a failure by error code only. | `TestChecks_AreBoundByTheDigest`, `TestContentHash_BindsEveryCheckField`, `TestValidateCheckSQL`, `TestValidateMigrationCheckSQL`, `TestValidateMigrationCheckSQL_BodyReadAsTheServerReadsIt`, `TestRunCheck_WithoutTheTempFileLimitPrivilege_Live`, `TestRunCheck_CountsAndCannotWrite_Live` (Postgres, MySQL), `TestRunCheck_CountsAndCannotWrite` (SQLite) |
| T2.15 | On Postgres a check MUST run in one process (`max_parallel_workers_per_gather = 0`) with `work_mem` lowered to at most 64MB, for any role; as a role that may set `temp_file_limit` (a superuser, or one granted `SET` on it) it MUST run under `temp_file_limit = 1GB`, and a probe spilling past it MUST fail with SQLSTATE 53400, reported by that code alone. A role that may not set it MUST still run its checks, under the `temp_file_limit` a superuser set for the role or database (if any) and the statement timeout. | `TestRunCheck_TempFileLimitBoundsASuperuser_Live`, `TestRunCheck_ANonSuperuserIsBoundByItsRoleLimit_Live`, `TestRunCheck_WithoutTheTempFileLimitPrivilege_Live` |
| T2.16 | A check of severity `WARN` that counts rows MUST NOT refuse its migration: the count, the rationale and the probe MUST be printed and the migration applied. It MUST still be validated, run and refused-when-it-cannot-run as T2.13–T2.14 say, a `REFUSE` check beside it MUST still refuse, and the severity MUST be bound by the content hash — written only when `WARN`, so a check minted without it keeps its digest, and flipping it either way breaks the digest. The planner gives this severity to the orphan probe of a foreign key added to a table that already exists, which the migration adds without failing on its orphans. `migrate fetch` / `apply --fetch` MUST send `understands_check_severity`; the console refuses a payload with a WARN check to a request without it, naming `w17ctl update --all`. | `TestRun_WarnCheckReportsAndApplies`, `TestRun_WarnCheckDoesNotWeakenOtherChecks`, `TestChecks_SeverityIsBoundByTheDigest` |
| T2.17 | `apply` and `status` with `--migrations` MUST judge the set by the replaced list it carries (T10.4). A pinned connection the list does not cover (a directory fetched by an older binary, or assembled by hand) MUST still apply, after a warning naming the directory, `w17-replaced.json`, the connections and `migrate fetch`; a list that is present but cannot be parsed, or has an unknown version, MUST refuse the run, as it would otherwise read as "nothing replaced". | `TestApplyMigrations_DirWithoutAReplacedListWarns`, `TestPlan_RefusesAnUnreadableReplacedList`, `TestFetchThenApply_RefusesAHeadTheConsoleReplaced` |

**Deliberate limits.**
- Unpinned connections are warned about, not refused: a KV connection can stay unpinned for good.
- `--checks` runs none for `--fake` or for a Postgres migration resumed in its post-transaction
  phase.
- A check's disk is bounded on Postgres only as far as the role allows. `temp_file_limit` is a
  superuser setting: a migration role that is neither a superuser nor granted
  `SET ON PARAMETER temp_file_limit` (Postgres 15+) cannot lower it, and its probe's sorts and
  hashes may spill to temp files until the 30-second statement timeout ends it — unless a
  superuser set a limit for the role or database (`ALTER ROLE <role> SET temp_file_limit = '1GB'`),
  which then applies. The memory bound (`work_mem`, one process) holds for every role. MySQL
  bounds a check by `max_execution_time`; SQLite runs it in-process under the context deadline.
- The console renders each dialect's probes in its own SQL and does not carry a probe a dialect
  cannot express (the plan's risk findings name it), so a MySQL or SQLite migration carries fewer
  checks than its Postgres twin.

## T3. `migrate status`

**Code.** `go/tooling/migrate/migratecli/migratecli.go` — `reportStatus`

**Purpose.** Report pending migrations and change nothing.

**Configuration.** The flags of `migrate apply`, plus `--exit-code` (pending migrations give a
non-zero exit). Timeout 5 minutes. On Postgres the applied head and the migration phase are read
from the catalogue; a ledger without the post-transaction phase column is read as all-complete,
and the column is added only on the apply path.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T3.1 | `--exit-code` MUST turn pending migrations into a non-zero exit. | `TestReportStatus_ExitCode` |
| T3.2 | `status` MUST NOT write to the database, alter the ledger, or take locks that block on an in-flight migration. | `TestAppliedHead_IsReadOnlyOnALegacyLedger_Live`, `TestAppliedHead_IsReadOnlyAndDoesNotWaitBehindAMigration_Live` |

## T4. Artefact fetch (`migrate fetch`, `--fetch`)

**Code.** `go/tooling/migrate/migratecli/fetch.go` — `fetchMigrations`, `fetchRefusal`, `transportFor`, `consoleTLSConfig`, `caPool`, `bearerCreds`; `go/tooling/migrate/migratecli/dpop.go` — `fetchCredentials`, `fetchAuth`, `loadDeviceKey`, `dpopOrigin`, `dpopCreds`; `go/tooling/migrate/migratecli/fixtures.go` — `fetchSeeds`; `go/tooling/migrate/lockview.go` — `MigrationSetFS`; `go/tooling/migrate/orchestrator.go` — `WriteMigration`

**Purpose.** Download migration artefacts from the console. `migrate fetch` writes them under
`--migrations`, with the console's replaced list beside them; `apply --fetch` keeps both in
memory. Every fetch that can read a target database reports its applied head, for the console's
refusal to replace a migration some database applied (`w17ctl migrate replace`).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `W17_CONSOLE_ADDR` | required | `grpcs://` or bare `host:port` → TLS 1.2+; `grpc://` → plaintext |
| `W17_TOKEN` | none (no bearer sent) | — |
| `W17_DPOP_KEY` | unset: the token is sent as `Bearer` | the path of a PKCS #8 PEM (P-256 or Ed25519): the token is sent as `DPoP` with a proof per call (RFC 9449), the console's nonce learned and a `use_dpop_nonce` refusal retried once; a missing or unparsable file, or one writable by group or others, is refused before dialing |
| `W17_CONSOLE_DPOP_ORIGIN` | derived from the address: `https://host[:port]`, port 443 omitted, for every scheme | the origin proofs are signed for (htu = origin + gRPC method), for a console dialed by a name its configuration does not use |
| `W17_CONSOLE_ORG` | none | sent as `w17-org` metadata |
| `W17_CONSOLE_CA` | system roots | additional PEM roots; an unreadable file leaves verification against system roots, which then fails |
| `W17_CONSOLE_TLS_SKIP_VERIFY` | off | `true` (case-insensitive) |
| Response size | 256 MiB maximum | — |

Unpinned connections are not requested; when every connection is unpinned the console is not
contacted. `fixtures apply --fetch` dials the same way.

Applied heads (`FetchMigrationsRequest.applied_heads`) are read from each pinned connection's
database before the request: by `apply --fetch` and `status --fetch` for every connection, by
`migrate fetch` for the connections whose `W17_TARGET_<CONN>` this environment holds (a
workstation holds none and reports nothing; the read is bounded to 30 seconds). Each report
carries a database id: the first 16 bytes, hex, of SHA-256 over the DSN's lower-cased scheme
(`postgresql` → `postgres`) and host plus its path, without credentials or query string. A
database that cannot be read is skipped without a message; an empty head is sent only with an id.

The replaced list (`FetchMigrationsResponse.replaced`: connection → replaced id → its
replacement) goes to Plan as `Config.Replaced` on `--fetch`; `migrate fetch` writes it to
`<--migrations>/w17-replaced.json` (`{"version": 1, "connections": {…}}`), outside every
connection directory because the loader parses every `*.json` there as a migration.

A console whose auth binds devices issues a deployment's machine-account token for the public
half of a key the deployment holds: `W17_DPOP_KEY=<file> w17ctl key public` makes the key and
prints that half. `W17_DPOP_KEY` and `W17_CONSOLE_DPOP_ORIGIN` mean what they mean to w17ctl.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T4.1 | The default transport MUST be TLS with system roots. | `TestFetch_DefaultTransportIsTLSWithSystemRoots` |
| T4.2 | The bearer MUST NOT be sent in clear by default. | `TestFetch_BearerIsNotSentInClearByDefault` |
| T4.3 | An `Unauthenticated` reply MUST produce a message naming `W17_TOKEN`, and `W17_DPOP_KEY`: to set it on an unsigned call, to unset it (or match the token to it) on a signed one, to replace the key on `DEVICE_REVOKED`; with a key and no token nothing is signed, and the message MUST NOT say it was. `fixtures apply --fetch` MUST explain its refusals the same way, under its own name. | `TestFetch_UnauthenticatedNamesW17Token`, `TestFetch_RefusalNamesTheDeviceKey`, `TestFetch_KeyWithoutTokenIsNotCalledSigned`, `TestFixturesFetch_SignsAndExplainsTheRefusal` |
| T4.7 | Without `W17_DPOP_KEY` (unset or empty) the token MUST go as a plain `Bearer` with no proof. With it, every call MUST carry `DPoP <token>` and a proof the SDK's verifier accepts for that token, key and origin, a nonce challenge MUST be answered by one retry, and the org header MUST still ride. | `TestFetch_NoDPoPKeySendsPlainBearer`, `TestFetch_DPoPKeySignsTheCallAndAnswersTheNonceChallenge`, `TestFetch_DPoPOriginOverride`, `TestDPoPOrigin` |
| T4.8 | A key file that is missing, does not parse, or is writable by group or others MUST be refused with a message naming it, before the console is dialed; one only readable by others (a mounted secret) MUST be used. | `TestFetch_UnusableDPoPKeyIsAClearError` |
| T4.4 | Fetched artefacts MUST be written only under `--migrations`: a connection name or migration id that is not one plain path segment (no separator, `:`, `.`/`..` or control character) MUST be refused before anything is written, and every write MUST pass the path guard (T28). | `TestWriteMigration_RefusesPathShapedNames`, `TestWriteMigration_PlainNamesLandUnderRoot` |
| T4.6 | An in-memory fetch (`--fetch`) MUST apply the same segment rule to connection names and ids as a fetch to disk. | `TestWriteMigration_RefusesPathShapedNames` |
| T4.5 | A fetched set MUST contain only the requested connections, and a duplicate `(connection, id)` MUST be refused. | `TestFetch_KeepsOnlyRequestedConnections`, `TestFetch_RefusesADuplicateMigration`, `TestMigrationSetFS_RefusesADuplicate` |
| T4.9 | `apply --fetch`, `status --fetch` and `migrate fetch` (for connections whose DSN it holds) MUST send each readable pinned database's applied head with its database id; the id MUST NOT depend on credentials or query parameters; an unreadable database MUST be skipped, not fail the fetch; an empty head without an id MUST NOT be sent; a fetch without a DSN MUST send no head and still write the artefacts. | `TestAppliedHeads_ReportsWhatEachDatabaseApplied`, `TestAppliedHeads_AnEmptyHeadWithoutAnIdIsNotSent`, `TestDatabaseID_IsTheLocationWithoutCredentials`, `TestFetch_SendsTheAppliedHeadsAndReturnsWhatWasReplaced`, `TestFetchThenApply_RefusesAHeadTheConsoleReplaced`, `TestFetch_WithoutADSNReportsNoHeadAndStillWrites` |
| T4.10 | `migrate fetch` MUST write the console's replaced list to `w17-replaced.json` beside the connection directories, recording every fetched connection (with no entries when nothing on it was replaced) and keeping the entries of connections it did not fetch, so a later `apply --migrations` refuses a replaced head exactly as `apply --fetch` does. The list MUST be written before the first artefact (an interrupted fetch never leaves artefacts without it), and every file the package writes for a deploy to read back MUST go aside, synced and renamed (`writeFileWhole`). | `TestFetchThenApply_RefusesAHeadTheConsoleReplaced`, `TestWriteReplaced_KeepsOtherConnectionsAndRecordsEmptyOnes`, `TestRunFetch_WritesTheReplacedListBeforeTheFirstArtefact`, `TestArtefactWrites_GoThroughWriteFileWhole` |
| T4.11 | Every artefact `migrate fetch` writes (migrations, fixture seeds, the render manifest, the current-schema file) MUST replace the old file whole — written aside in its directory, synced, renamed over it — so a reader of a shared volume never sees a truncated one. | `TestWriteMigration_ReplacesTheArtefactWhole` |

**Deliberate limits.**
- The applied-head report is best effort and is the console's first guard, never the only one:
  two databases reached by the same URL in different networks share a database id, and a later
  report from one can lift the other's block; `migrate apply` refuses a replaced head on its own
  (T10.4).
- The replaced list on disk is not bound by the lock or any content hash. It can only add
  refusals; whoever can delete it can delete the artefacts too.

## T5. `migrate rollback` (CLI)

**Code.** `go/tooling/migrate/migratecli/migratecli.go`

**Purpose.** Roll back applied migrations down to a named id.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `--to ID` | required | `--to=""` explicitly means "roll back everything" |
| `--dry-run` | off | prints `down_pre_tx`, then `down_sql` |
| `--checks` | off; `W17_MIGRATE_CHECKS=1` turns it on | runs each migration's down checks before its down body (T5.5–T5.7) |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T5.1 | Rollback without `--to` MUST be refused. | `TestRollback_RefusesWithoutTo` |
| T5.2 | An explicit empty `--to` MUST be accepted. | `TestRollback_ExplicitEmptyToIsAccepted` |
| T5.3 | `--dry-run` MUST print the pre-transaction half before the down SQL. | `TestRunRollback_DryRunPrintsPreTx` |
| T5.4 | A non-empty `--to` that is not the id of a migration on one of the connections being rolled back MUST be refused, planning nothing. | `TestPlanRollback_RefusesAnUnknownTarget` |
| T5.5 | With `--checks` (or `W17_MIGRATE_CHECKS=1`), a down check of a migration being rolled back that counts rows MUST refuse that rollback before its down body runs, naming the check, the row count and its rationale; it MUST be validated, run and reported as T2.14 says, with the migration's down body (and its up body) as the body it may repeat, and the run lock asked again before the down body. | `TestRollback_ChecksRefuseAViolatingRollback`, `TestRollback_ChecksReachTheRun` |
| T5.6 | Without `--checks` and the setting, no down check MUST run; forward checks MUST NOT run before a rollback. | `TestRollback_ChecksAreOptIn`, `TestRollback_ChecksPassAndSkipForwardChecks`, `TestChecksFlagAndSetting` |
| T5.7 | With `--checks`, a store that cannot run checks MUST refuse a rollback whose migration carries down checks, not skip them. | `TestRollback_ChecksRefuseWhereTheyCannotRun` |

## T6. `fixtures apply`

**Code.** `go/tooling/migrate/environment.go` — `CheckFixtureGroup`, `DeployedEnvironment`; `go/tooling/migrate/migratecli/environment.go` — `recordEnvironment`, `runAdopt`; `go/tooling/migrate/migratecli/fixtures.go` — `Fixtures`, `seedScope`, `routeSeeds`, `refuseStaleRender`; `go/tooling/migrate/fixtureseed.go` — `WriteFixtureSeed`, `FixtureSeed.Connection`; `go/tooling/migrate/internal/postgres/postgres.go` — `ExecSeed`

**Purpose.** Seed console-rendered fixture statements of the binary's own domain(s) into one owned relational connection.

**Scope.** The image ships the project's whole rendered fixtures tree, so a binary must pick its
own rows out of it. Two rules do that, in this order:

1. **Domain.** `Options.Domains` names the domain(s) the binary serves (the generated main passes
   its storage tier's domain). With no `--domain` the run reads exactly those; a `--domain` naming
   any other domain is refused. Empty `Options.Domains` (a binary generated before the field, or a
   harness) puts every domain in scope.
2. **Connection.** A rendered seed records the connection the renderer put its domain on
   (`FetchFixtureSeedResponse.connection`, written into the `.seed.json` and returned by
   `--fetch`), the rule `w17ctl stack build` routes by. A seed naming a connection the binary does
   not serve is refused when the scope was chosen (own domains or `--domain`), and skipped with a
   note when every domain is in scope. The named connection is the seed target unless the binary
   serves it with a store that cannot seed — judged by its dialect (`Options.Dialects`, generated), else its DSN scheme, never by whether a DSN is set (an older console recorded a domain's first relational
   store, e.g. MySQL, for a fixture on Postgres): then it is ignored with a note and the seedable
   connection is inferred. An explicit `--connection` wins over the rendered name with a note
   (openSeedTarget still refuses one the binary does not serve or that cannot seed); seeds naming
   two seedable owned connections ask for `--domain`. A seed
   with no recorded connection (an older render) falls back to `--connection` or the
   single-candidate inference.

**Environment.** A deployed container names its environment in `W17_ENV` (`dev` and `local` are the
local stack, as is an unset one). The first seed there records the name on each Postgres store of
the bundle, as a line of the comment of `w17_migrations`: outside the schema fingerprint, so a
release that does not know it sees no drift, and carried by a dump. Group `env/<name>` belongs to
environment `<name>` and group `dev` to the local stack; what the database records and what
`W17_ENV` says must each agree with the group, or the seed is refused. The default group, and any
other, goes everywhere. Migrations are the same for every environment and are not checked.
`fixtures adopt --from <old>` records a database copied from another environment as the running
one's; it changes no row.

`migrate apply` (with or without `--fetch`) needs no such rule: it is scoped to the binary's own
connections (`Options.Connections`), and a migration belongs to exactly one connection.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `--fixtures DIR` | `w17/fixtures` | — |
| `--fetch` | off | — |
| `--group` | default group | `.` and a trailing `/` normalise to the default group |
| `--domain` | the binary's own domain(s) (`Options.Domains`); every domain when that is empty | a domain the binary does not serve is refused |
| `--connection` | the connection the render names (unless it cannot seed); else the one seedable connection | required when two connections can seed and the render names none; overrides the rendered name with a note; only Postgres connections can seed |
| `--dry-run` | off | — |
| `--allow-stale` | off | accepts a render older than its fixture |
| `--allow-no-dsn` | off | accepts a run with no DSN anywhere; accepted by `fixtures apply` only (T2.10) |
| `--timeout D` | `W17_SEED_TIMEOUT`, else 10m | deadline of the whole seed; `0` = no deadline. Without the flag the binary reads `W17_SEED_TIMEOUT` (a Go duration, `0` = none; anything else is refused before seeding) — for a pipeline step that runs the seed with a fixed command line. It reaches the binary only through that step's environment. On Postgres each statement also waits at most 30 s for a lock another session holds (`lock_timeout`, SQLSTATE 55P03), so a seed behind an application transaction that never ends fails instead of holding the deploy step |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T6.1 | A whole group MUST apply in one transaction; a failing statement MUST leave nothing behind. | `TestFixturesApply_TheWholeGroupIsOneUnitOfWork`, `TestExecSeed_APartialFixtureIsRolledBack` |
| T6.2 | Values MUST be bound as parameters, never interpolated. | `TestExecSeed_AppliesParameterizedValues` |
| T6.3 | A render older than its fixture MUST be refused unless `--allow-stale`. | `TestFixturesApply_RefusesARenderOlderThanItsFixture` |
| T6.4 | No DSN anywhere MUST be an error unless `--allow-no-dsn`. | `TestFixturesApply_NoDSNAnywhereIsAnError` |
| T6.5 | Two seedable connections MUST require `--connection`. | `TestFixturesApply_TwoSeedableConnectionsMustBeDisambiguated` |
| T6.6 | Only connections whose applier can seed MUST be nominated as seed candidates; the candidate rule MUST stay in step with the appliers that implement seeding. | `TestSeedCandidate_MatchesSeedCapable`, `TestFixturesApply_StoresThatCannotSeedAreNotCandidates`, `TestFixturesApply_AKVConnectionIsNotACandidate` |
| T6.7 | An unknown `fixtures` subcommand MUST print the fixtures usage. | `TestFixtures_UnknownSubcommandPrintsFixturesUsage` |
| T6.8 | A bundle whose only candidate store cannot seed MUST be refused with a message that fixtures seed into Postgres only, before the store is opened; an explicit `--connection` naming such a store MUST be refused. | `TestFixturesApply_OnlyAStoreThatCannotSeedIsRefusedClearly`, `TestFixturesApply_ExplicitConnectionThatCannotSeedIsRefused` |
| T6.9 | With `Options.Domains` set, a run with no `--domain` MUST seed only those domains' fixtures, from disk and over `--fetch` (filtered client-side as well as asked of the console); a `--domain` outside them MUST be refused before any store is opened. | `TestFixturesApply_DefaultsToTheBinarysOwnDomain`, `TestFixturesApply_AForeignDomainIsRefused`, `TestFixturesApply_FetchSeedsOnlyTheOwnDomain`, `TestFixturesApply_DryRunListsOnlyTheOwnDomain`, `TestFixturesApply_EachBinarySeedsOnlyItsOwnStore_Live` |
| T6.10 | A seed whose render names a connection the binary does not serve MUST NOT reach its store: refused when the scope was chosen, skipped with a note when every domain is in scope. A rendered connection the binary serves with a store that cannot seed MUST NOT be the target (ignored with a note); an explicit `--connection` MUST win over the rendered name with a note; seeds on two seedable owned connections MUST be refused. | `TestFixturesApply_AnOwnDomainSeedOnAForeignStoreIsRefused`, `TestFixturesApply_UnknownIdentitySkipsOtherStoresByTheRenderedConnection`, `TestFixturesApply_AnUnseedableRenderedStoreDoesNotWin`, `TestFixturesApply_AnUnseedableRenderedStoreWithoutADSNDoesNotWin`, `TestFixturesApply_ConnectionFlagOverridesTheRenderedStoreWithANote`, `TestFixturesApply_SeedsOnTwoOwnedStoresAskForADomain` |
| T6.11 | A rendered seed MUST carry its connection through write and load; one with none MUST write the same bytes as before the field. | `TestFixtureSeed_ConnectionRoundTrips` |
| T6.12 | A seed MUST run under a deadline (`--timeout`, else `W17_SEED_TIMEOUT`, else 10m; `0` = none; an unparsable variable refused before seeding), and a Postgres seed MUST NOT wait longer than its lock timeout for a row another session holds locked; once the holder ends, the same seed MUST apply. | `TestFixturesApply_RunDeadlineIsTheOperators`, `TestFixturesApply_HasADefaultDeadline`, `TestFixturesApply_TimeoutZeroIsNoDeadline`, `TestFixturesApply_DeadlineFromTheEnvironment`, `TestFixturesApply_TimeoutFlagBeatsTheEnvironment`, `TestFixturesApply_EnvironmentZeroIsNoDeadline`, `TestFixturesApply_UnparsableEnvironmentTimeoutIsRefused`, `TestPG_ExecSeed_DoesNotWaitForeverBehindARowLock_Live` |
| T6.13 | A seed of `env/<name>` MUST be refused when the database is recorded as another environment's or `W17_ENV` names another, and a seed of `dev` when either names a deployed one, before any row is written. With neither known every group MUST seed. | `TestFixturesApply_TheDatabaseTakesItsOwnEnvironmentsGroupOnly` |
| T6.14 | The first seed under a deployed `W17_ENV` MUST record it on every Postgres store of the bundle that carries no name, also when no fixture matched; a name already there MUST NOT be overwritten; a dry run and a local stack MUST record nothing; a store that cannot hold the record MUST still be seeded, with a note. | `TestFixturesApply_TheFirstSeedRecordsTheEnvironment`, `TestFixturesApply_AStoreThatCannotBeRecordedIsSeeded` |
| T6.15 | The record MUST NOT move the schema fingerprint or lose what else the comment holds. | `TestPG_Environment_RecordedOnTheLedger_Live` |
| T6.16 | `fixtures adopt` MUST change the record only from the environment `--from` names to the one `W17_ENV` names. | `TestFixturesAdopt` |

**Deliberate limits.**
- A group other than `env/<name>` and `dev` is a naming convention: nothing refuses it in production.
- A database no deploy recorded, seeded without `W17_ENV`, takes every group.
- "Nothing to seed" is a success (exit 0).
- Seeding does not check that the schema is at the pinned head; the stale-render check compares
  fixtures with their render, not with the database.

## T7. Content hash

**Code.** `go/tooling/migrate/content_hash.go` — `ContentHash`, `ContentHashWithPreflight`, `ContentHashMatches`

**Purpose.** A keyless integrity hash shared by console and client. It covers `up_sql`,
`up_post_tx`, `down_pre_tx`, `down_sql`, `prev`, `supersedes` (order-sensitive), `adopt_sql`,
`adopt_preflight_sql` (an `adoptpre` segment, written only when the preflight is non-empty) and
the sorted, deduplicated `required_extensions` projection of `manifest_json`. The encoding is
length-prefixed and version-tagged (`v1` when none of prev, supersedes, adopt, preflight or
extensions is set, `v2` otherwise). `ContentHashWithPreflight` is the full formula; `ContentHash`
is the same formula without a preflight, so a migration without one has the same digest under
either. An artefact verifies against the full formula or the formulas accepted before (without
the preflight, and without extensions); only `--fake` requires the preflight to be bound (T12).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T7.1 | Editing any hashed field of any chained artefact MUST be refused. | `TestPlan_TamperedIntermediateIsRefused`, `TestRun_TamperedAdoptFieldsAreRefused`, `TestRun_TamperedSupersedesAloneIsRefused`, `TestRun_TamperedAdoptSqlAloneIsRefused`, `TestPlan_DiskTamperedRefuses` |
| T7.2 | The declared extension set MUST be bound by the hash. | `TestContentHash_BindsTheExtensionSet` |
| T7.3 | Every artefact field MUST be either hashed or explicitly excused with a reason. | `TestContentHash_EveryMigrationFieldIsHashedOrExcused` |
| T7.4 | Any artefact content that is executed or that changes what is executed MUST be covered by the integrity check before it runs. | `TestContentHash_EveryMigrationFieldIsHashedOrExcused`, `TestFake_RefusesAPreflightTheDigestDoesNotCover`, `TestFake_BoundPreflightCannotBeReplaced` |
| T7.5 | A migration without a preflight MUST hash identically under `ContentHash` and `ContentHashWithPreflight`, and a non-empty preflight MUST move the digest. | `TestContentHashWithPreflight_EmptyPreflightKeepsTheDigest` |

## T8. Chain selection

**Code.** `go/tooling/migrate/orchestrator.go` — `chainFromTarget`

**Purpose.** Only artefacts reachable by walking `prev_content_sha256` back from the pinned
target execute.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T8.1 | An artefact inserted off the chain MUST NOT run. | `TestPlan_InsertedMigrationIsNotOnTheChain` |
| T8.2 | A missing predecessor MUST be refused. | `TestPlan_MissingPredecessorIsRefused` |
| T8.3 | A duplicate content hash MUST be refused. | `TestPlan_DuplicateContentHashIsRefused` |
| T8.4 | Ids MUST increase along the chain. | `TestPlan_RelabelledIdIsRefused` |
| T8.5 | An unchained legacy set with pending migrations below the target MUST be refused. | `TestPlan_UnchainedArtifactSetIsRefused` |
| T8.6 | The pinned target MUST carry a hash, and the artefact MUST match it. | `TestPlan_PinnedTargetEmptyHash_Refused`, `TestPlan_TargetHashMismatch` |
| T8.7 | The walk MUST terminate on a cycle. | `TestChainFromTarget_RefusesACycleAndTerminates` |

**Deliberate limits.**
- The lock file is trusted input; integrity of the chain is anchored on the pinned hash in the lock.
- `PlanRollback` with no pinned target selects from the whole directory. The CLI never builds an
  applier for an unpinned connection; other callers of the public `PlanRollback` must not either
  (`TestPlanRollback_NoPinnedTarget_StillWorks` records the decision).

## T9. Artefact sources

**Code.** `go/tooling/migrate/orchestrator.go` — `migrationsFSOf`

**Purpose.** Artefacts come from `MigrationsDir` or from `MigrationsFS` (embedded or in-memory).

**Configuration.** Exactly one of `MigrationsDir`, `MigrationsFS`; both or neither is an error. A
missing connection directory is an empty set. Non-`.json` files are ignored. `connection` is
filled from the directory only when the artefact leaves it empty.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T9.1 | Two sources at once MUST be refused. | `TestMigrationsFS_RefusesTwoSources` |

## T10. Plan, squash adopt and replaced heads

**Code.** `go/tooling/migrate/orchestrator.go` — `Plan`, `planConnection`, `refuseReplacedHead`, `refuseHeadOffChain`; `go/tooling/migrate/replaced.go` — `ReadReplaced`

**Purpose.** Per connection (in lexical order, unpinned skipped), read the applied head and
compute the pending chain entries (`id > head`). A baseline whose `supersedes` contains the head
is adopted (recorded through `adopt_sql`, no DDL). A database whose head was replaced in the
console (`w17ctl migrate replace`) is refused before anything runs: the replacement was planned
from the schema before the replaced migration and would run on top of it.

**Configuration.** `Config.Replaced` (connection → replaced id → replacement) is the list the
console returned with a `--fetch`; when it is nil, Plan reads the list the migration set carries
(`w17-replaced.json` at its root). A set with neither is judged by the ids alone.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T10.1 | Adoption MUST happen only when the head is the last superseded id; a mid-range head MUST be refused. | `TestPlan_RefusesAdoptFromAMidRangeHead` |
| T10.2 | A baseline the database already satisfies MUST be adopted without running its DDL. | `TestRun_AdoptsBaselineTheDatabaseAlreadySatisfies` |
| T10.3 | A baseline without `adopt_sql` MUST NOT be adopted. | `TestRun_BaselineWithoutAdoptSQLRefuses` |
| T10.4 | A head the replaced list names, with chain work above it and not itself on the chain, MUST be refused before any applier runs, naming the replacement and the rollback target — also when the replaced migration was the first on its connection (its replacement roots the chain), and also on the `--migrations` path (the list on disk). A head the list does not name keeps the rules it had. | `TestPlan_RefusesAReplacedHeadBelowTheWholeChain`, `TestPlan_RefusesAReplacedHeadInsideTheChainNamingItsReplacement`, `TestPlan_ReadsTheReplacedListBesideTheArtefacts`, `TestFetchThenApply_RefusesAHeadTheConsoleReplaced` |
| T10.5 | Without a list, a head with chain migrations on both sides that is not on the chain, and is not superseded by the next one, MUST be refused; a fresh head, a head on the chain, at the target or above it MUST NOT be. | `TestPlan_RefusesAHeadTheHistoryReplaced`, `TestPlan_HeadOffChainGuardLeavesOrdinaryHeadsAlone` |

**Deliberate limits.**
- Without the replaced list a replaced FIRST migration cannot be told from an unknown past (a
  database brought under management, or restored from elsewhere), which gets the work for real;
  `apply`/`status --migrations` warn when the list is missing (T2.17).

## T11. Apply run: ordering of side effects

**Code.** `go/tooling/migrate/orchestrator.go` — `Run`, `runApplierCache`, `applyOrResume`, `closeAll`, `captureMigrationError`; `go/tooling/migrate/extpreflight.go`; `go/tooling/migrate/schemaprep.go` — `schemaPrepSQL`

**Purpose.** Apply the plan in a fixed order:
1. Dry-run prints `up_sql` and `up_post_tx` and applies nothing.
2. Every connection the plan touches is opened and run-locked, in sorted connection order, so
   two runs sharing connections take their locks in one order. Extension preflight (Postgres,
   also through decorators via `Unwrap`) then refuses before anything is written if a declared
   extension is missing.
3. Schema prep: `CREATE SCHEMA IF NOT EXISTS` for `required_schemas` (Postgres; also under
   `--fake`).
4. Per migration: the applier is cached per connection and the run lock taken at first open;
   the head is re-read under the lock once per connection, and ids at or below it are skipped as
   applied by a concurrent run. A head that moved forward re-plans the connection against it
   (T10's refusals and adopt decision, from the same replaced list). The half-applied refusal
   (T2) is asked again under the lock from the ledger as it is then, head moved or not; a
   rollback refuses a half-applied row that appeared above its unchanged head. A run lock that can
   report whether it is still held (`migrate.CheckedRunLock`) is checked before every migration,
   in apply and in rollback, and again right before the body (after the drift scan and the
   checks); a lost lock stops the run with an error wrapping `migrate.ErrLockLost` that names the
   connection.
5. `--fake` → fake apply (T12); adopt → `adopt_sql`; otherwise drift gate (T13), then apply or
   resume the post-transaction half.
6. A failure aborts the run, logs one structured line, and is reported to the error tracker when
   one is initialised.
7. The closing line reads `apply: N migration(s) applied`, followed by the adopted,
   `--fake`-recorded and skipped counts, each shown only when non-zero.
8. Releasing the run lock: each release gets its own context, detached from the run's
   cancellation and bounded (10 s), so a release over a connection that stopped answering cannot
   hang a finished run. A release that finds the lock lost fails the run with `ErrLockLost`; any
   other release failure — including one that runs out of time — is a warning, because that lock
   ends with its session or lease. On Postgres a release that cannot reach the lock session is
   such a warning, not a loss: every write of the run went over that session.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T11.1 | Dry-run MUST print both halves and apply nothing. | `TestRun_DryRunPrintsSQL`, `TestRun_DryRunPrintsPostTx` |
| T11.2 | A missing extension MUST be refused before anything is written, also behind a decorator. | `TestPreflightExtensions_RefusesBeforeAnythingIsWritten`, `TestPreflightExtensions_SurvivesADecorator` |
| T11.3 | Schema names MUST be quoted with embedded quotes doubled. | `TestSchemaPrepSQL_QuotesEachName` |
| T11.4 | Work applied by a concurrent run while this one queued MUST be skipped. | `TestApply_SkipsWhatAnotherRunAppliedWhileWeQueued` |
| T11.5 | A head that moved backward under the lock MUST be refused, before anything is written — the namespaces schema prep would create included; the head is read once per connection as soon as the locks are held. | `TestApply_RefusesWhenTheHeadMovedBACKWARD`, `TestRun_ARunRefusedForABackwardHeadCreatesNoSchema`, `TestRun_AnUnmovedHeadStillPreparesItsSchema` |
| T11.6 | A second run against a store whose run lock another run holds MUST wait for it for at most `--lock-wait` (`Config.LockWait`, default 5 m, T15.15) and then abort naming the wait; with `--lock-wait 0` (`LockWait` < 0) it MUST fail at once with "run-lock held", never wait. | `TestRun_LockHeldAbortsFailFast`, `TestRun_WaitsForAHeldLockAndApplies`, `TestRun_LockWaitIsBounded` |
| T11.7 | On Postgres, a migration whose in-transaction half committed but whose post-transaction half did not MUST resume only the post-transaction half. | `TestRun_ResumesPendingSkirt`, `TestPreFingerprint_DoesNotWedgeAResume` |
| T11.8 | A migration MUST NOT be applied twice within one run. | `TestRun_RefusesAConnectionListedTwice`, `TestApply_SkipsWhatAnotherRunAppliedWhileWeQueued` |
| T11.9 | The run MUST NOT report success for work not done; the closing count MUST include only migrations this run applied, and report adopted, fake-recorded and skipped migrations separately. | `TestRun_ClosingLineCountsOnlyWhatThisRunApplied` |
| T11.10 | Losing the run lock during a run MUST fail the run before the next migration, in apply and in rollback, with an error wrapping `ErrLockLost`. | `TestRun_LostRunLockStopsBeforeTheNextMigration`, `TestRunRollback_LostRunLockStopsBeforeTheNextMigration`; a lock lost during the `--checks` probes: `TestRun_LostRunLockDuringAChecksStopsTheBody`, `TestRunRollback_LostRunLockDuringAChecksStopsTheBody` |
| T11.11 | A release that finds the run lock lost MUST fail the run; any other release failure MUST stay a warning. A release that does not answer MUST NOT hang the run, and the release MUST still be sent when the run's context was cancelled. | `TestRun_ReleaseOfALostLockFailsTheRun`, `TestRun_OrdinaryReleaseFailureStaysAWarning`, `TestRun_HungReleaseDoesNotHangAFullyAppliedRun`, `TestRun_ReleaseRunsOnACancelledRunContext` |
| T11.14 | Two runs over the same connections MUST take their run locks in one order (sorted, before the preflights), so neither waits on the other for a lock it holds. | `TestRun_TwoRunsTakeTheirRunLocksInOneOrder` |
| T11.15 | A half-applied migration that appeared while the run waited for the lock MUST be refused under the lock as Plan refuses it (apply), and a rollback MUST refuse a half-applied row above its head that its plan does not undo. | `TestRun_HalfAppliedOffPlanIsAskedAgainUnderTheLock`, `TestRunRollback_HalfAppliedThatAppearedUnderTheLockIsRefused` |
| T11.16 | A run lock lost during the drift scan MUST stop the body. | `TestRun_LockLostDuringTheDriftScanStopsTheBody` |
| T11.17 | `apply` and `rollback` MUST run under `--timeout` (default 30 m, `0` = no deadline); other verbs MUST refuse the flag. | `TestApplyAndRollback_RunDeadlineIsTheOperators` |
| T11.12 | A head that moved forward while the run waited for the lock MUST be judged again under the lock: a replaced or off-chain head MUST be refused before any body runs (T10.4, T10.5), a squash baseline planned as DDL for a fresh database MUST be adopted when the head is now the end of its range and refused when it is mid-range (T10.1). | `TestRun_RefusesAReplacedHeadThatAppearedWhileWaitingForTheLock`, `TestRun_RefusesAnOffChainHeadThatAppearedWhileWaitingForTheLock`, `TestRun_AdoptsABaselineWhenTheHeadReachedItsRangeWhileWaiting`, `TestRun_RefusesABaselineWhenTheHeadStoppedMidRangeWhileWaiting` |
| T11.13 | The extension preflight and the schema prep MUST NOT write or lock the ledger: they reach an applier that implements `migrate.ScriptRunner` (Postgres) through `RunScript`, never `Apply`, so a legacy ledger is not upgraded by a probe. An apply MUST NOT `ALTER` a ledger that already carries the post-transaction column (the catalogue is asked first), so it neither takes the ledger's ACCESS EXCLUSIVE lock behind an open writer nor needs the table's owner. | `TestRun_PreparationStepsDoNotGoThroughApply`, `TestApply_DoesNotAlterALedgerThatHasThePhaseColumn_Live` |

## T12. Fake apply

**Code.** `go/tooling/migrate/orchestrator.go` — `applyFake`; `go/tooling/migrate/content_hash.go` — `preflightBound`

**Purpose.** Bring an existing database under management: record each pending migration without
running its body, guarded by `adopt_preflight_sql`. The drift gate is skipped; the preflight is
the check, and it runs only when the artefact's digest covers it (T7).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T12.1 | An empty preflight or empty `adopt_sql` MUST be refused. | `TestFake_EmptyPreflightOrAdoptSQLIsRefused` |
| T12.2 | Preflight and ledger write MUST run as one query string, preflight first, so a failing check aborts the rest and leaves no ledger row (not one transaction: the record's own `BEGIN` ends the implicit block the preflight ran in). | `TestFake_BoundPreflightRuns`, `TestFake_FailingPreflightLeavesNoLedgerRow_Live` |
| T12.3 | `--fake` together with `--dry-run` MUST be refused. | `TestApply_FakeWithDryRunIsRefused` |
| T12.4 | A drift refusal MUST name the fake apply as the remedy. | `TestDriftRefusal_NamesTheFakeApply` |
| T12.5 | A migration whose digest does not cover its preflight MUST be refused before anything executes; a replaced or stripped bound preflight MUST be refused as a content mismatch. | `TestFake_RefusesAPreflightTheDigestDoesNotCover`, `TestFake_BoundPreflightCannotBeReplaced`, `TestFake_BoundPreflightCannotBeStripped` |
| T12.6 | A normal apply MUST NOT require the preflight to be bound, since it never runs it. | `TestApply_UnboundPreflightStillAppliesForReal` |

**Deliberate limits.**
- An artefact minted before the preflight was bound must be fetched again from a console that
  binds it before it can be fake-applied; its normal apply is unaffected.

## T13. Drift gate

**Code.** `go/tooling/migrate/pre_fingerprint.go` — `checkPreFingerprint`

**Purpose.** Before each body, compare the target's schema fingerprint with the migration's
`-- w17:expected_pre_fingerprint:` first-line header (`--` or `#`, in `up_sql` or `up_post_tx`).

**Configuration.** The gate passes without comparing when: there is no header; the value starts
with `FAKE_`; the Postgres migration is in the pending post-transaction phase; the applier has no
fingerprint capability (Redis, NATS, S3); the fingerprint is empty.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T13.1 | A fingerprint read error MUST refuse, never count as agreement. | `TestPreFingerprint_ReadFailureIsNotAgreement` |
| T13.2 | A real expectation that differs from the target MUST refuse the migration. | `TestPreFingerprint_StillRefusesRealDrift` |

**Deliberate limits.**
- The fingerprint covers tables and columns only (see T18); index, constraint and non-default
  namespace drift is not detected.

## T14. Rollback planning and execution

**Code.** `go/tooling/migrate/orchestrator.go` — `PlanRollback`, `RunRollback`; `go/tooling/migrate/applier.go`

**Purpose.** Select `id > to` that are applied (or, on Postgres, pending post-transaction above the
head), newest first, and run their down bodies verbatim. The ledger row is erased at the position
the dialect defines.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T14.1 | An in-range id not on the pinned chain MUST NOT be rolled back. | `TestRunRollback_OffChainMigrationIsNotRolledBack` |
| T14.2 | The head re-read under the lock MUST equal the planned head, and refuse only when it actually moved. | `TestRollback_RefusesOnlyWhenTheHeadActuallyMoved`, `TestRunRollback_ReVerifiesTheHeadUnderTheLock` |
| T14.3 | Irreversible data migrations MUST refuse to roll back. | `TestRollback_YAMLIrreversibleRefused` |
| T14.4 | A connection listed more than once MUST be refused; a non-empty rollback target MUST name a migration on the connections being rolled back (T5.4). | `TestRun_RefusesAConnectionListedTwice`, `TestPlanRollback_RefusesAnUnknownTarget` |

**Deliberate limits.**
- Recovery from a partial rollback is the operator's.

## T15. Dialect appliers and run locks

**Code.** `go/tooling/migrate/internal/postgres/postgres.go`, `internal/mysql/mysql.go`, `internal/mysql/runlock.go`, `internal/sqlite/sqlite.go`, `internal/redis/redis.go`, `internal/redis/runlock.go`, `internal/nats/nats.go`, `internal/s3/s3.go`, `internal/s3/runlock.go` (all under `go/tooling/migrate/`); `go/tooling/migrate/factory/factory.go` — `FromTargets`, `SeedCandidate`, `RegisterSQLite`; `go/tooling/migrate/sqlitedriver`

**Purpose.** One applier per store kind. The factory links every one but SQLite's: that one carries
`modernc.org/sqlite` (SQLite in pure Go, the largest module the SDK depends on), so a binary
registers it by importing `tooling/migrate/sqlitedriver`. A generated server does when its project
declares a SQLite connection; w17ctl always does. Run locks: Postgres takes a session advisory lock per database (`pg_try_advisory_lock`, fail-fast), plus a second advisory lock with a phase re-check for the post-transaction half; MySQL takes `GET_LOCK` on a dedicated session, per schema; SQLite has no run lock and is single-applier (the body's transaction keeps a racing applier from applying twice, which fails loud on what the body ran into; a `busy_timeout` of 10 s, pinned on the applier's DSN unless it names one, makes a body wait for another writer's transaction instead of failing "database is locked"); Redis uses `SET NX` on `w17:migrate:runlock` (TTL 5 min, heartbeat 60 s); S3 uses a conditional PUT of `w17-migrate-runlock.json`, stale after 3 min.

Redis, S3, MySQL and Postgres locks implement `migrate.CheckedRunLock`. Redis and S3 keep a lease on the
local monotonic clock, counted from when the last successful acquire or refresh was sent, with a
margin held back; a refresh that finds another owner marks the lease lost for good. Their
appliers check the lease before every write: each command line, each per-key data-migration
write, cursor writes and the ledger write. MySQL and Postgres `Check` ask the server whether their lock session
still holds the lock. A session lock is freed when the server notices its session is gone, which for a holder that lost
the network (not dead) is the server's own detection: the Postgres lock session sets
`tcp_keepalives_idle = 30`, `tcp_keepalives_interval = 10`, `tcp_keepalives_count = 3` and
`tcp_user_timeout = 60000` (per-session server settings), so the server drops it within about a
minute; the MySQL lock session's `wait_timeout` is 10 minutes, with a heartbeat on the lock
connection every minute so a live run keeps its lock however long it runs. Postgres `Check`
names a transaction-mode connection pooler when another server process answers than the one the
lock was taken on. S3 judges staleness only on the store's clock (the lock object's
`Last-Modified` against the response `Date`); a store that reports neither is refused with a
manual remedy. SQLite and NATS have no checked run lock.

| Capability | Postgres | MySQL | SQLite | Redis | NATS | S3 |
|---|---|---|---|---|---|---|
| Apply | body's own `BEGIN…COMMIT`, one simple-protocol exec | each body on one connection, discarded when the body fails; DDL commits implicitly | one dedicated connection, `foreign_keys=ON` | commands line by line | commands line by line | commands line by line |
| Post-transaction resume | yes | no (warned at run time) | no (warned) | — | — | — |
| Fingerprint / Observe | yes / yes | yes / no | yes / no | schemaless | schemaless | schemaless |
| Seed | yes (the only seed candidate) | no | no | no | no | no |
| Ledger | `w17_migrations` | `w17_migrations` | `w17_migrations` | hash `w17:migrations` | KV bucket `w17-migrations` | objects `w17-migrations/<id>.json` |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T15.1 | Redis and S3 run locks MUST be mutually exclusive. | `TestRunLock_MutualExclusion`, `TestS3RunLock_MutualExclusion` |
| T15.2 | A stale lock MUST be taken over; a refreshed lock MUST NOT be. | `TestRunLock_StaleTakeoverViaTTL`, `TestS3RunLock_StaleTakeover_ZombieReleaseNoOp`, `TestS3RunLock_RefreshPreventsTakeover` |
| T15.3 | Release MUST be owner-checked; a release that finds the lock held by another owner MUST return an error wrapping `ErrLockLost`. | `TestRunLock_ReleaseIsOwnerChecked`, `TestS3RunLock_StaleTakeover_ZombieReleaseNoOp`, `TestRunLock_CheckReportsALostLockSession_Live` |
| T15.4 | The MySQL run lock MUST survive an idle server `wait_timeout` while its holder is alive, and a holder that stopped talking to the server MUST lose it within the lock session's idle limit. | `TestRunLock_SurvivesAnIdleServerTimeout` (`dockertest`), `TestRunLock_ALiveHolderOutlivesTheSessionIdleLimit_Live`, `TestRunLock_ASilentHolderLosesTheLockWithinTheIdleLimit_Live` |
| T15.5 | SQLite foreign-key violations a table rebuild introduces MUST be caught: more violating rows of a key the database already had fail the migration. Violations of a key the rebuild ADDED (a key over a table that already held orphans, which the migrator adds without refusing them) MUST be reported with their count and the migration applied, and orphans an earlier such key left MUST NOT fail a later rebuild. A key MUST be recognised across a table or column the same body renames (`ALTER TABLE … RENAME …`), so a rename+rebuild that orphans rows of a key it carries still fails. Several keys between the same child and parent that one rebuild re-keys by its copy (no RENAME names them) MUST be judged together — their violations summed against the ones they had — never paired by name order. | `TestApply_RebuildFKViolation_Caught`, `TestApply_RebuildAddsFKOverOrphans_Reports`, `TestApply_RenameAndRebuildOrphaningAKey_Caught`, `TestApply_RenameAndRebuildAddingAKeyOverOrphans_Reports`, `TestApply_RebuildRenamingTwoKeysToOneParent` |
| T15.6 | Two appliers MUST NOT run the same non-idempotent body against one store concurrently. | `TestNATSRunLock_MutualExclusion`, `TestNATSRunLock_ConcurrentAcquireHasOneWinner`, `TestNATSRunLock_RefreshPreventsTakeover`, `TestNATSRunLock_StaleTakeoverAndLostHolder` |
| T15.7 | Postgres and MySQL apply, rollback, applied head, phase and the post-transaction advisory lock MUST behave as specified against a real database. | `TestApplier_ApplyPhaseHeadRollback_Live`, `TestApplier_PostTxWaitsForTheAdvisoryLockAndRechecks_Live`, `TestApplier_ApplyHeadRollback_Live` |
| T15.8 | Errors MUST NOT contain credentials: a DSN named in an error (unknown scheme, unparseable URL, duplicate or empty `--target` entry) has its password and password-like parameters masked, and the error keeps its context. | `TestErrors_NeverPrintTheDSNPassword`, `TestString_MasksCredentials`, `TestErr_RedactsAURLError` |
| T15.9 | A command line the applier does not recognise MUST fail the migration, not be skipped. | `TestApply_UnknownCommandFailsTheMigration_Live`, `TestRunOne_DispatchErrors_Live`, `TestApply_CommandErrors` |
| T15.10 | Wipe MUST return the store to the empty state, including the namespaces the migration set declares (the ones schema prep creates), MUST NOT drop a schema the set does not declare even when the wiping role may, and MUST NOT change session settings that outlive it. | `TestWipe_DropsDeclaredSchemasOnly_Live`, `TestWipeSQL_DropsDeclaredSchemas`, `TestDeclaredNamespaces`, `TestWipe_RunsOnOneSessionAndRestoresFKChecks`, `TestWipe_AFailureStillRestoresFKChecks` |
| T15.11 | NATS DSN user info is not used. | `TestDSNToServer_DropsUserInfo` |
| T15.12 | A Redis or S3 run lock whose lease is no longer provably held (a refresh found another owner, or the lease ran out without a refresh) MUST report itself lost for good, and the applier MUST stop before its next write. | `TestRunLock_RefreshOfATakenOverLockReportsItLost`, `TestRunLock_LostLockStopsTheNextWrite`, `TestRunLock_LeaseRunsOutWithoutARefresh`, `TestS3RunLock_LostLockStopsTheNextWrite`, `TestLease_HoldsUntilItsMarginThenRunsOut`, `TestLease_LostStaysLost`, `TestLease_RenewalExtendsFromWhenTheRefreshWasSent` |
| T15.13 | The S3 run lock MUST judge staleness on the store's clock only, so a taker whose local clock runs ahead cannot take over a live lock; a store that reports no time MUST be refused, never judged on the local clock. | `TestS3RunLock_ClockSkewedTakerCannotTakeOverALiveLock`, `TestS3RunLock_NoStoreTimeRefusesToJudgeStaleness` |
| T15.14 | The MySQL run lock's `Check` MUST fail with `ErrLockLost` when its lock session no longer holds the lock. | `TestRunLock_CheckReportsALostLockSession_Live` |
| T15.15 | Concurrent runs against one Postgres database MUST apply a migration exactly once; every other run MUST wait for the run lock (up to `LockWait`), find the work done and succeed, never failing on what the migration's body ran into; a wait that runs out MUST abort naming it; a lost lock session MUST be reported by `Check` (a `Release` that cannot reach it is an error, not a loss); a holder partitioned from the server MUST lose the lock within about a minute; behind a transaction-mode pooler `Check` MUST name the pooler. | `TestApply_ConcurrentMigratorsApplyOnce_Live`, `TestRunLock_SerialisesAndReportsALostSession_Live`, `TestRunLock_LockSessionIsProbedByTheServer_Live`, `TestPartitionWaiter` (`partitionprobe`, a holder container disconnected from the network), `TestRunLock_CheckNamesATransactionPooler_Live`, `TestRun_WaitsForAHeldLockAndApplies`, `TestRun_LockWaitIsBounded` |
| T15.16 | A MySQL body that fails MUST NOT hand its connection back to the pool (a `FOREIGN_KEY_CHECKS` it turned off, or a transaction it left open, would reach the next borrower). A body that succeeds after turning the checks off around one `ADD … FOREIGN KEY` (save, off, add, restore — the planner's shape for a key over existing rows) MUST leave its session with the checks on. | `TestApply_AFailedBodyDoesNotReturnItsSessionToThePool`, `TestApply_FKChecksRestoredAfterASuccessfulBody` (live) |
| T15.17 | A Postgres migration body that fails between its own `BEGIN` and `COMMIT` MUST NOT leave the applier's session in an aborted transaction: the applier issues `ROLLBACK` on a fresh context, so the next migration, a rollback or a ledger read on that connection works. | `TestApply_AFailedBodyLeavesNoTransactionOpen_Live` |
| T15.18 | A binary that does not import `tooling/migrate/sqlitedriver` MUST NOT depend on `modernc.org/sqlite` through the packages every generated server links (`core/grpcerr`, `service/inprocgrpc`, `service/bootstrap`, `migrate/migratecli`), and MUST refuse a SQLite target naming the package to import. `grpcerr` MUST still classify the driver's errors (found by package and type name, through `%w` and `errors.Join`). | `TestServerPackagesDoNotPullInSQLite`, `TestFromTargets_SQLiteWithoutTheDriverSaysWhatToImport`, `TestAsSQLite_FindsTheDriverErrorOnly` |
| T15.19 | Opening a connection MUST be bounded (`FromTargets` gives every dial its own deadline): a server that accepts and never answers fails the open. | `TestFromTargets_ADialThatNeverAnswersIsBounded` |
| T15.20 | A Postgres rollback MUST hold the post-transaction advisory lock across `down_pre_tx` and `down_sql`. | `TestRollback_WaitsForTheSkirtLock_Live` |
| T15.21 | A resume that starts at a `CREATE [UNIQUE] INDEX CONCURRENTLY` whose cursor was not recorded MUST NOT fail "already exists": a valid index of that name is recorded done and skipped, an invalid one is dropped and built again. An unqualified index name is looked up in the schema of the table it is built `ON`, where Postgres puts it. | `TestApplier_ResumeAtAFinishedUnpairedConcurrentBuild_Live`, `TestApplier_ResumeAtAFailedUnpairedConcurrentBuild_Live`, `…_SchemaQualified_Live` of both |
| T15.22 | SQLite: a body MUST wait for another writer's open transaction (busy timeout) rather than fail at once. | `TestApply_WaitsForAnotherWritersTransaction` |
| T15.23 | A run lock that knows it is lost while a body runs (`migrate.LossSignalingRunLock`; the MySQL lock, whose session a beat past its bound closes while the body writes on the pool) MUST end the body in flight: apply and rollback run everything written under their locks on a context that ends when `Lost()` closes, the run fails with `ErrLockLost`, and nothing after the cancelled statement starts. The MySQL lock MUST signal the loss by the time another applier can hold the lock, and a healthy lock or a clean release MUST NOT. | `TestRun_ALockThatSignalsLossCancelsTheBodyInFlight`, `TestRun_ALockThatNeverSignalsLossAppliesEverything`, `TestRunLock_ALostBeatStopsTheBody_Live`, `TestRunLock_AHealthyLockNeverSignalsLoss_Live` |

**Deliberate limits.**
- NATS accepts only the `nats://` scheme, without credentials in the DSN.
- A lease bounds how long a lost Redis or S3 lock can go unnoticed; it is not a fencing token,
  so the store does not refuse a write from a holder that stalled between its check and its write.
- The S3 run lock needs a store that sends `Last-Modified` and `Date`.
- The Postgres run-lock session sets `tcp_user_timeout` only on PostgreSQL 12 and later (the
  setting does not exist before 12). An older server gets only the three `tcp_keepalives_*`
  settings: a holder that dropped off the network still loses the lock within about a minute,
  but data the server sent into a dead link waits out the OS retransmission timeout there.
- The Postgres lock session's keepalive settings make the server probe the peer IT sees. "Within
  about a minute" is the direct-connection population. Through a session-mode pooler or proxy
  (PgBouncer `pool_mode=session`, RDS Proxy, a cloud SQL connector) that peer is the pooler, which
  holds its server connection — and the lock — until its own client-side timeouts notice the
  migrator is gone (PgBouncer's defaults leave that to the OS keepalive, about two hours). Set the
  pooler's client-side keepalive or idle timeout, or connect the migrator directly; `Check`'s
  refusal for a transaction-mode pooler says so. The same bound limits how long a body the client
  abandoned at its deadline over a partitioned link runs on server-side.
- A MySQL run-lock heartbeat is bounded at 5 s, inside the 10 s release bound. A `RELEASE_LOCK`
  that fails because a beat started after the run's last write gave up (closing the session) is
  a warning, not a lost lock; a beat that failed while the run was writing still loses it
  (`TestRunLock_AHungBeatAtReleaseIsBoundedAndNotALoss_Live`,
  `TestRunLock_ABeatThatGaveUpMidRunIsALoss_Live`). A round trip on the lock connection slower
  than that bound therefore ends the lock session; the run fails closed (T15.23) rather than
  writing on. The statement in flight when the loss is signalled is cancelled client-side; on
  MySQL a DDL statement may still complete server-side (its implicit commit cannot be undone).
- Redis wipe is `FLUSHDB` on the logical database.

## T16. Data migrations

**Code.** `go/tooling/datamigrate/` — `marshal.go`, `validate.go`, `json.go`, `transform.go`; `go/tooling/migrate/internal/redis/datamigrate.go`; `go/tooling/migrate/internal/s3/datamigrate.go`

**Purpose.** YAML bodies (recognised by a first non-comment line `version:`) that rewrite stored
values: `ADD_FIELD_DEFAULT`, `REMOVE_FIELD`, `RENAME_FIELD`, `TRANSFORM_FIELD` (Starlark).

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `version` | — | only `1` |
| `encoding` | — | `json` or `protobuf` (needs descriptor and message) |
| `parallel` | 4 | `>= 0`; the CLI `--parallel` wins |
| Unknown YAML fields | ignored | — |
| Starlark | `json` module only, 1 000 000 steps per call, no file system | — |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T16.1 | Starlark MUST be bounded by the step limit and MUST NOT reach the file system. | `TestTransformVM_StepLimit`, `TestTransformVM_NoFileSystemAccess` |
| T16.2 | An op-granularity cursor MUST resume after a crash. | `TestApply_YAMLResumability_Live` |
| T16.3 | An interrupted `TRANSFORM_FIELD` MUST be refused on resume, not re-run. | `TestApply_YAMLTransformResumeRefused_Live` |
| T16.4 | Key TTL and S3 object metadata MUST be preserved. | `TestApply_YAMLPreservesTTL_Live`, `TestApply_YAMLPreservesObjectMetadata` |
| T16.5 | `RENAME_FIELD` MUST NOT overwrite a differing destination; a destination already holding the same value is benign. | `TestJSONApplyOp_RenameField_ClobberRefused`, `TestJSONApplyOp_RenameField_SameValueDestination_Benign`, `TestProtoCodec_RenameField_RefusesClobber` |
| T16.6 | Inverse ops MUST be derived; `REMOVE_FIELD` and `TRANSFORM_FIELD` MUST be irreversible. | `TestInverseOperations_*`, `TestRollback_YAMLIrreversibleRefused` |
| T16.7 | A stored value that is not exactly one JSON object (an array, a scalar, or an object followed by more data) MUST be refused with an error. | `TestJSONApplyOp_NotAJSONObjectIsRefused` |
| T16.8 | A `TRANSFORM_FIELD` op MUST hand each key to its workers at most once per run, even when the store's scan returns a key more than once. | `TestApply_YAMLTransformAppliesOncePerKeyDespiteScanRepeats`, `TestApply_YAMLTransformAppliesOncePerKeyDespiteListRepeats` |
| T16.9 | Refusal messages MUST name only flags that exist; the irreversible-rollback refusal names the migration and a rollback target (`--to`) that keeps it applied. | `TestRollback_YAMLIrreversibleRefused` (Redis and S3) |
| T16.10 | Running into the apply timeout MUST leave a state that a later run can resume or refuse with a clear remedy. | `TestApply_YAMLApplyTimeoutLeavesAResumableState_Live`, `TestApply_YAMLApplyTimeoutLeavesAResumableState` |
| T16.11 | A stored JSON `null` MUST be treated like an empty value: every op is a no-op on it and none panics. | `TestJSONApplyOp_NullValueIsANoOp` |
| T16.12 | A data migration body MUST be exactly one YAML document; a body with more is refused. | `TestUnmarshal_MoreThanOneDocumentIsRefused` |
| T16.13 | A run in one direction MUST first delete the other direction's cursor (it can only be stale: this direction runs because the ledger says that one finished), and MUST delete both cursors after its ledger write, so a crash between a ledger write and its cursor delete cannot make a later apply or rollback skip every op and record success over data it never touched (Redis and S3). | `TestApply_YAMLStaleCursorOfTheOtherDirectionIsCleared_Live` (Redis, in-process server), `TestApply_YAMLStaleCursorOfTheOtherDirectionIsCleared` (S3) |

**Deliberate limits.**
- Values are rewritten per key with GET then SET, not compare-and-set; run a data migration while
  no application writes that keyspace.
- NATS has no data-migration path.
- The once-per-key guarantee of `TRANSFORM_FIELD` (T16.8) keeps every key the op has handed out
  in an in-process set for the whole op, so the applier's memory grows with the keyspace (key
  bytes plus map overhead per key). A keyspace too large for that has to be split across
  several operations with narrower `keyspace` patterns.
- An irreversible data migration has no override flag; the way past it is a rollback target
  that keeps it applied.

## T17. Dev apply, store state, snapshots, render provenance

**Code.** `go/tooling/migrate/dev_apply.go` — `DevApply`; `go/tooling/migrate/store_state.go` — `StoreSchemaStateOf`; `go/tooling/migrate/snapshot.go`, `go/tooling/migrate/internal/*/snapshot.go`; `go/tooling/migrate/renderprov.go` — `StaleRenders`

**Purpose.** `DevApply` runs a dev plan per migration with `CONCURRENTLY` stripped and the baseline
recorded inside the schema transaction. `StoreSchemaStateOf` reports Unknown (no fingerprint),
Empty (fingerprint of the empty schema) or Populated. Snapshots dump and restore a store.
`StaleRenders` compares the render manifest with the fixtures beside it and with the current
schema (`.current-schema.json`): a seed is stale when its fixture changed, is gone or was never
rendered, or when the renderer or a table the render depends on (the fixture's tables and their
foreign-key closure, digested by the console) differs from what it was rendered against.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T17.1 | The baseline MUST be recorded inside the schema transaction; a `COMMIT` inside a literal MUST be ignored. | `TestDevApplySQL_RecordsTheBaselineInsideTheSchemaTransaction`, `TestDevApplySQL_IgnoresACommitInsideALiteral` |
| T17.2 | Schema and extension names MUST be quoted with embedded quotes escaped. | `TestDevApplySQL_QuotesSchemaAndExtensionNames`, `TestPGQuoteIdent`, `TestExtensionPreflightSQL_TagAvoidsTheNames` |
| T17.3 | Statement rewriting MUST NOT alter text inside dollar-quoted bodies and MUST recognise `COMMIT` in any case. | `TestDevApplySQL_IgnoresACommitInsideADollarQuotedBody`, `TestDevApplySQL_RecognisesCommitInAnyCase`, `TestStripConcurrently_LeavesDollarQuotedBodiesAlone`, `TestScanSQL_OpaqueForms`, `TestSplitStatements_QuotedIdentifiersAndEscapeStrings` |
| T17.4 | Postgres and MySQL snapshot tools MUST receive a URL DSN's password through the environment, not argv. | `TestSnapshotter_ConnFlagsAndChildEnv` |
| T17.4a | The Postgres snapshot tools (`pg_dump`, `psql`) MUST connect with `sslmode=require` when neither the DSN nor `PGSSLMODE` names an sslmode — the default every pgx connection gets — and MUST keep the operator's choice. | `TestSnapshotter_ConnCarriesTheSSLModeDefault`, `TestSnapshotter_ConnKeepsTheOperatorsSSLMode` |
| T17.5 | A missing fixture source root MUST read as "cannot tell", not stale. | `TestStaleRenders_CannotTellIsNotStale` |
| T17.6 | A seed whose recorded schema differs from the current one MUST be stale and name what changed, with or without the authoring tree beside it; an unchanged schema MUST be fresh. | `TestStaleRenders_AnFKAddedAfterTheRenderIsStale`, `TestStaleRenders_AnUnchangedSchemaIsFresh`, `TestStaleRenders_NamesEverySchemaChange`, `TestStaleRenders_TheSchemaAxisWorksWithoutTheAuthoringTree` |
| T17.7 | A render that recorded no schema MUST be stale against a known current schema and MUST NOT be stale without one. | `TestStaleRenders_AnOldManifestEntryIsStaleOnce` |
| T17.8 | `fixtures apply` MUST refuse a seed rendered against another schema before seeding anything; `--allow-stale` MUST seed. | `TestFixturesApply_RefusesARenderMadeAgainstAnotherSchema` |

## T18. Fingerprint and observation

**Code.** `go/tooling/fingerprint/fingerprint.go` — `Format`, `FingerprintHex`; `go/tooling/fingerprint/observe.go` — `Observe`

**Purpose.** The fingerprint is a sorted, `%q`-quoted, injective rendering of tables and columns
(name, type, nullability, default) of `public` (Postgres), the current database (MySQL) or `main`
(SQLite). It excludes `w17_migrations` and, on Postgres, extension-owned tables. `Observe`
(Postgres only) reads all namespaces, indexes, primary, foreign and unique keys, checks and enums.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T18.1 | The fingerprint MUST NOT depend on column or table order. | `TestFingerprintHex_IndependentOfColumnAndTableOrder` |
| T18.2 | A column change MUST change the fingerprint. | `TestFingerprintHex_DistinguishesColumnChange` |
| T18.3 | A dialect without `Observe` MUST be reported as "could not look" (the `Schemaless` marker), never as an empty schema. | `TestDialects_SchemalessOnlyWhereThereIsNoSchema`; the refusal of a schema-ful store that cannot observe is the caller's |

**Deliberate limits.**
- Fingerprints are comparable within one dialect only; type spellings differ between dialects.
- Indexes, constraints and non-default namespaces are outside the fingerprint.

## T19. E2E scenario and step contract

**Code.** `go/tooling/e2e/runner/scenario.go` — `RunScenario`, `SetFormat`

**Purpose.** Run codegen-baked steps in order with one capture scope; the first failure aborts.
`Repeat` runs a step N times. Output is a text checklist or NDJSON, always to stdout.

**Configuration.** A step carries at most one of `expect`, `expect_error`,
`expect_transport_error`, `expect_stream` (with `expect_error` for a refused stream); the spec
parser enforces the mutual exclusion, not that one is present. The runner checks the shape again:
a stream step must assert its frames or its refusal (T19.2), and a unary step with no
expectation, no awaited event and no download passes only on a response with no fields — an
`expect: {}` is the case saying "the call answers": codegen bakes it as an empty, non-nil `Expect`, which a step without an `expect` (a nil one) is told apart from (T19.3).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T19.1 | The first failing step MUST abort the scenario. | `TestRunScenario_FailAborts` |
| T19.2 | A stream step with an invalid expectation shape MUST be refused at run time. | `TestExpectStream_AStreamStepAssertingNothingFails`, `TestExpectStream_ACredentialIsRefused`, `TestExpectStream_ATransportErrorExpectationIsRefused` |
| T19.3 | A unary step that asserts nothing (no `expect` at all, no `expect_error` or `expect_transport_error`, no awaited event, no download) MUST fail when the response carries any field other than the synthetic `w17_wire`, naming the fields; on a response with no fields it passes. An explicit `expect: {}` asserts that the call answers and passes whatever the response carries. | `TestRunScenario_AUnaryStepAssertingNothingFailsOnAResponseWithFields` |

## T20. E2E auth token threading

**Code.** `go/tooling/e2e/runner/scenario.go`, `go/tooling/e2e/runner/caller.go`, `go/tooling/e2e/runner/stream.go`

**Purpose.** When an endpoint requires auth, carries no credential in its URL and the step sets no
`Credential`, `Anonymous` or `TokenFrom`, the step takes the `auth.token` capture. `Credential`
replaces the bearer entirely. `Anonymous` sends the call with no credential at all. `TokenFrom`
names the capture to present in place of `auth.token` (a second principal, or the session token
named on purpose). The three are mutually exclusive. MCP sends the token as an HTTP bearer.
Streams refuse a `Credential`. A mint step (`Endpoint.Mint`) presents no stored token, and
refuses `TokenFrom`. Callers built `WithSigner` send the token as `DPoP` with a proof (T30).

**Configuration.**

| Step field | Default | Invalid or edge values |
|---|---|---|
| `Anonymous` | false | combined with `Credential` or `TokenFrom` → error |
| `TokenFrom` | empty (use `auth.token`) | unbound or empty capture → the step fails before sending |
| implicit `auth.token` with `expect_error: UNAUTHENTICATED` | — | the step fails before sending and asks for `Anonymous` or `TokenFrom` |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T20.1 | With no `auth.token` bound, an auth-required step MUST fail before any request is sent. | `TestRunScenario_MissingAuthToken` |
| T20.2 | `Credential` MUST replace the bearer. | `TestCredentialReplacesTheBearer` |
| T20.3 | Static headers MUST NOT set `Authorization`. | `TestAHeaderMapStillCannotOverrideAuthorization` |
| T20.4 | A capability-link step MUST NOT borrow the scenario token. | `TestRunStep_CapabilityLink_DoesNotBorrowScenarioToken` |
| T20.5 | A step MUST be able to call an auth-required endpoint with no credential, so a signed-out refusal can be asserted. | `TestAnonymousStep_SendsNoCredential` |
| T20.6 | Event subscriptions for a step that presents its own `Credential` MUST use that credential's principal. | `TestAwaitEvent_CredentialStepSubscribesAsTheCredential`, `TestAwaitEvent_CredentialStepNeedsACredentialSubscriber` |
| T20.7 | A step that expects `UNAUTHENTICATED` while carrying the session token only by default MUST fail before sending. | `TestImplicitSessionToken_CannotAssertUnauthenticated` |
| T20.8 | `TokenFrom` MUST present the named capture; an unbound or empty capture MUST fail the step before sending. | `TestTokenFrom_UsesTheNamedCapture`, `TestTokenFrom_UnboundOrEmptyFailsBeforeSending` |
| T20.9 | A sign-in that returns no token MUST fail at the capture, so no later step sends an empty or placeholder bearer. | `TestSignInWithoutToken_FailsAtTheCapture` |
| T20.10 | `Anonymous`, `TokenFrom` and `Credential` MUST be mutually exclusive. | `TestStepCredentialFlags_Contradictions` |

## T21. E2E inputs, captures, generators

**Code.** `go/tooling/e2e/internal/runtime/context.go`, `interpolate.go`, `generator.go`

**Purpose.** Input interpolation:

| Token | Meaning |
|---|---|
| `${name}` | a capture; flat key first, then dotted traversal into maps |
| `${seq}`, `${seq:<name>}` | process-global monotonic counters starting at 1 |
| `${once:<name>}` | minted once per scope from the shared counter |
| `${random:uuid\|int\|string}` | `int` in [0, 2^30); `string` is 8 hex characters |
| `${device_jwk:<device>}` | step input only, on a signing caller: the device's public JWK (T30) |

A whole-string token keeps its native type; embedded tokens are stringified (integral floats
without exponent).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T21.1 | `${seq}` MUST be global across scopes within a process. | `TestSeqGlobalAcrossScopes`, `TestSeq_UniqueAcrossConcurrentRunsAndScopes` |
| T21.2 | `${once}` MUST NOT be shared between scopes. | `TestOnce_ScopesDoNotShare` |
| T21.3 | An unresolved reference MUST be an error. | `TestUnresolvedRefErrors` |
| T21.4 | An embedded numeric capture MUST render without exponent. | `TestEmbeddedNumericCaptureHasNoExponent` |

**Deliberate limits.**
- `${seq}` is unique per process only; two runner processes against one database can collide.
- `random:string` has 32 bits; collisions on unique indexes become likely after tens of
  thousands of draws.

## T22. E2E matchers

**Code.** `go/tooling/e2e/internal/runtime/matcher.go`

**Purpose.** Response assertions. A scalar matches exactly (numeric types coerced; string never
equals number); a bare map is a partial nested match. Named matchers: `eq` (deep), `regex`
(captures interpolated as literals), `count`, `num` (numeric strings accepted), `distinct`,
`empty`, `not_empty`, `unwritten` (always fails, placeholder), `capture` (with an optional inner
matcher). proto3 JSON omits an empty list, a zero scalar and an unset message, so an absent field
is read as empty: `count == 0`, `empty`, `distinct` and `eq null` accept it. A capture of an
absent field fails and binds nothing.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T22.1 | Stray keys in a matcher MUST be refused. | `TestDecodeMatcher_RefusesAStrayKeyFromAnUnquotedComma` |
| T22.2 | Vacuous counts (`>= 0`, `!= -1`, …) MUST be refused at decode. | `TestCountMatcher_RefusesAPredicateEveryCountSatisfies` |
| T22.3 | `distinct` MUST refuse a `field` that no element carries instead of counting zero. | `TestDistinctMatcher_TypoInFieldIsLoud` |
| T22.4 | `eq 0` against a field absent from proto3 JSON MUST fail with an explanation of presence. | `TestExactMatcher_ZeroAgainstAnAbsentFieldExplainsPresence` |
| T22.5 | `capture` of an absent field MUST fail and bind nothing, also with an inner matcher that accepts absence. | `TestCapture_AbsentFieldFails` |
| T22.6 | `count == 0`, `empty`, `distinct` and `eq null` MUST accept an absent field as empty. | `TestCountMatcher`, `TestEmptyMatcher`, `TestExactMatcherAbsentVsNil`, `TestDistinctMatcher_AbsentListIsEmpty` |
| T22.7 | Matchers within one `expect` MUST evaluate in a deterministic order, and a capture used by a sibling matcher MUST resolve. | `TestMatchExpect_ASiblingSeesTheCapture`, `TestMatchExpect_ReportsTheSameFailureEveryRun` |
| T22.8 | Every spec the matcher messages suggest (the `unwritten` placeholder, the vacuous-count refusal) MUST be one that decode accepts. | `TestMatcherAdvice_Decodes` |
| T22.9 | `regex` MUST stringify a numeric response value the way interpolation does (no exponent) before matching it. | `TestRegex_NumericValueHasNoExponent` |
| T22.10 | A numeric capture interpolated into a `regex` pattern MUST be written the way interpolation writes it (no exponent) and quoted as a literal. | `TestRegexPatternWithANumericCapture`, `TestRegexPatternQuotesTheCapturedValue` |

**Deliberate limits.**
- The runner cannot tell a misspelt `expect` key from an omitted empty field. The code generator refuses a misspelt key against the response schema.

## T23. E2E REST caller

**Code.** `go/tooling/e2e/runner/caller.go` — `ResolveREST`, `Call`, `multipartBody`, `NewCallError`

**Purpose.** Path params are URL-escaped and removed from the body; declared query params move to
the query; for GET and DELETE every remaining scalar becomes a query param and lists repeat.
Lists in declared query params repeat the key, null query values are omitted, and numbers render
without exponent. An object bound to a declared query or path param, or a nested object on GET or
DELETE, is an error naming the field. Multipart carries the body remainder only, narrowed to
`body_field` when set. `raw_body_field` sends bytes verbatim. Status ≥ 400 becomes a `CallError` decoded from
`{error:{code,message,details}}`; binary media types yield only the `w17_wire` facts; an empty body
is `{}`.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T23.1 | Path, query and body routing MUST follow the endpoint bindings. | `TestResolveREST_*` |
| T23.2 | An error response MUST decode into the canonical envelope. | `TestNewCallError_DecodesTheCanonicalEnvelope` |
| T23.3 | Binary responses MUST yield the wire facts. | `TestDecodeWithWire` |
| T23.4 | Input that cannot be encoded for the method (such as a nested object on GET or DELETE) MUST be an error, never silently dropped. | `TestResolveREST_NestedInputOnBodylessVerbIsRefused` |
| T23.5 | Multipart MUST NOT repeat path and query bindings as form fields and MUST honour `body_field`. | `TestCall_MultipartSendsOnlyBodyFields` |
| T23.6 | Numbers routed into a path or query MUST render without exponent. | `TestResolveREST_NumbersRenderWithoutExponent` |
| T23.7 | A download step (`Download`) MUST fetch the object by the PATH of the rendered URL from its route prefix on (an absolute URL's host and any proxy prefix are dropped), under the route it names or the URL's own route (longest prefix), with `variant` as the only query; it MUST carry the session token only when that route is `AuthRequired` (an `anonymous` step sends none), and MUST refuse an empty URL, a URL with a query or fragment, a URL under no download route and an unknown `Route`. An unexpected refusal of the route fails the step. | `TestDownloadStep_RoundTripsAGeneratedImage`, `TestDownloadStep_FailsWhenTheRouteRefuses`, `TestResolveDownload` |

## T24. E2E MCP caller

**Code.** `go/tooling/e2e/runner/mcp.go`

**Purpose.** One `initialize` per caller (no auth header) and the session id reused; `tools/call`
with the bearer; JSON or SSE-framed responses; `structuredContent` preferred, else the first text
block as JSON. A JSON-RPC error carrying `rpc error: code = X desc = Y` becomes a `CallError`
with a `SCREAMING_SNAKE` code; anything else (HTTP ≥ 400, `isError: true`) is a transport error.
Multipart is refused; static headers are ignored. An `isError` result that names a status code is
the surface answering (T24.4).

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T24.1 | MCP calls and status mapping MUST behave as described. | `TestMCPCall_*`, `TestGrpcStatusFromMCPError*` |
| T24.2 | A non-status error MUST stay a transport failure. | `TestGrpcStatusFromMCPError_NonStatusErrorsStayTransportFailures` |
| T24.3 | With `WithOAuth`, an MCP call MUST present an access token the surface's authorization server issued for the resource its protected-resource metadata names, never the REST session: the caller registers one client per caller (redirect URI fixed at `http://127.0.0.1/callback`), starts an authorization with PKCE (S256) without following its redirect, approves it on the consent RPCs with the step's session (the first organization offered when `Get` is set), and redeems the code. One token per session is kept for the caller's lifetime; a step with no session gets no token and is refused by the surface. | `TestMCPCaller_OAuthExchange` |
| T24.4 | An `isError` tool result whose first text line is `<Code>: <message>` MUST become a `CallError` with that code in `SCREAMING_SNAKE` form (so `expect_error` matches it); any other `isError` result stays a transport failure. | `TestMCPCaller_OAuthExchange` |

**Deliberate limits.**
- An MCP refusal delivered as HTTP 401/403, or as an `isError` result that names no status code,
  can be asserted only with `expect_transport_error`, not `expect_error`.

## T25. E2E streams and events

**Code.** `go/tooling/e2e/runner/stream.go`, `go/tooling/e2e/runner/events.go` — `Await`

**Purpose.** Server-stream endpoints are opened (GET, SSE) and frames matched in order; unless
`allow_more`, the stream must close after the declared frames. A non-200 open or an `error` frame
is a `CallError`. Event subscriptions open before the call, one per topic; `Await` skips other
topics and times out after 5 s by default.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T25.1 | Stream frames MUST match in order, and the close and error rules MUST hold. | `TestExpectStream_*` |
| T25.2 | Event awaits MUST honour topic, timeout and error frames. | `TestAwaitEvent_*` |
| T25.3 | An awaited event MUST be one the subscription delivered after this step's call started: every frame the reader parsed before the mark set just before the call is skipped, so an earlier step's event that already arrived is never taken. | `TestAwaitEvent_ALateEventFromAnEarlierStepIsNotThisStepsEvent`, `TestSSESubscription_IgnoresFramesBeforeTheMark` |
| T25.4 | A suite MUST be able to assert that an event is not delivered (for example to another organization). | `TestAwaitEvent_AbsentAssertsNonDelivery`, `TestAwaitEvent_AbsentCannotCapture` |
| T25.5 | A frame whose `data:` is not JSON MUST fail the step, not yield empty data. | `TestAwaitEvent_NonJSONDataFailsTheStep`, `TestExpectStream_NonJSONFrameFailsTheStep` |

**Deliberate limits.**
- Client-streaming and bidirectional (WebSocket) streams are not supported.
- An await cannot attribute an event to the call: frames carry no server-side time or sequence,
  and the mark is compared with the time the reader parsed a frame. An earlier step's event that
  the server emits late, or that the reader parses only after the mark, passes an await whose
  `match` it satisfies — an empty `match` takes the first frame on the topic. A step that awaits
  a topic an earlier step also emits needs a `match` that tells the two events apart (an id the
  step's own call captured).

## T26. Stress

**Code.** `go/tooling/e2e/stress/engine.go`, `go/tooling/e2e/stress/report.go` — `Check`

**Purpose.** Setup steps through the runner, then a REST load phase over `fasthttp` in `pool`
(round-robin or random) or `sequence` mode, by count or duration, with warm-up, ramp and think
time. Teardown failure is non-fatal. The report gives p50/p95/p99/max and checks thresholds.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `Thresholds.ErrorRate` | `0` with `ErrorRateSet` false → unset | with `ErrorRateSet` true, `0` means no errors allowed |
| any threshold | none | a run that measured no requests fails every configured threshold |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T26.1 | A run that measured no requests MUST fail its configured thresholds. | `TestCheck_ZeroMeasuredRequestsFails` |
| T26.2 | `error_rate: 0` MUST mean "no errors allowed" when `ErrorRateSet` marks it configured. | `TestCheck_ErrorRateZeroWhenSetAllowsNoErrors` |
| T26.3 | The load phase MUST NOT send the bearer to capability-link endpoints. | `TestFireOp_CapabilityLinkGetsNoBearer` |

**Deliberate limits.**
- Load success is status < 400; response bodies are not checked.
- Without `ErrorRateSet`, a zero `ErrorRate` reads as unset, so existing threshold literals keep their meaning.

## T27. Dev PKI

**Code.** `go/tooling/certgen/certgen.go` — `EnsureCerts`; `go/tooling/certgen/lock_unix.go`

**Purpose.** Mint a development CA (`ca.crt`, `ca.key`) and server leaf (`server.crt`,
`server.key`) in a directory, idempotently. A leaf that no longer chains to the CA, covers the
requested names, carries both server and client usage, or is valid is re-minted.

**Configuration.** ECDSA P-256; 128-bit positive serials; 10-year validity; CA with
`MaxPathLenZero` and KeyUsage CertSign|CRLSign; leaf with ServerAuth and ClientAuth and SANs = the
given names plus `localhost`, `127.0.0.1`, `::1`. Keys `0600`, certificates `0644`, a new
directory `0700` with a `.gitignore` ignoring everything.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T27.1 | Only missing files, and a leaf T27.6 re-signs, MUST be written; a second run MUST change nothing. | `TestEnsureCertsIdempotent` |
| T27.2 | A half-present CA or leaf MUST be refused, never overwritten. | `TestEnsureCA_HalfPresent_*`, `TestEnsureLeaf_HalfPresent_*` |
| T27.3 | A reused CA MUST be a valid, unexpired signing CA whose key matches. | `TestValidateReusableCA` |
| T27.4 | Concurrent runs MUST produce a consistent pair (serialised by `flock` on unix). | `TestEnsureCerts_ConcurrentMint_ConsistentPair` |
| T27.5 | Serials MUST never be zero. | `TestRandSerialFrom_NeverZero` |
| T27.6 | An existing leaf MUST be re-signed when it is not signed by the current CA, misses a requested SAN, is outside its validity window, does not match its key, or lacks ServerAuth or ClientAuth extended key usage. | `TestEnsureLeaf_ReMintedAfterCAReMint`, `TestEnsureLeaf_ReMintedForANewSAN`, `TestEnsureLeaf_ReMintedWhenExpired`, `TestEnsureLeaf_ReMintedWithoutClientAuth`, `TestEnsureLeaf_ReMintedWithoutServerAuth`, `TestEnsureLeaf_ReMintedWhenTheKeyDoesNotMatch` |
| T27.7 | An unreadable leaf MUST be refused, not overwritten. | `TestEnsureLeaf_UnreadableIsRefused` |
| T27.8 | Every private key written, a re-minted one included, MUST be mode 0600 whatever mode the file it replaces had; certificates and keys MUST be written to a temporary file beside their path and renamed over it, so no reader sees a half-written PEM and no temporary file is left behind. | `TestEnsureLeaf_ReMintedKeyIsOwnerOnly` |

**Deliberate limits.**
- Development only; no scheduled renewal (a leaf is re-minted only when `EnsureCerts` runs). Permissions of an existing directory are not tightened. The lock
  is a no-op outside unix.

## T28. Path guard

**Code.** `go/tooling/pathguard/pathguard.go` — `Join`, `Contains`, `ValidateRel`

**Purpose.** Lexical containment of relative paths under a base.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T28.1 | `Join` MUST reject empty and absolute paths, `..` escapes and a path resolving to the base itself. | `TestJoin` |
| T28.2 | `Contains` MUST check an already-joined path. | `TestContains` |
| T28.3 | Control characters MUST be rejected. | `TestControlCharsRejected` |
| T28.4 | `ValidateRel` MUST allow `.`. | `TestValidateRel` |

**Deliberate limits.**
- Purely lexical: symlinks are not resolved.

## T29. Plugin digest

**Code.** `go/tooling/plugindigest/plugindigest.go` — `Of`, `Check`, `Classify`, `ToolchainWritten`, `UncoveredSamples`, `Uncovered`, `Prune`

**Purpose.** The canonical digest of a plugin tree, pinned in the lock and bound by the plugin
signature. Length-prefixed, versioned, over sorted paths; covers each regular file's path,
executable bit and content. Skipped: directories named `.git`, `node_modules`, `.w17dev` at any
depth; the path `src/gen`; files named `.DS_Store`; the root `plugin.sig` only.

`Classify(rel)` gives every file path one class, from the same skip rules: `Covered` (hashed),
`Metadata` (the plugin root's own `.git`, the root `plugin.sig`, `.DS_Store` — nothing reads it
as plugin content; a reader that ships or stages files drops it) or `NotCovered` (under `src/gen`,
`node_modules`, `.w17dev`, or a `.git` directory BELOW the root, which git cannot commit and no
release carries — a reader refuses it). `ToolchainWritten(rel)` is the one carve-out from that
refusal: `src/gen/pb/**`, `src/gen/interfaces.go` and `src/gen/features.go`, which w17's own
toolchain writes. `UncoveredSamples()` derives sample paths from the skip rules for readers' tests.
`Uncovered(dir)` lists, sorted and slash-separated, every file `Classify` calls `NotCovered`.
`Prune(dir)` removes those locations without following symlinks, so a fetched tree holds only
covered content plus the metadata. Neither changes the digest value.

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T29.1 | Shifting bytes across file boundaries MUST change the digest. | `TestOf_ShiftedBoundariesDoNotCollide` |
| T29.2 | The executable bit MUST be covered. | `TestOf_ExecutableBitIsCovered` |
| T29.3 | Regenerated code under `src/gen` MUST NOT change the digest. | `TestOf_IgnoresRegeneratedPb` |
| T29.4 | Only the root `plugin.sig` MUST be excluded; a signature file below the root MUST be covered. | `TestSignatureFileIsNotPartOfTheDigest`, `TestASignatureFileBelowTheRootIsStillCovered` |
| T29.5 | Symlinks and other non-regular files MUST be refused. | `TestOf_RefusesASymlink`, `TestOf_RefusesANamedPipe` |
| T29.6 | `Check` MUST require 64 lower-case hex characters. | `TestCheck_RequiresLowerCaseHexOfTheRightLength` |
| T29.7 | After `Prune`, every file in a plugin tree MUST be covered by the digest, so whatever is compiled or loaded from it is covered or regenerated from covered input. | `TestPrune_LeavesOnlyCoveredContent` |
| T29.8 | `Uncovered` MUST name every file the digest does not cover in a location a consumer could compile from, a `.git` below the root included. | `TestUncovered_NamesEveryFileOutsideTheDigest` |
| T29.9 | `Prune` MUST NOT follow a symlink out of the tree, and MUST leave the digest unchanged. | `TestPrune_DoesNotFollowSymlinks`, `TestPrune_LeavesOnlyCoveredContent` |
| T29.10 | Every location the digest skips MUST be classified `Metadata` or `NotCovered`, never `Covered`, and `Uncovered` MUST list a file exactly when `Classify` says `NotCovered`; only the root `.git` is metadata. | `TestClassify_EverySkipLocationIsClassified`, `TestClassify_OnlyTheRootGitIsMetadata`, `TestClassify_AgreesWithOfAndUncovered` |
| T29.11 | `ToolchainWritten` MUST be exactly `src/gen/pb/**`, `src/gen/interfaces.go` and `src/gen/features.go`. | `TestToolchainWritten_IsExactlyThePbAndTheTwoGeneratedFiles` |

**Deliberate limits.**
- The digest value does not change with `Uncovered` and `Prune`, so existing pins stay valid. The
  SDK does not call either on its own: a consumer that fetches a plugin tree must call `Prune`
  (or refuse a tree for which `Uncovered` is non-empty) before anything regenerates into the tree
  or compiles it. Code generated for a consumer must use this API for T29.7 to hold there.

## T30. E2E device keys (DPoP)

**Code.** `go/tooling/e2e/runner/devices.go` — `Signer`, `Device`, `Devices`, `WithDevices`,
`DevicesFrom`, `DeviceFrom`, `CallAuth`; `RESTCaller.WithSigner`, `SSEStreamCaller.WithSigner`,
`SSESubscriber.WithSigner`; `go/tooling/e2e/runner/scenario.go` — `runStep` (`${device_jwk:…}`);
`go/tooling/e2e/internal/runtime/interpolate.go` — `ExpandWith`; `go/tooling/e2e/dpope2e/dpope2e.go`
— `New`, `WithOrigin`, `Signer.Client`, `Signer.Do`, `Signer.PublicJWK`;
`go/tooling/e2e/stress/caller.go` — `LoadCaller.WithSigner`, `FireAs`; `go/tooling/e2e/stress/engine.go` — `Run`

**Purpose.** Run the suites against a surface whose auth method binds tokens to device keys (RFC
9449). The generated runner opts in per caller with `WithSigner(dpope2e.New())` when the API
binds devices, and marks the token mints (`IsDeviceMintMethod`) with `Endpoint.Mint`. The runner
chooses the device a step signs as and holds no key material; `dpope2e` holds the keys and makes
the proofs, so a suite that never imports it never depends on `lib/dpop` or JOSE (the module's
DPoP isolation gate allows `tooling/e2e/dpope2e` and nothing else under `tooling`).

A signing caller sends `Authorization: DPoP <token>` with a proof by the key the token was minted
for, an unbound proof and no token on a mint, and nothing DPoP on a call with neither. Only a call
to the caller's own origin is signed: a redirect to another origin (a presigned download URL) is
followed with no proof and no `Authorization`, as Go's client already drops `Authorization` from a
Bearer call redirected to another host. A proof names the origin of the caller's base URL, or the
public origin `dpope2e.WithOrigin` gives when the runner reaches the gateway by another address
(`htu` is that origin plus the request path; the request still goes to the base URL). With
`WithOrigin`, a redirect to an absolute URL on the public origin is a redirect home: it is dialled
at the base URL and signed. Nonces follow
`dpopclient` (remembered per key and origin, one retry on `use_dpop_nonce`; the gateway sends
`DPoP-Nonce` on a verified response only when it changed, so a response without one keeps the held
nonce, and a challenged request whose retry passes keeps the challenge's nonce). One `dpope2e.Signer`
may serve every caller; a device's key is the same for all of them.

Devices belong to a run: `RunSteps` takes the `Devices` its context carries, else a fresh set, so
two scenarios never share a key. A mint signs as, in order:

1. `Step.Device`, when set (two devices of one principal; a proof by the wrong key);
2. the device of an earlier UNFINISHED mint — one that captured no token, such as `SignIn`
   answering `mfa_required` or `SignUp` awaiting confirmation — that captured a string the mint's
   input carries: `VerifyMfa` sends the `challenge_id` `SignIn` answered and is signed by
   `SignIn`'s key. The entry is spent when the chaining mint succeeds (a refused attempt may
   retry); a finished mint's captures (a user id, a trust token) chain nothing;
3. the device of the slot its token lands in: the capture bound to the response's `token` field
   (every auth-plugin mint names it so). Signing in again into one slot reuses its device, as one
   client does; another principal's slot is another device;
4. otherwise a device of its own, used by that step alone (a sign-up that captures no token, a
   refused sign-in).

The token a mint captured from `token` is that device's, so a later step presenting it —
`auth.token`, `token_from`, an await's `token_from`, a `credential: DPoP …` — signs with its key
wherever it was copied. No other captured value is ever taken for a token. An MFA sign-in's
first mint captures no token, so it is a device of its own (rule 4) that the second mint then
joins: signing in again with MFA into an existing slot makes a new device, and a scenario that
means the same browser across that re-sign-in names it with `device:`. `Step.Device` names share
one namespace with the token slots: `device: auth.token` is the session's device.

`${device_jwk:<name>}` in a step's input expands to the public JWK (JSON, no private member) of the
device `<name>` — the `public_key` of `CreateApiToken` and `IssueBotToken` — and the token that
step captures from `token` is bound to that device. Anywhere else (headers, expectations, stress
load ops) it is an error that says where it is allowed.

A refusal carrying `DEVICE_REVOKED` — on a caller or on the stress load — marks the device
revoked. It keeps signing with the revoked key, so every later call presenting its token is
refused for the same reason. Its next mint signs with a new key, which the device adopts only if
that mint answers 2xx: a refused re-sign-in leaves the revoked key and its token as they were, and
a successful one makes a new device. The stress engine runs setup, load and teardown on one set
and signs the load with the device of the setup's `auth.token`.

**Configuration.**

| Setting | Default | Invalid or edge values |
|---|---|---|
| `WithSigner(…)` on a caller | none: Bearer, no DPoP header, wire unchanged | a base URL with no scheme and host → every signed call fails with `dpopclient.ErrNoOrigins` |
| `dpope2e.WithOrigin(origin)` | the base URL's origin | not `scheme://host[:port]`, or with a path, query or fragment → every signed call fails naming `WithOrigin`; unsigned calls are unaffected |
| `Endpoint.Mint` | false | with `TokenFrom` → the step fails before sending |
| `Step.Device` | derived (above) | — |
| `${device_jwk:<name>}` | — | on a caller without a signer, with no name, naming two devices in one step, or outside a step's input → the step fails before sending |
| `credential:` | sent as written | `DPoP <token>` on a signing caller is signed for like a token |

**Guarantees.**

| ID | Guarantee | Test |
|---|---|---|
| T30.1 | A call presenting a minted token MUST carry a proof by the key that minted it, through the gateway's nonce challenge. | `TestDPoP_SignInThenCallSignsWithTheMintingKey` |
| T30.2 | A mint MUST carry an unbound proof and no stored token, even on an auth-required endpoint with a session bound. | `TestDPoP_MintSendsNoStoredToken`, `TestFireAs_MintCarriesAnUnboundProof`, `TestStepToken_MintPresentsNoToken` |
| T30.3 | Each principal's slot MUST be its own device; signing in again into a slot MUST reuse its device; `Step.Device` MUST make another; a mint with no slot MUST be a device of its own. | `TestDPoP_KeyPerPrincipal`, `TestDevices_TokenFollowsItsMint`, `TestDevices_AnUnboundMintIsItsOwnDevice` |
| T30.4 | Two runs MUST NOT share a device key. | `TestDPoP_RunsDoNotShareKeys` |
| T30.5 | Every call presenting a revoked device's token MUST be refused with `DEVICE_REVOKED` reaching `expect_error`; the device's next mint MUST sign with a new key, adopted only when that mint succeeds; the stress load MUST read a revocation the same way. | `TestDPoP_DeviceRevoked`, `TestFireAs_ReadsARevocation` |
| T30.6 | A `DPoP` credential, a server stream and event subscriptions (the step's and an await's `token_from`) MUST be signed by the key of the token they present. | `TestDPoP_DPoPCredentialIsSigned`, `TestDPoP_StreamIsSigned`, `TestDPoP_EventSubscriptionsAreSigned` |
| T30.7 | A signing caller MUST NOT send DPoP headers on a call with no token that is not a mint, nor consult the signer for it. | `TestDPoP_AnonymousCallCarriesNoProof` |
| T30.8 | Without `WithSigner` every header of every request MUST be what it was before. | `TestDPoP_OffModeWireIsUnchanged`, `TestFire_OffModeSendsTheBearer` |
| T30.9 | The stress load MUST sign with the setup session's key and spend a nonce challenge only on a key's first proofs. | `TestRun_DPoPLoadSignsWithTheSetupKey` |
| T30.10 | Only the capture of a mint's `token` field MUST be taken for a token; a mint MUST chain only on a string an unfinished mint captured, once; a finished mint's captures MUST NOT move another principal's mint to its device. | `TestTokenCapture`, `TestDevices_AFinishedMintChainsNothing`, `TestDevices_AnUnfinishedMintChainsOnce` |
| T30.11 | The runner and the stress engine MUST NOT import `lib/dpop` or JOSE; only `dpope2e` may. | `TestDPoPImportsStayInsideTheOptInPackages` |
| T30.12 | The two mints of an MFA sign-in MUST be signed by one key. | `TestDPoP_MFASignInSignsBothMintsWithOneKey` |
| T30.13 | `${device_jwk:<name>}` MUST expand to that device's public JWK with no private member, the token the step captures MUST sign with that device's key, and a caller without a signer, or a use outside a step's input, MUST refuse it saying why. | `TestDPoP_DeviceJWKBindsAnAPIToken`, `TestPublicJWK_HasNoPrivateMember`, `TestDPoP_DeviceJWKNeedsASigningCaller`, `TestDPoP_DeviceJWKOutsideTheInputIsNamed`, `TestDeviceJWKOutsideExpandWithIsNamed` |
| T30.14 | A redirect to another origin MUST be followed without a proof or `Authorization`, signed call or not. | `TestDPoP_CrossOriginRedirectGoesUnsigned` |
| T30.15 | With `WithOrigin`, proofs MUST name the public origin while requests go to the base URL, for the callers and the stress load; a redirect onto the public origin MUST be dialled at the base URL and signed; an origin with a path, query or fragment MUST be refused. | `TestDPoP_WithOriginSignsForThePublicOrigin`, `TestFireAs_WithOriginSignsForThePublicOrigin`, `TestDPoP_WithOriginRedirectOnThePublicOriginIsHome`, `TestWithOrigin_RefusesAPathQueryOrFragment` |
| T30.16 | Against the gateway's gate, which sends `DPoP-Nonce` only when the proof's nonce is not the current one, the stress engine's `Signer.Do` MUST keep the challenge's nonce when the retry's response carries none, and keep its nonce through responses without one: a run across nonce-bucket rotations meets one challenge in all. | `TestDo_NonceSentOnlyOnChange_AcrossRotations` |

**Deliberate limits.**
- A token the run did not mint (a fixture constant, a value built by hand) signs with the key of
  the slot it is read from, which the gateway refuses if it was bound to another key.
- A device becomes revoked only when a `DEVICE_REVOKED` refusal for it is seen. Until then it signs
  with its old key, so a scenario that revokes a device and signs in again on it without a call in
  between presents the revoked key, and the sign-in is refused.
- "A revoked key cannot mint again" cannot be expressed once the revocation was seen: the next
  mint signs with a new key, and every successful mint adopts it.
- A mint refused for `DEVICE_REVOKED` is not retried; the step reports what the gateway said.
- A mint chains on any string an unfinished mint of the run captured and no mint has spent yet; a
  mint input that carries one by coincidence signs as that mint's device.
- A refused step usually captures no token, so a refused re-sign-in signs as a device of its own
  unless it names the slot's device with `device:`.
- MCP is never signed: it sends the token as a bearer. Against a surface that binds devices an
  MCP scenario needs a token that passes there without a proof (an `mcp_only` API token), or DPoP
  on MCP, which the runner does not do.
- With `WithOrigin`, the request carries the base URL's host; a gateway that routes by `Host`
  sees the address the runner dialled.
- Keys are Ed25519 (EdDSA, like every first-party client since 0.4), in memory, made on first use,
  never written.
