package migratecli

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/lib/dpop/dpopclient"
	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/devhost"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

// Fetching from a deployed binary, and the one thing it costs.
//
// `apply --fetch` is the shape a read-only container wants: pull the set from
// the console, apply it, never touch a disk. Nothing in it is new machinery —
// it is the same MigrationFetch RPC `w17ctl migrate fetch` calls, from a
// process that happens to also hold the database.
//
// ⚠️ It puts a CONSOLE CREDENTIAL in the deployment. A box that holds only a
// database password today would hold a console token too. That is a real
// widening and it is why `apply --migrations <dir>` stays: an operator who
// would rather fetch on a workstation and ship artefacts can still do exactly
// that, and never set W17_TOKEN at all.
//
// The token is an API token minted for a MACHINE account — console →
// Organizations → your org → Machine accounts — not a login session, and not a
// person's own token either: a deployment should carry a credential someone can
// revoke on its own without logging anybody out.
//
// ⚠️ This used to name the RPCs (`CreateApiToken / ListApiTokens /
// RevokeApiToken`), and the refusal below repeated it. Two things were wrong
// with that, and both bite in practice: an RPC name
// is not something a reader can run — no w17ctl command issues a token, so the
// advice named an act the tool printing it cannot perform — and
// `CreateApiToken` mints for the CALLER, which is a person, while a deploy
// wants a machine account's. Every other place that explains W17_TOKEN
// (`w17ctl/README.md`, the guide, `authdiag.go`, all six CI templates) already
// said "machine account, console → Organizations → …". This file was the only
// one that did not.

const (
	// envConsoleAddr is the console this binary fetches from.
	envConsoleAddr = "W17_CONSOLE_ADDR"
	// envToken is the bearer presented to it.
	//
	// No CONSOLE_ prefix, and that is the rule the rest of this family
	// follows: CONSOLE_ says WHERE to connect (ADDR, ORG, CA,
	// TLS_SKIP_VERIFY); a credential says WHO you are, and the one that came
	// first — W17_PASSWORD — carries no prefix either.
	envToken = "W17_TOKEN" // #nosec G101 -- the NAME of the env var a token is read FROM, not a token
	// envConsoleOrg is the active organisation, when the account is in more
	// than one. A single-org account can leave it unset — the console infers.
	envConsoleOrg = "W17_CONSOLE_ORG"
	// envSkipVerify is the DEV escape hatch for a console serving a
	// throwaway self-signed cert. Same variable w17ctl has always honoured,
	// deliberately: a second spelling would mean an operator who set the one
	// they knew about got a TLS failure from the half that had not heard of
	// it.
	envSkipVerify = "W17_CONSOLE_TLS_SKIP_VERIFY"
	// envConsoleCA points at a PEM bundle to trust IN ADDITION to the system
	// roots. An on-prem console behind a private CA is the case this exists
	// for; without it the only way to reach one is the skip-verify hatch,
	// which turns "trust this specific issuer" into "trust anyone".
	envConsoleCA = "W17_CONSOLE_CA"
)

// fetchMigrations pulls every migration up to each target's pin.
func fetchMigrations(ctx context.Context, projectID string, targets []migrate.ConnTarget, getenv func(string) string) ([]*applyfetchpb.Migration, error) {
	migs, _, err := fetchMigrationsReporting(ctx, projectID, targets, nil, getenv)
	return migs, err
}

// fetchMigrationsReporting is fetchMigrations that also tells the console what
// the target databases have applied (see appliedHeads), and returns what the
// console says was REPLACED on each connection (`w17ctl migrate replace`) —
// connection → replaced id → its replacement — for migrate.Config.Replaced.
func fetchMigrationsReporting(ctx context.Context, projectID string, targets []migrate.ConnTarget, heads []*applyfetchpb.AppliedHead, getenv func(string) string) ([]*applyfetchpb.Migration, map[string]map[string]string, error) {
	var want []*applyfetchpb.Target
	for _, t := range targets {
		if t.TargetMigrationID == "" {
			continue // never schema-pushed; nothing to fetch
		}
		want = append(want, &applyfetchpb.Target{
			Connection:      t.Connection,
			UpToMigrationId: t.TargetMigrationID,
		})
	}
	// Nothing pinned, nothing to fetch — and so no console needed. Checked
	// before the address, so `apply --fetch` on a lock whose served
	// connections are all unpinned warns and finishes instead of failing on
	// a console it never had to call.
	if len(want) == 0 {
		return nil, nil, nil
	}
	addr := getenv(envConsoleAddr)
	if addr == "" {
		return nil, nil, fmt.Errorf(
			"migrate: --fetch needs a console address\n"+
				"  fix: set %s to the console's gRPC endpoint (e.g. grpcs://api.w17.app:50051),\n"+
				"       or drop --fetch and point --migrations at artefacts fetched elsewhere",
			envConsoleAddr,
		)
	}

	conn, auth, err := dialFetch(addr, getenv)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = conn.Close() }()

	resp, err := applyfetchpb.NewMigrationFetchClient(conn).FetchMigrations(ctx, &applyfetchpb.FetchMigrationsRequest{
		ProjectId:                projectID,
		Targets:                  want,
		UnderstandsCheckSeverity: true,
		AppliedHeads:             heads,
	})
	if err != nil {
		return nil, nil, fetchRefusal("migrate", "fetch", addr, auth, err)
	}
	migs, err := requestedOnly(resp.GetMigrations(), want)
	if err != nil {
		return nil, nil, err
	}
	var replaced map[string]map[string]string
	for _, r := range resp.GetReplaced() {
		if replaced == nil {
			replaced = map[string]map[string]string{}
		}
		if replaced[r.GetConnection()] == nil {
			replaced[r.GetConnection()] = map[string]string{}
		}
		replaced[r.GetConnection()][r.GetMigrationId()] = r.GetReplacedBy()
	}
	return migs, replaced, nil
}

// appliedHeads reads each pinned connection's applied head from its database,
// for the console to keep (FetchMigrationsRequest.applied_heads).
//
// The console uses it for ONE thing: refusing to replace a stored migration
// that some database already applied (`w17ctl migrate replace`). That refusal
// is only as good as the reports behind it, so every fetch that holds the
// database reports — `apply --fetch` and `status --fetch` — and the runbook for
// a failed migration has every environment run `status --fetch` before the
// replace.
//
// Best effort, and silent about it: a database that cannot be read here is
// read again by the plan a moment later, and THAT failure is the one worth
// reporting.
//
// Each report names its database (databaseID), because the console judges a
// database by its LATEST report: one that rolled a migration back reports the
// lower head and stops blocking a replace of it. So a database with nothing
// applied reports too — an empty head — when it has an id; without one an
// empty head says nothing and is not sent.
func appliedHeads(ctx context.Context, targets []migrate.ConnTarget, applierFor func(string) (migrate.Applier, error), dsnOf func(string) string) []*applyfetchpb.AppliedHead {
	var out []*applyfetchpb.AppliedHead
	for _, t := range targets {
		if t.TargetMigrationID == "" {
			continue
		}
		a, err := applierFor(t.Connection)
		if err != nil {
			continue
		}
		head, err := a.AppliedHead(ctx)
		_ = a.Close()
		if err != nil {
			continue
		}
		id := ""
		if dsnOf != nil {
			id = databaseID(dsnOf(t.Connection))
		}
		if head == "" && id == "" {
			continue
		}
		out = append(out, &applyfetchpb.AppliedHead{Connection: t.Connection, MigrationId: head, DatabaseId: id})
	}
	return out
}

// databaseID is the identity a database's reports carry
// (AppliedHead.database_id): a SHA-256 of WHERE the database is — the
// connection URL's scheme, host and path — leaving out the credentials and
// the query string.
//
// Why the location and not an id stored in the database: it needs no write
// (`status --fetch` must stay read-only, and an id written into the database
// would be copied by every dump restored elsewhere — a staging restored from
// production would then speak for production), it is the same for every job
// and replica deploying that database, and a password rotation does not
// change it. What it cannot do: two databases reached by the same URL in
// different networks share it, and a database moved to a new URL starts a
// new one, leaving its old reports standing. The first can let a later
// report from the twin lift a block; that is why the replace still needs
// its caller's statement and why `migrate apply` refuses a database whose
// head was replaced — the report is the first guard, never the only one. The
// second only ever keeps a block, the safe direction.
//
// Empty when the URL does not parse or names no location.
func databaseID(dsn string) string {
	if dsn == "" {
		return ""
	}
	u, err := url.Parse(dsn)
	if err != nil {
		return ""
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme == "postgresql" {
		scheme = "postgres"
	}
	loc := strings.ToLower(u.Host) + u.Path
	if u.Opaque != "" { // file:app.db
		loc = u.Opaque
	}
	if scheme == "" || loc == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(scheme + "://" + loc))
	return hex.EncodeToString(sum[:16])
}

// requestedOnly narrows a fetched set to the connections that were asked
// for, and refuses a set that names one migration twice.
//
// The reply is the console's answer, not this binary's: a connection nobody
// requested would be written beside this bundle's artefacts (or applied, for
// an in-memory fetch, to whatever that name resolves to here), so it is
// dropped rather than trusted. A duplicate `(connection, id)` is refused
// outright: the two copies land on one path, and which body survives would
// depend on the order of the reply.
func requestedOnly(migs []*applyfetchpb.Migration, want []*applyfetchpb.Target) ([]*applyfetchpb.Migration, error) {
	asked := make(map[string]bool, len(want))
	for _, t := range want {
		asked[t.GetConnection()] = true
	}
	seen := make(map[[2]string]bool, len(migs))
	out := make([]*applyfetchpb.Migration, 0, len(migs))
	for _, m := range migs {
		if !asked[m.GetConnection()] {
			continue
		}
		key := [2]string{m.GetConnection(), m.GetId()}
		if seen[key] {
			return nil, fmt.Errorf("migrate: the console returned migration %s/%s twice — refusing a set in which one id names two bodies", m.GetConnection(), m.GetId())
		}
		seen[key] = true
		out = append(out, m)
	}
	return out, nil
}

// fetchMaxRecvMsgSize bounds one fetch response. A response carries every
// migration body up to the pin, which outgrows gRPC's 4 MiB default on any
// real schema history — the same reason w17ctl lifts it.
const fetchMaxRecvMsgSize = 256 << 20

// dialFetch reports how the calls authenticate (fetchAuth), which is what the
// refusal explanation turns on.
func dialFetch(addr string, getenv func(string) string) (*grpc.ClientConn, fetchAuth, error) {
	target, creds := transportFor(addr, getenv)
	opts, auth, err := fetchCredentials(addr, getenv)
	if err != nil {
		return nil, auth, err
	}
	opts = append([]grpc.DialOption{creds}, opts...)
	opts = append(opts, grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(fetchMaxRecvMsgSize)))
	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, auth, fmt.Errorf("migrate: connect %s: %w", addr, err)
	}
	return conn, auth, nil
}

// fetchRefusal explains a failed call to the console. tool prefixes the
// message ("migrate", "fixtures"), what names the call ("fetch", "list",
// "render app/users"). An Unauthenticated reply names the variables to set,
// and what it says depends on how the call authenticated: a console that
// binds devices refuses a plain bearer, and one that does not refuses the
// DPoP scheme, so each half points at the other. Any other failure keeps its
// cause, wrapped.
func fetchRefusal(tool, what, addr string, auth fetchAuth, err error) error {
	switch {
	case errors.Is(err, dpopclient.ErrDeviceRevoked):
		return fmt.Errorf(
			"%s: %s refused the %s: the device key in %s was revoked\n"+
				"  fix: make a new key (W17_DPOP_KEY=<new file> w17ctl key public), issue a new\n"+
				"       machine-account token for it, and deploy both — a revoked key is refused for good\n"+
				"  raw: %v",
			tool, addr, what, envDPoPKey, err)
	case errors.Is(err, dpopclient.ErrSessionExpired):
		return fmt.Errorf(
			"%s: %s refused the %s: the token in %s has expired\n"+
				"  fix: issue a new machine-account token for the same device key and deploy it\n"+
				"  raw: %v",
			tool, addr, what, envToken, err)
	case status.Code(err) != codes.Unauthenticated:
		return fmt.Errorf("%s: %s from %s: %w", tool, what, addr, err)
	}
	keyHint := "       If this console binds tokens to a device key, set " + envDPoPKey + " to the\n" +
		"       key file the token was issued for (W17_DPOP_KEY=<file> w17ctl key public prints it).\n"
	switch auth {
	case authKeyNoToken:
		// Nothing was sent: the fix is the token, and the key is already set.
		keyHint = ""
	case authSigned:
		keyHint = "       The call was signed with " + envDPoPKey + ": the token must be the one issued\n" +
			"       for that key, and a console that binds no devices refuses a signed call —\n" +
			"       unset " + envDPoPKey + " for it.\n"
	}
	return fmt.Errorf(
		"%s: %s refused the %s: not authenticated\n"+
			"  fix: set %s to an API token minted for a MACHINE account —\n"+
			"       in the console: Organizations → your org → Machine accounts.\n"+
			"       There is no w17ctl command for this; it is a console act.\n"+
			"%s"+
			"  why: a deploy needs a credential of its own rather than a person's login\n"+
			"       session, so it can be revoked without logging anybody out\n"+
			"  raw: %v",
		tool, addr, what, envToken, keyHint, err,
	)
}

// transportFor strips the scheme and decides TLS.
//
// `grpcs://` and a bare host:port both mean TLS; only an explicit `grpc://`
// opts out, and that is for a sidecar or a loopback proxy where the operator
// has decided the network is the trust boundary. Defaulting the BARE form to
// TLS rather than to plaintext is deliberate: the failure mode of guessing
// wrong in the other direction is a bearer token sent in the clear, and it
// fails silently — the call succeeds.
func transportFor(addr string, getenv func(string) string) (string, grpc.DialOption) {
	if rest, ok := strings.CutPrefix(addr, "grpc://"); ok {
		return rest, grpc.WithTransportCredentials(insecure.NewCredentials())
	}
	target := strings.TrimPrefix(addr, "grpcs://")
	return target, grpc.WithTransportCredentials(credentials.NewTLS(consoleTLSConfig(getenv, target, os.Stderr)))
}

// consoleTLSConfig is the VERIFICATION policy, kept apart from the transport
// choice above so both arms of that choice stay readable side by side.
//
// System roots by default. W17_CONSOLE_CA adds a private CA — additive, since
// a console behind one is usually one of several endpoints a deployment
// talks to. W17_CONSOLE_TLS_SKIP_VERIFY is the last-resort dev hatch, and it
// is the same variable w17ctl reads: one endpoint, one spelling. It applies to
// a development host only (devhost.IsLocal), and says so on warn each time:
// set in a shell profile or a pipeline, it must not quietly turn off the
// verification of a production console.
func consoleTLSConfig(getenv func(string) string, target string, warn io.Writer) *tls.Config {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if path := getenv(envConsoleCA); path != "" {
		if pool, err := caPool(path); err == nil {
			cfg.RootCAs = pool
		}
		// An unreadable CA is deliberately NOT fatal: the dial then fails
		// verification and says so, which is a clearer story than a config
		// error thrown before anything was attempted — and it fails CLOSED,
		// because the system roots do not vouch for a private CA.
	}
	if strings.EqualFold(getenv(envSkipVerify), "true") {
		if devhost.IsLocal(target) {
			cfg.InsecureSkipVerify = true //nolint:gosec // G402: explicit DEV escape hatch behind a named env knob, development hosts only; the default verifies against system roots.
			_, _ = fmt.Fprintf(warn, "warning: %s=true: the certificate of %s is not verified\n", envSkipVerify, target)
		} else {
			_, _ = fmt.Fprintf(warn, "warning: %s=true is ignored for %s: it applies to a development host only (localhost, a private address, a compose service name); the certificate is verified\n", envSkipVerify, target)
		}
	}
	return cfg
}

// caPool builds a root pool of the system roots PLUS the PEM bundle at path.
// Additive rather than replacing: a console reached through a private CA is
// usually one of several endpoints a deployment talks to.
func caPool(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path) // #nosec G304 -- an operator-supplied CA bundle path is the input
	if err != nil {
		return nil, err
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("no certificates in %s", path)
	}
	return pool, nil
}

// bearerCreds attaches the API token, and the active org when one is set.
type bearerCreds struct{ getenv func(string) string }

// GetRequestMetadata attaches the token when there is one, and NOTHING when
// there is not.
//
// An empty token is deliberately not an error here. Whether the fetch surface
// is gated is the CONSOLE's policy, not this client's to assume: a dev or
// in-process console serves it ungated, and refusing to dial one because no
// token was set would be this code deciding a question it does not own. The
// server's own refusal is the answer, and fetchMigrations turns that into the
// sentence naming the variable to set.
func (b bearerCreds) GetRequestMetadata(_ context.Context, _ ...string) (map[string]string, error) {
	token := b.getenv(envToken)
	if token == "" {
		return nil, nil
	}
	md := map[string]string{"authorization": "Bearer " + token}
	if org := b.getenv(envConsoleOrg); org != "" {
		md["w17-org"] = org
	}
	return md, nil
}

// RequireTransportSecurity reports false so a deliberate `grpc://` sidecar
// dial still carries the bearer. TLS is the default for every other form —
// see transportFor.
func (bearerCreds) RequireTransportSecurity() bool { return false }
