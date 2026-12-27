package configtype

// A DSN is checked by its kind, and within the kind by its provider: the
// kind names the schemes it takes (an abstract layer: a mail DSN, a bus DSN,
// a SQL DSN), and the provider of each scheme parses the value with the
// parser its reader uses, so the rules are written once (docs/specs/secrets/
// config-value-types.md in the platform). Nothing here guesses a kind from
// what a value looks like: a marker declares it.

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/wandering-compiler/sdk/go/lib/pgdsn"
)

// The DSN kinds.
const (
	// KindSQL: a PostgreSQL connection string, as pgx reads it (a URI, or
	// libpq's keyword/value form).
	KindSQL = "sql"
	// KindKV: a Redis DSN as lib/storage and the event bus read it.
	KindKV = "kv"
	// KindKVConn: a generated domain's Redis connection: a KV DSN, or a bare
	// host:port read as redis://host:port; never a cluster.
	KindKVConn = "kv_conn"
	// KindObjectStore: an object store as lib/storage reads it: an absolute
	// path, file:///<path>, s3://<bucket>, azblob://<account>/<container>.
	KindObjectStore = "object_store"
	// KindBus: the event bus's broker: nats:// or tls:// (a comma list), an
	// Azure Service Bus connection string, or a Redis DSN.
	KindBus = "bus"
	// KindMail: an egress mail client (lib/egress/mail).
	KindMail = "mail"
	// KindHTTPClient: an egress REST client (lib/egress).
	KindHTTPClient = "http_client"
	// KindEgress: an egress client of either kind, told apart by scheme.
	KindEgress = "egress"
	// KindLoad: the load-statistics store (lib/loadstat).
	KindLoad = "load"
	// KindSentry: a Sentry DSN.
	KindSentry = "sentry"
)

// Scheme names of the forms that are no URL.
const (
	// SchemePath is an absolute path (an object store).
	SchemePath = "path"
	// SchemeHostPort is a bare host:port (a KV connection).
	SchemeHostPort = "host:port"
	// SchemeKeywords is libpq's keyword/value form (host=… user=…).
	SchemeKeywords = "keywords"
	// SchemeServiceBus is an Azure Service Bus connection string.
	SchemeServiceBus = "servicebus"
	// SchemeDynamic is an egress REST client with no fixed base URL
	// (dynamic?…).
	SchemeDynamic = "dynamic"
)

type kind struct {
	schemes []string
	// from: kinds whose providers this kind also takes for a scheme it has
	// no provider of its own for.
	from []string
}

var kinds = map[string]kind{
	KindSQL:         {schemes: []string{"postgres", "postgresql", SchemeKeywords}},
	KindKV:          {schemes: []string{"redis", "rediss"}},
	KindKVConn:      {schemes: []string{"redis", "rediss", SchemeHostPort}, from: []string{KindKV}},
	KindObjectStore: {schemes: []string{SchemePath, "file", "s3", "azblob"}},
	KindBus:         {schemes: []string{"nats", "tls", SchemeServiceBus, "redis", "rediss"}, from: []string{KindKV}},
	KindMail:        {schemes: []string{"smtp", "smtps", "postmark", "sendgrid", "mailgun", "resend", "brevo", "ses"}},
	KindHTTPClient:  {schemes: []string{"https", "http", SchemeDynamic}},
	KindEgress:      {schemes: []string{"smtp", "smtps", "postmark", "sendgrid", "mailgun", "resend", "brevo", "ses", "https", "http", SchemeDynamic}, from: []string{KindMail, KindHTTPClient}},
	KindLoad:        {schemes: []string{"nats", "tls", "cloudwatch", "gcm", "azmon"}},
	KindSentry:      {schemes: []string{"https", "http"}},
}

// Kinds are the DSN kinds a declaration may name.
func Kinds() []string {
	out := make([]string, 0, len(kinds))
	for k := range kinds {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// KindSchemes are the schemes kind k takes (nil for no such kind).
func KindSchemes(k string) []string { return slices.Clone(kinds[k].schemes) }

// legacyKinds: a marker written before kinds named only schemes; these sets
// are the ones codegen wrote, each one kind's.
var legacyKinds = map[string]string{
	"postgres,postgresql": KindSQL,
	"redis,rediss":        KindKV,
	"file,s3,azblob":      KindObjectStore,
	"nats,tls":            KindBus,
}

// kindOf is the kind s declares: its own, or the one its schemes name.
func (s Spec) kindOf() string {
	if s.Kind != "" {
		return s.Kind
	}
	return legacyKinds[strings.Join(s.Schemes, ",")]
}

var providers = struct {
	sync.RWMutex
	m map[string]map[string]func(string) error
}{m: map[string]map[string]func(string) error{}}

// RegisterDSN makes check the provider of scheme within kind k: the parser
// of the package that reads such a value, run with no network and no side
// effect. Its error must not quote the value (it may carry a credential).
// The package registers it from init, so a binary checks what it links;
// lib/configtype/providers links every one (w17ctl, the console).
func RegisterDSN(k, scheme string, check func(string) error) {
	if _, ok := kinds[k]; !ok || !slices.Contains(kinds[k].schemes, scheme) {
		panic(fmt.Sprintf("configtype: %s is no scheme of kind %s", scheme, k))
	}
	providers.Lock()
	defer providers.Unlock()
	if providers.m[k] == nil {
		providers.m[k] = map[string]func(string) error{}
	}
	providers.m[k][scheme] = check
}

func provider(k, scheme string) func(string) error {
	providers.RLock()
	defer providers.RUnlock()
	if p := providers.m[k][scheme]; p != nil {
		return p
	}
	for _, f := range kinds[k].from {
		if p := providers.m[f][scheme]; p != nil {
			return p
		}
	}
	return nil
}

var reScheme = regexp.MustCompile(`^([A-Za-z][A-Za-z0-9+.-]*)://`)

// schemeOf is the scheme of v within kind k: a URL's scheme, or the name of
// the form that is no URL (an absolute path, host:port, keyword/value, a
// Service Bus connection string, dynamic?…). "" when v is none of k's.
func schemeOf(k, v string) string {
	if m := reScheme.FindStringSubmatch(v); m != nil {
		return strings.ToLower(m[1])
	}
	has := func(s string) bool { return slices.Contains(kinds[k].schemes, s) }
	switch {
	case has(SchemePath) && strings.HasPrefix(v, "/"):
		return SchemePath
	case has(SchemeServiceBus) && strings.HasPrefix(strings.ToLower(v), "endpoint=sb://"):
		return SchemeServiceBus
	case has(SchemeDynamic) && (v == "dynamic" || strings.HasPrefix(v, "dynamic?")):
		return SchemeDynamic
	case has(SchemeKeywords) && strings.Contains(v, "="):
		return SchemeKeywords
	case has(SchemeHostPort):
		if _, _, err := net.SplitHostPort(v); err == nil {
			return SchemeHostPort
		}
	}
	return ""
}

// dsn holds v to s's kind and that kind's provider of v's scheme.
func (s Spec) dsn(v string) error {
	k := s.kindOf()
	if k == "" {
		// A marker naming schemes no kind has: the scheme alone is checked.
		m := reScheme.FindStringSubmatch(v)
		if m == nil || !slices.Contains(s.Schemes, strings.ToLower(m[1])) {
			return fmt.Errorf("not a DSN of scheme %s", strings.Join(s.Schemes, ":// or ")+"://")
		}
		return nil
	}
	scheme := schemeOf(k, v)
	if scheme == "" || !slices.Contains(kinds[k].schemes, scheme) {
		return fmt.Errorf("not a %s DSN (%s)", k, describe(k))
	}
	if len(s.Schemes) > 0 && s.Kind != "" && !slices.Contains(s.Schemes, scheme) {
		return fmt.Errorf("scheme %s is not one this value takes (%s)", scheme, strings.Join(s.Schemes, ", "))
	}
	check := builtin(k, scheme)
	if check == nil {
		check = provider(k, scheme)
	}
	if check == nil {
		// Not linked into this binary: the kind and the scheme are all that
		// is known here.
		return nil
	}
	if err := check(v); err != nil {
		return errors.New(scrub(err.Error(), v))
	}
	return nil
}

func describe(k string) string {
	var out []string
	for _, sc := range kinds[k].schemes {
		switch sc {
		case SchemePath:
			out = append(out, "an absolute path")
		case SchemeHostPort:
			out = append(out, "host:port")
		case SchemeKeywords:
			out = append(out, "host=… user=…")
		case SchemeServiceBus:
			out = append(out, "Endpoint=sb://…")
		case SchemeDynamic:
			out = append(out, "dynamic?…")
		default:
			out = append(out, sc+"://")
		}
	}
	return strings.Join(out, ", ")
}

// builtin: the providers this package holds itself, for the readers whose
// rules need nothing but the standard library and lib/pgdsn.
func builtin(k, scheme string) func(string) error {
	switch {
	case k == KindSQL:
		return checkSQL
	case k == KindObjectStore && (scheme == SchemePath || scheme == "file"):
		return checkFileStore
	case (k == KindBus || k == KindLoad) && (scheme == "nats" || scheme == "tls"):
		return checkNATS
	case k == KindBus && scheme == SchemeServiceBus:
		return checkServiceBus
	case k == KindKVConn && scheme == SchemeHostPort:
		return func(v string) error {
			if p := provider(KindKV, "redis"); p != nil {
				return p("redis://" + v)
			}
			return nil
		}
	case k == KindKVConn:
		return func(v string) error {
			if p := provider(KindKV, scheme); p != nil {
				if err := p(v); err != nil {
					return err
				}
			}
			if u, err := url.Parse(v); err == nil && u.Query().Get("cluster") == "true" {
				return errors.New("a domain's Redis connection is never a cluster (cluster=true)")
			}
			return nil
		}
	case k == KindSentry:
		return checkSentry
	}
	return nil
}

// checkSQL: pgx's reading (lib/pgdsn), the URI form and the keyword one.
func checkSQL(v string) error {
	if _, err := pgdsn.Parse(v); err != nil {
		return fmt.Errorf("not a PostgreSQL connection string: %w", err)
	}
	return nil
}

// checkFileStore: kvfs/store's local forms — an absolute path, or file:///
// with three slashes and a path.
func checkFileStore(v string) error {
	if strings.HasPrefix(v, "/") {
		return nil
	}
	u, err := url.Parse(v)
	if err != nil || u.Host != "" || u.Path == "" || !strings.HasPrefix(u.Path, "/") {
		return errors.New("not a file URL — write file:///<absolute path> (three slashes)")
	}
	return nil
}

// checkNATS: nats.go's server list — comma-separated, each nats:// or tls://
// with a host.
func checkNATS(v string) error {
	for _, one := range strings.Split(v, ",") {
		one = strings.TrimSpace(one)
		u, err := url.Parse(one)
		if err != nil {
			return errors.New("a server does not parse as a URL — a / @ : ? or # in a token must be percent-encoded")
		}
		if s := strings.ToLower(u.Scheme); s != "nats" && s != "tls" {
			return errors.New("each server is nats:// or tls://")
		}
		if u.Hostname() == "" {
			return errors.New("a server names no host (nats://<token>@<host>:4222)")
		}
	}
	return nil
}

// checkServiceBus: an Azure Service Bus connection string — the emulator's,
// or an endpoint with a shared access key name and key.
func checkServiceBus(v string) error {
	fields := map[string]string{}
	for _, part := range strings.Split(v, ";") {
		k, val, ok := strings.Cut(strings.TrimSpace(part), "=")
		if ok {
			fields[strings.ToLower(k)] = val
		}
	}
	if strings.EqualFold(fields["usedevelopmentemulator"], "true") {
		return nil
	}
	if fields["sharedaccesskeyname"] == "" || fields["sharedaccesskey"] == "" {
		return errors.New("a Service Bus connection string carries SharedAccessKeyName and SharedAccessKey (or UseDevelopmentEmulator=true)")
	}
	return nil
}

// checkSentry: the Sentry client's DSN — its public key as the user, a host,
// the project id as the path.
func checkSentry(v string) error {
	u, err := url.Parse(v)
	if err != nil {
		return errors.New("not a URL")
	}
	if u.User == nil || u.User.Username() == "" {
		return errors.New("carries no public key (https://<key>@<host>/<project>)")
	}
	if u.Hostname() == "" {
		return errors.New("names no host")
	}
	if strings.Trim(u.Path, "/") == "" {
		return errors.New("names no project id (the path)")
	}
	return nil
}

// scrub takes the value, and each part of it a parser might quote (the
// userinfo, a query value), out of a provider's message: a provider must not
// quote them, and this keeps a lapse out of a log.
func scrub(msg, v string) string {
	parts := []string{v}
	if u, err := url.Parse(v); err == nil {
		if u.User != nil {
			parts = append(parts, u.User.Username())
			if p, ok := u.User.Password(); ok {
				parts = append(parts, p)
			}
		}
		for _, vals := range u.Query() {
			parts = append(parts, vals...)
		}
	}
	for _, part := range strings.Split(v, ";") {
		if _, val, ok := strings.Cut(part, "="); ok {
			parts = append(parts, val)
		}
	}
	sort.Slice(parts, func(i, j int) bool { return len(parts[i]) > len(parts[j]) })
	for _, p := range parts {
		if len(p) > 3 {
			msg = strings.ReplaceAll(msg, p, "…")
		}
	}
	return msg
}
