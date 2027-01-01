package configtype

// A probe asks the server a DSN names whether it takes the connection:
// connected with the value as the service reads it, read-only, nothing
// created. `<binary> check-config` (service/configcheck) runs them before a
// deploy changes anything. Like the providers (RegisterDSN), a probe is
// registered by the package that opens such a value, so a binary probes what
// it links and links nothing for it.

import (
	"context"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"

	"github.com/wandering-compiler/sdk/go/lib/pgdsn"
)

// ProbeRequest is one value to probe.
type ProbeRequest struct {
	DSN string
	// Writer: the service writes the object store, so at boot it asks for
	// the bucket itself and does not start when it may not.
	Writer bool
}

// ProbeResult is what a server that took the connection said.
type ProbeResult struct {
	// Note is one short line for the report; "" for none.
	Note string
	// Warning is what the probe could not settle, or what works and should
	// not stay so; "" for none.
	Warning string
	// MaxConns is how many connections the server gives ordinary roles; 0
	// when the kind has no such limit.
	MaxConns int
}

// Probe connects as the service would. Its error may quote the value: the
// caller (RunProbe) cuts the credentials out.
type Probe func(ctx context.Context, r ProbeRequest) (ProbeResult, error)

var probes = struct {
	sync.RWMutex
	m map[string]Probe
}{m: map[string]Probe{}}

// RegisterProbe makes p the probe of scheme within kind k.
func RegisterProbe(k, scheme string, p Probe) {
	probes.Lock()
	defer probes.Unlock()
	probes.m[k+" "+scheme] = p
}

func probeOf(k, scheme string) Probe {
	probes.RLock()
	defer probes.RUnlock()
	for _, one := range append([]string{k}, kinds[k].from...) {
		if p := probes.m[one+" "+scheme]; p != nil {
			return p
		}
	}
	return nil
}

// transient marks an error another attempt may not meet.
type transient struct{ err error }

func (t transient) Error() string { return t.err.Error() }
func (t transient) Unwrap() error { return t.err }

// Transient marks err as one a later attempt may not meet (a server starting
// up, a 5xx). A network error and a timeout need no mark.
func Transient(err error) error { return transient{err} }

// IsTransient reports whether another attempt may succeed: the server did not
// answer, or said so. A refusal (a wrong password, no such database) is not.
func IsTransient(err error) bool {
	var t transient
	var ne net.Error
	return errors.As(err, &t) || errors.As(err, &ne) || errors.Is(err, context.DeadlineExceeded)
}

// refused marks an error as the server's answer to the value itself.
type refused struct{ err error }

func (r refused) Error() string { return r.err.Error() }
func (r refused) Unwrap() error { return r.err }

// Refused marks err as the server's answer to what the DSN says (a wrong
// password, a revoked key, no such database): the connection was made, so
// nothing outside the value — a CA file, a route — would change it.
func Refused(err error) error { return refused{err} }

// IsRefused reports an error marked by [Refused].
func IsRefused(err error) bool {
	var r refused
	return errors.As(err, &r)
}

// RunProbe probes r.DSN as a value of type s. ok is false when there is
// nothing to ask: no DSN, a store on this host, or a kind this binary has no
// probe of. The error carries no credential of the value, and answers
// IsTransient and IsRefused. It returns when ctx ends, whatever the probe does.
func RunProbe(ctx context.Context, s Spec, r ProbeRequest) (res ProbeResult, ok bool, err error) {
	if s.Type != DSN || s.List || r.DSN == "" {
		return ProbeResult{}, false, nil
	}
	k := s.kindOf()
	scheme := schemeOf(k, r.DSN)
	p := probeOf(k, scheme)
	given := r.DSN
	if p == nil && k == KindKVConn && scheme == SchemeHostPort {
		p, r.DSN = probeOf(KindKV, "redis"), "redis://"+r.DSN
	}
	if p == nil {
		return ProbeResult{}, false, nil
	}
	type answer struct {
		res ProbeResult
		err error
	}
	ch := make(chan answer, 1)
	go func() {
		res, err := p(ctx, r)
		ch <- answer{res, err}
	}()
	var a answer
	select {
	case a = <-ch:
	case <-ctx.Done():
		a.err = Transient(errors.New("no answer in time"))
	}
	if a.err != nil {
		clean := errors.New(scrubDSN(a.err.Error(), given))
		if IsTransient(a.err) {
			clean = Transient(clean)
		}
		if IsRefused(a.err) {
			clean = Refused(clean)
		}
		return ProbeResult{}, true, clean
	}
	return a.res, true, nil
}

// scrubDSN is scrub, plus the credentials in the forms scrub does not see:
// still percent-encoded, and libpq's keyword/value password.
func scrubDSN(msg, v string) string {
	var secrets []string
	if _, rest, ok := strings.Cut(v, "://"); ok {
		if info, _, ok := cutLast(authority(rest), "@"); ok {
			user, pass, _ := strings.Cut(info, ":")
			secrets = append(secrets, info, pass)
			if pass == "" {
				secrets = append(secrets, user) // a NATS token
			}
		}
	}
	if set, err := pgdsn.Parse(v); err == nil {
		secrets = append(secrets, set["password"])
	}
	for _, s := range secrets {
		if s != "" {
			msg = strings.ReplaceAll(msg, s, "…")
		}
	}
	return scrub(msg, v)
}

func authority(rest string) string {
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		return rest[:i]
	}
	return rest
}

func cutLast(s, sep string) (before, after string, ok bool) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return "", s, false
	}
	return s[:i], s[i+len(sep):], true
}

// Servers are the host[:port] addresses a DSN of type s connects to, for a
// report: never a credential. None for a value that names no server (a path,
// a bucket at its provider's own address).
func (s Spec) Servers(v string) []string {
	if s.Type != DSN || v == "" {
		return nil
	}
	k := s.kindOf()
	switch {
	case k == KindSQL:
		set, err := pgdsn.Parse(v)
		if err != nil {
			return nil
		}
		hosts, ports := strings.Split(set["host"], ","), strings.Split(set["port"], ",")
		var out []string
		for i, h := range hosts {
			if h == "" || strings.HasPrefix(h, "/") {
				continue
			}
			port := ports[0]
			if i < len(ports) {
				port = ports[i]
			}
			if port == "" {
				port = "5432"
			}
			out = append(out, net.JoinHostPort(h, port))
		}
		return out
	case schemeOf(k, v) == SchemeHostPort:
		return []string{v}
	}
	var out []string
	for _, one := range strings.Split(v, ",") {
		u, err := url.Parse(strings.TrimSpace(one))
		if err != nil {
			return nil
		}
		if k == KindObjectStore {
			e, err := url.Parse(u.Query().Get("endpoint"))
			if err != nil || e.Host == "" {
				return nil
			}
			return []string{e.Host}
		}
		if u.Host != "" {
			out = append(out, u.Host)
		}
	}
	return out
}
