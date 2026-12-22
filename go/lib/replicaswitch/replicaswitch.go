// Package replicaswitch is the dependency switch of a w17 pentest's local
// replica: the hook through which W17-ABUSE-04 takes a guard's in-process
// dependency down — the geo database the gateway loaded, the rate limiter's
// buckets — to see whether the guard then fails open.
//
// A captcha verifier is an outside service: the replica points the gateway
// at a stand-in and stops that. The geo database and the limiter's state
// live inside the gateway, so the replica cannot stop them from outside; the
// guard asks this package instead, and this package asks the replica's
// stand-ins.
//
// It is switched on by one variable, [EnvVar], which only the replica's
// generated environment sets: no renderer of a deployment writes it (the
// platform's tests hold every renderer to that), and without it every call
// here answers "up" without any I/O. Its security argument: whoever sets a
// process's environment can already turn both guards off outright
// (<PREFIX>_GEOIP_SOURCE=off, a rate of 0); what this hook can do is less
// than that — it can put a guard only in the state its own outage would
// (a geo database that is unavailable, decided by the policy's declared
// refuse_unavailable; a limiter whose buckets were lost), never admit a
// call the guard's outage path would refuse. A switch that cannot be read
// leaves the guard as it is (up).
package replicaswitch

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

// EnvVar names the replica's switch endpoint, e.g.
// http://w17-standins:8084/deps: GET <url>/<dependency> answers "down" or
// "up".
const EnvVar = "W17_REPLICA_SWITCHES"

// The dependencies a guard asks about.
const (
	Geo       = "geo"
	RateLimit = "ratelimit"
)

var state struct {
	once   sync.Once
	base   string
	client *http.Client
	warned sync.Once
}

func load() {
	state.once.Do(func() {
		raw := strings.TrimSpace(os.Getenv(EnvVar))
		if raw == "" {
			return
		}
		base, err := parse(raw)
		if err != nil {
			slog.Error("replicaswitch: "+EnvVar+" is refused; the dependency switch stays off", "err", err)
			return
		}
		state.base = base
		state.client = &http.Client{Timeout: 2 * time.Second, Transport: &http.Transport{Proxy: nil}}
		slog.Warn("replicaswitch: the pentest replica's dependency switch is ON (" + EnvVar + "): the geo database and the rate limiter's state follow the replica's stand-ins — a deployment never sets this")
	})
}

// parse accepts only the shape the replica renders: plain http to a
// single-label host (a service of the replica's own compose network), with
// no credentials, query or fragment.
func parse(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	switch {
	case u.Scheme != "http":
		return "", fmt.Errorf("%q: want http://<service>:<port>/<path>", raw)
	case u.User != nil || u.RawQuery != "" || u.Fragment != "":
		return "", fmt.Errorf("%q: no credentials, query or fragment", raw)
	case u.Hostname() == "" || strings.Contains(u.Hostname(), ".") || strings.Contains(u.Hostname(), ":"):
		return "", fmt.Errorf("%q: the host must be a service name of the replica's network (one label, no address)", raw)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// Reload reads [EnvVar] again: for the tests of the guards that ask, which
// set it after the process first looked. The variable still decides.
func Reload() {
	state.once = sync.Once{}
	state.base, state.client = "", nil
	load()
}

// Enabled reports whether the switch is on in this process.
func Enabled() bool {
	load()
	return state.base != ""
}

// Down reports whether the replica took dep down. Off (no [EnvVar]): false.
func Down(dep string) bool {
	if !Enabled() {
		return false
	}
	resp, err := state.client.Get(state.base + "/" + url.PathEscape(dep))
	if err != nil {
		state.warned.Do(func() { slog.Warn("replicaswitch: the switch cannot be read; guards stay up", "err", err) })
		return false
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 64))
	return resp.StatusCode == http.StatusOK && strings.TrimSpace(string(b)) == "down"
}
