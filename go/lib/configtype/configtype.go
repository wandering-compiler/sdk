// Package configtype gives a configuration value a semantic type — a port, a
// URL of given schemes, a DSN, a duration in seconds, one of a few choices —
// so a contract says what a value requires and a misconfiguration is caught
// before it runs: by `w17ctl secrets list --check` and `secrets fetch` before
// a deploy, and by the binary at boot.
//
// A type travels in the rendered `.env.example` (and `.secrets.example`) as a
// marker on the line before the variable:
//
//	# type APP_AUTH_SESSION_TOKEN_TTL_SECONDS int unit=seconds min=0
//	APP_AUTH_SESSION_TOKEN_TTL_SECONDS=2592000
//
// Marker reads it back; Check holds a value to it. An empty value always
// passes: whether a value is required is the declaration's other half, said
// and checked where it is today.
package configtype

import (
	"errors"
	"fmt"
	"net"
	"net/mail"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// The types.
const (
	String       = "string"
	Int          = "int"
	Bool         = "bool"
	Duration     = "duration" // a Go duration string: 90s, 5m, 1h30m
	Enum         = "enum"
	URL          = "url"
	Host         = "host"      // a DNS name or an IP address, nothing else
	HostPort     = "host_port" // host:port; the host may be empty (:8080)
	Port         = "port"
	DSN          = "dsn" // a connection string of the declared kind (dsn.go)
	Email        = "email"
	FilePath     = "file_path"
	AgeRecipient = "age_recipient" // an age public key, age1…
	Currency     = "currency"      // an ISO 4217 code
)

// Types are the type names a declaration may use.
var Types = []string{String, Int, Bool, Duration, Enum, URL, Host, HostPort, Port, DSN, Email, FilePath, AgeRecipient, Currency}

// Units an int may be a duration in.
var Units = []string{"seconds", "minutes", "hours", "days"}

// Spec is a value's type with its parameters.
type Spec struct {
	Type string
	// List: the value is a comma- or space-separated list, each item of Type.
	List bool
	// Choices are an enum's values.
	Choices []string
	// Min and Max bound an int (and a port).
	Min, Max *int64
	// Unit says an int is a duration in that unit (Units).
	Unit string
	// Schemes are the schemes a url or a dsn accepts; a url without any
	// accepts http and https. A dsn with a Kind takes the kind's schemes, or
	// those of them listed here.
	Schemes []string
	// Kind is a dsn's kind (KindSQL, KindMail, …): the schemes it takes and
	// the provider that checks each (dsn.go).
	Kind string
	// Placeholders are the `{name}`s a url may carry, filled at run time.
	Placeholders []string
	// Service names the internal service a host_port reaches (an
	// `<domain>-storage`, a business tier, …): codegen writes the address it
	// wires, and the checks of an environment say when the host is not that
	// service of the stack.
	Service string
}

// Validate reports a Spec that makes no sense.
func (s Spec) Validate() error {
	if !slices.Contains(Types, s.Type) {
		return fmt.Errorf("unknown type %q (one of %s)", s.Type, strings.Join(Types, ", "))
	}
	if (len(s.Choices) > 0) != (s.Type == Enum) {
		return errors.New("choices go with type enum, and an enum needs them")
	}
	if (s.Min != nil || s.Max != nil) && s.Type != Int && s.Type != Port {
		return fmt.Errorf("min and max bound an int or a port, not a %s", s.Type)
	}
	if s.Min != nil && s.Max != nil && *s.Min > *s.Max {
		return fmt.Errorf("min %d is above max %d", *s.Min, *s.Max)
	}
	if s.Unit != "" && (s.Type != Int || !slices.Contains(Units, s.Unit)) {
		return fmt.Errorf("unit %q: an int's unit is one of %s", s.Unit, strings.Join(Units, ", "))
	}
	if len(s.Schemes) > 0 && s.Type != URL && s.Type != DSN {
		return fmt.Errorf("schemes go with a url or a dsn, not a %s", s.Type)
	}
	if s.Kind != "" {
		if s.Type != DSN {
			return fmt.Errorf("kind goes with a dsn, not a %s", s.Type)
		}
		if _, ok := kinds[s.Kind]; !ok {
			return fmt.Errorf("unknown dsn kind %q (one of %s)", s.Kind, strings.Join(Kinds(), ", "))
		}
		for _, sc := range s.Schemes {
			if !slices.Contains(kinds[s.Kind].schemes, sc) {
				return fmt.Errorf("scheme %s is not one of kind %s", sc, s.Kind)
			}
		}
	}
	if s.Type == DSN && s.Kind == "" && len(s.Schemes) == 0 {
		return errors.New("a dsn names its kind (kind=…)")
	}
	if len(s.Placeholders) > 0 && s.Type != URL {
		return fmt.Errorf("placeholders go with a url, not a %s", s.Type)
	}
	if s.Service != "" && (s.Type != HostPort || s.List || !reService.MatchString(s.Service)) {
		return fmt.Errorf("service %q: a service is named on one host_port, in lowercase letters, digits and -", s.Service)
	}
	for _, w := range [][]string{s.Choices, s.Schemes, s.Placeholders} {
		for _, v := range w {
			if v == "" || strings.ContainsAny(v, ", =\t\n") {
				return fmt.Errorf("%q: a choice, scheme or placeholder has no comma, space or =", v)
			}
		}
	}
	return nil
}

// Check holds value to s. An empty value passes.
func (s Spec) Check(value string) error {
	if value == "" {
		return nil
	}
	if !s.List {
		return s.one(value)
	}
	for _, v := range strings.FieldsFunc(value, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' }) {
		if err := s.one(v); err != nil {
			return fmt.Errorf("an item: %w", err)
		}
	}
	return nil
}

var (
	reHost     = regexp.MustCompile(`^([A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)(\.[A-Za-z0-9]([A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*\.?$`)
	reCurrency = regexp.MustCompile(`^[A-Za-z]{3}$`)
	reAge      = regexp.MustCompile(`^age1[02-9ac-hj-np-z]{58}$`)
	rePlace    = regexp.MustCompile(`\{([A-Za-z_][A-Za-z0-9_]*)\}`)
)

func (s Spec) one(v string) error {
	switch s.Type {
	case String, FilePath:
		if strings.ContainsRune(v, 0) {
			return errors.New("contains a NUL byte")
		}
	case Int, Port:
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return errors.New("not a whole number")
		}
		lo, hi := s.Min, s.Max
		if s.Type == Port {
			lo, hi = orBound(lo, 1), orBound(hi, 65535)
		}
		if lo != nil && n < *lo {
			return fmt.Errorf("is below %d", *lo)
		}
		if hi != nil && n > *hi {
			return fmt.Errorf("is above %d", *hi)
		}
	case Bool:
		if v != "true" && v != "false" && v != "1" && v != "0" {
			return errors.New("not true, false, 1 or 0")
		}
	case Duration:
		if _, err := time.ParseDuration(v); err != nil {
			return errors.New("not a duration (90s, 5m, 1h30m)")
		}
	case Enum:
		if !slices.Contains(s.Choices, v) {
			return fmt.Errorf("not one of %s", strings.Join(s.Choices, ", "))
		}
	case URL:
		return s.url(v)
	case DSN:
		return s.dsn(v)
	case Host:
		if net.ParseIP(v) == nil && !reHost.MatchString(v) {
			return errors.New("not a host name or an IP address")
		}
	case HostPort:
		h, p, err := net.SplitHostPort(v)
		if err != nil {
			return errors.New("not host:port")
		}
		if h != "" && net.ParseIP(h) == nil && !reHost.MatchString(h) {
			return errors.New("the host is not a host name or an IP address")
		}
		if n, err := strconv.Atoi(p); err != nil || n < 0 || n > 65535 {
			return errors.New("the port is not a port")
		}
	case Email:
		a, err := mail.ParseAddress(v)
		if err != nil || a.Address != v {
			return errors.New("not an e-mail address")
		}
	case AgeRecipient:
		if !reAge.MatchString(v) {
			return errors.New("not an age public key (age1…)")
		}
	case Currency:
		if !reCurrency.MatchString(v) {
			return errors.New("not an ISO 4217 currency code")
		}
	default:
		return fmt.Errorf("unknown type %q", s.Type)
	}
	return nil
}

func orBound(b *int64, def int64) *int64 {
	if b != nil {
		return b
	}
	return &def
}

func (s Spec) url(v string) error {
	filled := rePlace.ReplaceAllStringFunc(v, func(m string) string {
		name := m[1 : len(m)-1]
		if slices.Contains(s.Placeholders, name) {
			return "x"
		}
		return m
	})
	if strings.ContainsAny(filled, "{}") {
		if len(s.Placeholders) == 0 {
			return errors.New("has a {placeholder}, and this value takes none")
		}
		return fmt.Errorf("has a {placeholder} other than %s", "{"+strings.Join(s.Placeholders, "}, {")+"}")
	}
	schemes := s.Schemes
	if len(schemes) == 0 {
		schemes = []string{"http", "https"}
	}
	u, err := url.Parse(filled)
	if err != nil || u.Scheme == "" {
		return errors.New("not a URL")
	}
	if !slices.Contains(schemes, strings.ToLower(u.Scheme)) {
		return fmt.Errorf("scheme %s:// is not %s", u.Scheme, strings.Join(schemes, ":// or ")+"://")
	}
	if u.Host == "" {
		return errors.New("names no host")
	}
	return nil
}

// Marker is the line a rendered env file carries before variable envVar:
// `# type <envVar> <type> [list] [k=v …]`.
func (s Spec) Marker(envVar string) string {
	f := []string{"#", "type", envVar, s.Type}
	if s.List {
		f = append(f, "list")
	}
	if len(s.Choices) > 0 {
		f = append(f, "choices="+strings.Join(s.Choices, ","))
	}
	if s.Min != nil {
		f = append(f, "min="+strconv.FormatInt(*s.Min, 10))
	}
	if s.Max != nil {
		f = append(f, "max="+strconv.FormatInt(*s.Max, 10))
	}
	if s.Unit != "" {
		f = append(f, "unit="+s.Unit)
	}
	if s.Kind != "" {
		f = append(f, "kind="+s.Kind)
	}
	if len(s.Schemes) > 0 {
		f = append(f, "schemes="+strings.Join(s.Schemes, ","))
	}
	if len(s.Placeholders) > 0 {
		f = append(f, "placeholders="+strings.Join(s.Placeholders, ","))
	}
	if s.Service != "" {
		f = append(f, "service="+s.Service)
	}
	return strings.Join(f, " ")
}

// ParseMarker reads a marker line. ok is false for a line that is no marker
// (prose that happens to start with "type" included: a marker's third word is
// a variable name and its fourth a type); err is a marker that does not read.
func ParseMarker(line string) (envVar string, s Spec, ok bool, err error) {
	t := strings.TrimSpace(line)
	if !strings.HasPrefix(t, "#") {
		return "", Spec{}, false, nil
	}
	f := strings.Fields(strings.TrimPrefix(t, "#"))
	if len(f) < 3 || f[0] != "type" || !reEnvVar.MatchString(f[1]) || !slices.Contains(Types, f[2]) {
		return "", Spec{}, false, nil
	}
	s = Spec{Type: f[2]}
	for _, w := range f[3:] {
		if w == "list" {
			s.List = true
			continue
		}
		k, v, found := strings.Cut(w, "=")
		if !found || v == "" {
			return "", Spec{}, false, fmt.Errorf("type marker for %s: %q is not list or key=value", f[1], w)
		}
		switch k {
		case "choices":
			s.Choices = strings.Split(v, ",")
		case "schemes":
			s.Schemes = strings.Split(v, ",")
		case "kind":
			s.Kind = v
		case "placeholders":
			s.Placeholders = strings.Split(v, ",")
		case "unit":
			s.Unit = v
		case "service":
			s.Service = v
		case "min", "max":
			n, perr := strconv.ParseInt(v, 10, 64)
			if perr != nil {
				return "", Spec{}, false, fmt.Errorf("type marker for %s: %s=%q is not a whole number", f[1], k, v)
			}
			if k == "min" {
				s.Min = &n
			} else {
				s.Max = &n
			}
		default:
			return "", Spec{}, false, fmt.Errorf("type marker for %s: unknown parameter %q", f[1], k)
		}
	}
	if err := s.Validate(); err != nil {
		return "", Spec{}, false, fmt.Errorf("type marker for %s: %w", f[1], err)
	}
	return f[1], s, true, nil
}

var (
	reEnvVar  = regexp.MustCompile(`^[A-Z_][A-Z0-9_]*$`)
	reService = regexp.MustCompile(`^[a-z0-9]([a-z0-9-]*[a-z0-9])?$`)
)

// HostOf is a host_port value's host ("" for none, or when the value is not
// host:port): what a check compares with Service.
func HostOf(value string) string {
	h, _, err := net.SplitHostPort(value)
	if err != nil {
		return ""
	}
	return h
}

// Markers reads every marker of a rendered env file: variable → its type.
func Markers(body []byte) (map[string]Spec, error) {
	out := map[string]Spec{}
	for i, line := range strings.Split(string(body), "\n") {
		v, s, ok, err := ParseMarker(line)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", i+1, err)
		}
		if !ok {
			continue
		}
		if _, dup := out[v]; dup {
			return nil, fmt.Errorf("line %d: a second type marker for %s", i+1, v)
		}
		out[v] = s
	}
	return out, nil
}

// CheckEnv holds each variable a marker names to its type, reading it with
// getenv: what a generated binary runs at boot, with the markers its env file
// carries, so a value that would be refused before a deploy is refused there
// too. Every wrong value is named, not just the first.
func CheckEnv(getenv func(string) string, markers ...string) error {
	var errs []error
	for _, m := range markers {
		v, s, ok, err := ParseMarker(m)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !ok {
			errs = append(errs, fmt.Errorf("%q is no type marker", m))
			continue
		}
		if err := s.Check(getenv(v)); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", v, err))
		}
	}
	return errors.Join(errs...)
}
