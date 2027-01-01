package frontendserve

import "net/http"

// ContractHeader names the REST contract a gateway serves, on every answer of
// a gateway with a frontend: a digest of its routes and their messages. The
// generated web client carries the digest it was generated with, and a page
// that sees another one is older (or newer) than the API it calls, so it loads
// itself again. The digest says nothing the page's own code does not.
const ContractHeader = "W17-Contract"

// contractKey is ContractHeader as net/http stores it.
var contractKey = http.CanonicalHeaderKey(ContractHeader)

// Contract wraps next so that every response carries the contract's digest. An
// empty digest gives next back.
func Contract(next http.Handler, digest string) http.Handler {
	if digest == "" {
		return next
	}
	value := []string{digest}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header()[contractKey] = value[:1:1]
		next.ServeHTTP(w, r)
	})
}
