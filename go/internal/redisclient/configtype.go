package redisclient

import "github.com/wandering-compiler/sdk/go/lib/configtype"

// A KV DSN is checked by Parse, the reading every Redis client of the SDK
// opens it with.
func init() {
	for _, scheme := range []string{"redis", "rediss"} {
		configtype.RegisterDSN(configtype.KindKV, scheme, func(v string) error {
			_, _, err := Parse(v)
			return err
		})
	}
}
