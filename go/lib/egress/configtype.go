package egress

import "github.com/wandering-compiler/sdk/go/lib/configtype"

// A REST client's DSN is checked by ParseDSN, the reading RegisterClientFromEnv
// opens it with.
func init() {
	for _, scheme := range []string{"https", "http", configtype.SchemeDynamic} {
		configtype.RegisterDSN(configtype.KindHTTPClient, scheme, func(v string) error {
			_, err := ParseDSN(v)
			return err
		})
	}
}
