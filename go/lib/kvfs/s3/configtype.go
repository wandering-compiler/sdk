package s3

import "github.com/wandering-compiler/sdk/go/lib/configtype"

// An object store's s3:// DSN is checked by ParseDSN, the reading New opens
// it with.
func init() {
	configtype.RegisterDSN(configtype.KindObjectStore, "s3", func(v string) error {
		_, err := ParseDSN(v)
		return err
	})
}
