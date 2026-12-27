package azblob

import "github.com/wandering-compiler/sdk/go/lib/configtype"

// An object store's azblob:// DSN is checked by ParseDSN, the reading New
// opens it with.
func init() {
	configtype.RegisterDSN(configtype.KindObjectStore, "azblob", func(v string) error {
		_, err := ParseDSN(v)
		return err
	})
}
