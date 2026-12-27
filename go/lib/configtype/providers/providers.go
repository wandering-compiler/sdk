// Package providers links the provider of every DSN scheme configtype knows,
// so a program that checks any environment's values (w17ctl, the console)
// holds each DSN to its reader's parser. A service links only the providers
// of what it reads, through the packages that read it.
package providers

import (
	// Each registers its schemes from init.
	_ "github.com/wandering-compiler/sdk/go/internal/redisclient"
	_ "github.com/wandering-compiler/sdk/go/lib/egress"
	_ "github.com/wandering-compiler/sdk/go/lib/egress/mail"
	_ "github.com/wandering-compiler/sdk/go/lib/kvfs/azblob"
	_ "github.com/wandering-compiler/sdk/go/lib/kvfs/s3"
)
