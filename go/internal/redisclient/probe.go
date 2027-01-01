package redisclient

import (
	"context"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
)

// A KV DSN is probed by a PING over the client every reader opens it with,
// which authenticates and selects the database.
func init() {
	for _, scheme := range []string{"redis", "rediss"} {
		configtype.RegisterProbe(configtype.KindKV, scheme, func(ctx context.Context, r configtype.ProbeRequest) (configtype.ProbeResult, error) {
			c, err := Open(r.DSN)
			if err != nil {
				return configtype.ProbeResult{}, err
			}
			defer func() { _ = c.Close() }()
			if err := c.Ping(ctx); err != nil {
				for _, auth := range []string{"WRONGPASS", "NOAUTH", "NOPERM"} {
					if strings.HasPrefix(err.Error(), auth) {
						err = configtype.Refused(err)
						break
					}
				}
				return configtype.ProbeResult{}, err
			}
			return configtype.ProbeResult{Note: "answers PING"}, nil
		})
	}
}
