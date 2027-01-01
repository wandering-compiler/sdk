package eventbus

import (
	"context"
	"time"

	natsgo "github.com/nats-io/nats.go"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
)

// A NATS broker is probed by connecting: that authenticates. No stream is
// read or made.
func init() {
	for _, scheme := range []string{"nats", "tls"} {
		configtype.RegisterProbe(configtype.KindBus, scheme, probeNATS)
	}
}

func probeNATS(ctx context.Context, r configtype.ProbeRequest) (configtype.ProbeResult, error) {
	opts := []natsgo.Option{natsgo.Name("w17-check-config"), natsgo.NoReconnect()}
	if d, ok := ctx.Deadline(); ok {
		opts = append(opts, natsgo.Timeout(time.Until(d)))
	}
	nc, err := natsgo.Connect(r.DSN, opts...)
	if err != nil {
		if brokerUnreachable(err) {
			err = configtype.Transient(err)
		}
		return configtype.ProbeResult{}, err
	}
	nc.Close()
	return configtype.ProbeResult{Note: "connected"}, nil
}
