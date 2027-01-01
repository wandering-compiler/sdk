package eventbus

import (
	"context"
	"errors"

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

func probeNATS(_ context.Context, r configtype.ProbeRequest) (configtype.ProbeResult, error) {
	// The client's own time limit for each server, as the service has it: one
	// that does not answer leaves time for the next of the list.
	nc, err := natsgo.Connect(r.DSN, natsgo.Name("w17-check-config"), natsgo.NoReconnect())
	if err != nil {
		if brokerUnreachable(err) {
			err = configtype.Transient(err)
		} else if errors.Is(err, natsgo.ErrAuthorization) || errors.Is(err, natsgo.ErrAuthExpired) || errors.Is(err, natsgo.ErrAuthRevoked) {
			err = configtype.Refused(err)
		}
		return configtype.ProbeResult{}, err
	}
	nc.Close()
	return configtype.ProbeResult{Note: "connected"}, nil
}
