package azblob

import (
	"context"
	"errors"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/bloberror"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
)

// An azblob:// store is probed by the read its writer asks at boot
// (EnsureContainer), with nothing created.
func init() {
	configtype.RegisterProbe(configtype.KindObjectStore, "azblob", probe)
}

func probe(ctx context.Context, r configtype.ProbeRequest) (configtype.ProbeResult, error) {
	d, err := New(ctx, r.DSN)
	if err != nil {
		return configtype.ProbeResult{}, err
	}
	_, err = d.cli.NewBlobClient(ensureProbe).GetProperties(ctx, nil)
	switch {
	case err == nil || bloberror.HasCode(err, bloberror.BlobNotFound):
		return configtype.ProbeResult{Note: "container " + d.container + " answers"}, nil
	case bloberror.HasCode(err, bloberror.ContainerNotFound):
		return configtype.ProbeResult{Warning: "container " + d.container + " does not exist: the service that writes it creates it when it starts, if the credential may"}, nil
	}
	clean := d.clean(err)
	var resp *azcore.ResponseError
	if errors.As(err, &resp) {
		if resp.StatusCode >= 500 || resp.StatusCode == 429 {
			return configtype.ProbeResult{}, configtype.Transient(clean)
		}
		// About the value only when the DSN carries the credential: a managed
		// identity's may be another's.
		if cfg, perr := ParseDSN(r.DSN); perr == nil && (cfg.AccountKey != "" || cfg.SAS != "") {
			clean = configtype.Refused(clean)
		}
	}
	return configtype.ProbeResult{}, clean
}
