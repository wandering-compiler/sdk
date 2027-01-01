package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
)

// An s3:// store is probed by the HEAD its writer asks at boot
// (EnsureBucket), with nothing created.
func init() {
	configtype.RegisterProbe(configtype.KindObjectStore, "s3", probe)
}

// probe marks the store's answer as about the value only when the DSN carries
// the key: one from the environment or the machine's role may be another's.
func probe(ctx context.Context, r configtype.ProbeRequest) (configtype.ProbeResult, error) {
	res, err := ask(ctx, r)
	if configtype.IsRefused(err) {
		if cfg, perr := ParseDSN(r.DSN); perr != nil || cfg.AccessKeyID == "" {
			err = errors.New(err.Error())
		}
	}
	return res, err
}

func ask(ctx context.Context, r configtype.ProbeRequest) (configtype.ProbeResult, error) {
	d, err := New(ctx, r.DSN)
	if err != nil {
		return configtype.ProbeResult{}, err
	}
	_, err = d.cli.HeadBucket(ctx, &awss3.HeadBucketInput{Bucket: aws.String(d.bucket)})
	switch {
	case err == nil:
		return configtype.ProbeResult{Note: "bucket " + d.bucket + " answers"}, nil
	case isNotFound(err, true) || isNoSuchBucket(err):
		// EnsureBucket creates it at the writer's boot.
		return configtype.ProbeResult{Warning: "bucket " + d.bucket + " does not exist: the service that writes it creates it when it starts, if the key may"}, nil
	case status(err) != http.StatusForbidden:
		return configtype.ProbeResult{}, d.probeError(err)
	}
	// A HEAD's 403 has no body, so a wrong key and a key that may not list
	// look the same. A GET names which.
	_, err = d.cli.ListObjectsV2(ctx, &awss3.ListObjectsV2Input{Bucket: aws.String(d.bucket), MaxKeys: aws.Int32(1)})
	var api smithy.APIError
	if err == nil || (errors.As(err, &api) && api.ErrorCode() == "AccessDenied") {
		if r.Writer {
			return configtype.ProbeResult{}, configtype.Refused(fmt.Errorf("the key may not HEAD bucket %s, which the service does when it starts (s3:ListBucket)", d.bucket))
		}
		return configtype.ProbeResult{Warning: "the key is accepted but may not list bucket " + d.bucket + ": whether it reads the objects is not known"}, nil
	}
	return configtype.ProbeResult{}, d.probeError(err)
}

// probeError is the store's answer in one line, and whether to ask again.
func (d *Driver) probeError(err error) error {
	code := status(err)
	if code == 0 {
		return err // no answer
	}
	what := http.StatusText(code)
	var api smithy.APIError
	if errors.As(err, &api) && api.ErrorCode() != "" {
		what = api.ErrorCode()
	}
	out := fmt.Errorf("bucket %s: HTTP %d %s", d.bucket, code, what)
	if code == http.StatusMovedPermanently {
		out = fmt.Errorf("bucket %s is in another region than the DSN's (region=…)", d.bucket)
	}
	if code >= 500 || code == http.StatusTooManyRequests {
		return configtype.Transient(out)
	}
	return configtype.Refused(out)
}

func status(err error) int {
	var re *awshttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	return 0
}
