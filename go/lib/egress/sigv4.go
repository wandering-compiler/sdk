package egress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
)

// parseSigV4 reads auth=aws_sigv4's parameters. The scope is required: a
// signature for the wrong region or service is refused by AWS with a message
// that names neither, so a DSN missing one fails here instead. The key is
// both halves or neither (the default AWS credential chain); it never comes
// with the call — AWS keys are the deployment's, not a customer's.
func (d *DSN) parseSigV4(q url.Values) error {
	d.Region, d.Service = q.Get("region"), q.Get("service")
	if d.Region == "" {
		return fmt.Errorf("egress DSN: auth=aws_sigv4 needs region= (the AWS region the endpoint is in, e.g. eu-central-1)")
	}
	if d.Service == "" {
		return fmt.Errorf("egress DSN: auth=aws_sigv4 needs service= (the signing name of the AWS service, e.g. ses)")
	}
	d.AccessKeyID, d.SecretAccessKey, d.SessionToken = q.Get("access_key_id"), q.Get("secret_access_key"), q.Get("session_token")
	for _, v := range []string{d.AccessKeyID, d.SecretAccessKey, d.SessionToken} {
		if v == PerCallValue {
			return fmt.Errorf("egress DSN: auth=aws_sigv4 takes no credential with the call — give the key in the DSN, or leave it out for the default AWS credential chain")
		}
	}
	switch {
	case (d.AccessKeyID == "") != (d.SecretAccessKey == ""):
		return fmt.Errorf("egress DSN: auth=aws_sigv4 needs access_key_id= and secret_access_key= together (or neither, for the default AWS credential chain)")
	case d.SessionToken != "" && d.AccessKeyID == "":
		return fmt.Errorf("egress DSN: session_token= belongs to a key in the DSN (access_key_id=, secret_access_key=)")
	}
	return nil
}

// sigv4Credentials are the credentials an aws_sigv4 client signs with: the
// DSN's key, or else the default AWS chain (environment, shared config, a
// workload role). Loading the chain contacts nothing; a role's credentials
// are fetched, and cached, at the first call.
func sigv4Credentials(d *DSN) (aws.CredentialsProvider, error) {
	if d.AccessKeyID != "" {
		return credentials.NewStaticCredentialsProvider(d.AccessKeyID, d.SecretAccessKey, d.SessionToken), nil
	}
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(), awsconfig.WithRegion(d.Region))
	if err != nil {
		return nil, fmt.Errorf("the default AWS credential chain: %w", err)
	}
	return aws.NewCredentialsCache(cfg.Credentials), nil
}

// sigv4Now is the signing clock; tests replace it.
var sigv4Now = time.Now

// errNoAWSCredentials: the request was never signed, so it never left. It
// is the deployment's to fix, not the caller's.
var errNoAWSCredentials = errors.New("no AWS credentials")

// awsCredentials answers whether the client has a key to sign with.
func (c *caller) awsCredentials(ctx context.Context) error {
	if c.awsErr != nil {
		return fmt.Errorf("%w: %w", errNoAWSCredentials, c.awsErr)
	}
	if _, err := c.aws.Retrieve(ctx); err != nil {
		return fmt.Errorf("%w: %w", errNoAWSCredentials, err)
	}
	return nil
}

// awsSource says where the key comes from, never what it is.
func (c *caller) awsSource() string {
	if c.dsn.AccessKeyID != "" {
		return "the DSN's key"
	}
	return "the default AWS credential chain"
}

// signSigV4 signs r, whose body is body, for the DSN's service and region.
// The error names the service and region, never the key.
func (c *caller) signSigV4(ctx context.Context, r *http.Request, body []byte) error {
	if c.awsErr != nil {
		return fmt.Errorf("aws_sigv4: %w: %w", errNoAWSCredentials, c.awsErr)
	}
	creds, err := c.aws.Retrieve(ctx)
	if err != nil {
		return fmt.Errorf("aws_sigv4: %w: %w", errNoAWSCredentials, err)
	}
	sum := sha256.Sum256(body)
	if err := v4.NewSigner().SignHTTP(ctx, creds, r, hex.EncodeToString(sum[:]), c.dsn.Service, c.dsn.Region, sigv4Now()); err != nil {
		return fmt.Errorf("aws_sigv4: signing for %s in %s: %w", c.dsn.Service, c.dsn.Region, err)
	}
	return nil
}
