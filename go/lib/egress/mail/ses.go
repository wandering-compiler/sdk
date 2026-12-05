package mail

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
)

// sesCredentials are the credentials an ses:// client signs with: the key
// the DSN carries, or else the default AWS chain (environment, shared
// config, a workload role), as an s3:// store finds them. Loading the chain
// contacts nothing; a role's credentials are fetched, and cached, at the
// first send.
func sesCredentials(dsn *DSN) (aws.CredentialsProvider, error) {
	if dsn.User != "" {
		return credentials.NewStaticCredentialsProvider(dsn.User, dsn.Password, ""), nil
	}
	cfg, err := awsconfig.LoadDefaultConfig(context.Background(), awsconfig.WithRegion(dsn.Region))
	if err != nil {
		return nil, fmt.Errorf("ses://: the default AWS credential chain: %w", err)
	}
	return cfg.Credentials, nil
}

// errNoCredentials: the request was never signed, so it never left. It is
// the deployment's to fix, not the caller's.
var errNoCredentials = errors.New("no AWS credentials")

// signSES signs req with AWS Signature Version 4 for SES in the DSN's
// region.
func (a *apiSender) signSES(ctx context.Context, req *http.Request, body []byte) error {
	creds, err := a.creds.Retrieve(ctx)
	if err != nil {
		return fmt.Errorf("%w: %w", errNoCredentials, err)
	}
	sum := sha256.Sum256(body)
	return v4.NewSigner().SignHTTP(ctx, creds, req, hex.EncodeToString(sum[:]), "ses", a.dsn.Region, time.Now())
}
