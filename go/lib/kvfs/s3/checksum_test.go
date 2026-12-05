package s3

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// An S3-compatible store reached by a custom endpoint gets checksums only
// where an operation requires them: such stores often answer without one,
// and the SDK's default would log a WARN on every read. AWS itself (no
// endpoint) keeps the SDK's defaults.
func TestNew_CustomEndpointChecksumsOnlyWhenRequired(t *testing.T) {
	d, err := New(context.Background(), "s3://k:s@bucket?endpoint=http://127.0.0.1:9000")
	if err != nil {
		t.Fatal(err)
	}
	o := d.cli.Options()
	if o.ResponseChecksumValidation != aws.ResponseChecksumValidationWhenRequired ||
		o.RequestChecksumCalculation != aws.RequestChecksumCalculationWhenRequired {
		t.Errorf("custom endpoint: response %v, request %v, want WhenRequired for both",
			o.ResponseChecksumValidation, o.RequestChecksumCalculation)
	}
	d, err = New(context.Background(), "s3://k:s@bucket")
	if err != nil {
		t.Fatal(err)
	}
	if d.cli.Options().ResponseChecksumValidation == aws.ResponseChecksumValidationWhenRequired {
		t.Error("AWS (no endpoint) lost the SDK's default response validation")
	}
}
