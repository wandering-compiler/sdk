package mail

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

func TestParseDSN_BrevoAndSES(t *testing.T) {
	ok := map[string]func(*DSN) bool{
		"brevo://xkeysib-1@": func(d *DSN) bool { return d.Password == "xkeysib-1" && d.Server() == "api.brevo.com" },
		"ses://AKIA1:s3cr3t@?region=eu-central-1": func(d *DSN) bool {
			return d.User == "AKIA1" && d.Password == "s3cr3t" && d.Server() == "email.eu-central-1.amazonaws.com"
		},
		"ses://?region=us-gov-west-1": func(d *DSN) bool { return d.User == "" && d.Region == "us-gov-west-1" },
	}
	for s, check := range ok {
		d, err := ParseDSN(s)
		if err != nil || !check(d) {
			t.Errorf("%s: %+v, %v", s, d, err)
		}
		if d != nil && d.Password != "" && strings.Contains(d.String(), d.Password) {
			t.Errorf("%s: String() prints the credential: %s", s, d)
		}
	}
	for _, s := range []string{
		"brevo://", "brevo://k@host", "brevo://k@?region=eu",
		"ses://", "ses://?region=moon", "ses://AKIA1@?region=eu-central-1",
		"ses://AKIA1:s3cr3t@email.example.com?region=eu-central-1",
		"ses://?region=eu-central-1&stream=x",
	} {
		if _, err := ParseDSN(s); err == nil {
			t.Errorf("%q parsed", s)
		} else if strings.Contains(err.Error(), "s3cr3t") {
			t.Errorf("%q: error quotes the DSN: %v", s, err)
		}
	}
}

func plainInvoice() *w17pb.MailMessage {
	m := invoice()
	m.Html = "<p>Dobrý den,</p>"
	m.Attachments = m.Attachments[:2] // no inline part
	m.ReplyTo = []string{"Účtárna <ucto@example.com>"}
	return m
}

func TestBrevo(t *testing.T) {
	srv, calls := api(t, 503)
	r, err := send(t, "brevo://xkeysib-1@?from=Faktury+<a@example.com>&endpoint="+srv.URL, plainInvoice())
	if err != nil || r.GetProviderId() != "pm-1" || r.GetAttempts() != 2 {
		t.Fatalf("%v %v", r, err)
	}
	c := (*calls)[1]
	var b struct {
		Sender     brevoAddr           `json:"sender"`
		To         []brevoAddr         `json:"to"`
		Bcc        []brevoAddr         `json:"bcc"`
		ReplyTo    brevoAddr           `json:"replyTo"`
		Text       string              `json:"textContent"`
		HTML       string              `json:"htmlContent"`
		Headers    map[string]string   `json:"headers"`
		Attachment []map[string]string `json:"attachment"`
	}
	if err := json.Unmarshal(c.body, &b); err != nil {
		t.Fatal(err)
	}
	if c.path != "/v3/smtp/email" || c.header.Get("api-key") != "xkeysib-1" || c.header.Get("Authorization") != "" {
		t.Fatalf("%s %v", c.path, c.header)
	}
	if b.Sender.Name != "Faktury" || b.To[0].Name != "Jana Nováková" || b.Bcc[0].Email != "archive@example.com" ||
		b.ReplyTo.Email != "ucto@example.com" || b.Text == "" || b.HTML == "" || b.Headers["X-Entity-Ref-ID"] != "inv-42" ||
		len(b.Attachment) != 2 || b.Attachment[0]["name"] != "faktura-2026-0042.pdf" {
		t.Fatalf("%s", c.body)
	}
	if got, _ := base64.StdEncoding.DecodeString(b.Attachment[0]["content"]); string(got) != "%PDF-1.7 fake\x00\x01" {
		t.Fatalf("attachment content %q", got)
	}
}

// What Brevo cannot carry is refused before anything is sent, rather than
// sent other than written: an inline image, a second reply-to address.
func TestBrevoRefusesWhatItCannotCarry(t *testing.T) {
	two := plainInvoice()
	two.ReplyTo = []string{"a@example.com", "b@example.com"}
	for name, msg := range map[string]*w17pb.MailMessage{"inline": invoice(), "two reply-to": two} {
		srv, calls := api(t)
		_, err := send(t, "brevo://k@?from=a@example.com&endpoint="+srv.URL, msg)
		if c, _, _ := reason(err); c != codes.InvalidArgument || len(*calls) != 0 {
			t.Errorf("%s: %v, %d call(s)", name, err, len(*calls))
		}
	}
}

func TestSESSendsTheSignedMIME(t *testing.T) {
	srv, calls := api(t)
	r, err := send(t, "ses://AKIA1:s3cr3t@?region=eu-central-1&from=a@example.com&endpoint="+srv.URL, invoice())
	if err != nil || r.GetProviderId() != "pm-1" || r.GetMessageId() == "" {
		t.Fatalf("%v %v", r, err)
	}
	c := (*calls)[0]
	auth := c.header.Get("Authorization")
	if c.path != "/v2/email/outbound-emails" || !strings.HasPrefix(auth, "AWS4-HMAC-SHA256 Credential=AKIA1/") ||
		!strings.Contains(auth, "/eu-central-1/ses/aws4_request") || c.header.Get("X-Amz-Date") == "" || strings.Contains(auth, "s3cr3t") {
		t.Fatalf("%s %v", c.path, c.header)
	}
	var b struct {
		From        string              `json:"FromEmailAddress"`
		Destination map[string][]string `json:"Destination"`
		Content     struct {
			Raw struct {
				Data string `json:"Data"`
			} `json:"Raw"`
		} `json:"Content"`
	}
	if err := json.Unmarshal(c.body, &b); err != nil {
		t.Fatal(err)
	}
	if b.From != "a@example.com" || b.Destination["ToAddresses"][0] != "jana@example.com" || b.Destination["BccAddresses"][0] != "archive@example.com" {
		t.Fatalf("%s", c.body)
	}
	raw, err := base64.StdEncoding.DecodeString(b.Content.Raw.Data)
	if err != nil {
		t.Fatal(err)
	}
	// The composed message: our Message-ID, and no Bcc header (the envelope
	// carries that recipient).
	if h, _, _ := readParts(t, raw); h.Get("Message-Id") != r.GetMessageId() || h.Get("Bcc") != "" {
		t.Fatalf("mime %v", h)
	}
}

// Without a key in the DSN, SES signs with the default AWS chain.
func TestSESDefaultChain(t *testing.T) {
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()+"/none")
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAENV")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "envsecret")
	srv, calls := api(t)
	if _, err := send(t, "ses://?region=eu-west-1&from=a@example.com&endpoint="+srv.URL, plainInvoice()); err != nil {
		t.Fatal(err)
	}
	if auth := (*calls)[0].header.Get("Authorization"); !strings.Contains(auth, "Credential=AKIAENV/") {
		t.Fatalf("auth %q", auth)
	}

	// No credentials anywhere: nothing is sent, and it is the deployment's
	// fault, not the caller's.
	t.Setenv("AWS_ACCESS_KEY_ID", "")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "")
	srv, calls = api(t)
	_, err := send(t, "ses://?region=eu-west-1&max_attempts=1&from=a@example.com&endpoint="+srv.URL, plainInvoice())
	if c, r, _ := reason(err); c != codes.Unavailable || r != ReasonTransport || len(*calls) != 0 {
		t.Fatalf("%v, %d call(s)", err, len(*calls))
	}
}
