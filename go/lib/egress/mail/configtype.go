package mail

import "github.com/wandering-compiler/sdk/go/lib/configtype"

// A mail client's DSN is checked by ParseDSN, the reading Open sends with.
func init() {
	for _, p := range []Provider{SMTP, SMTPS, Postmark, SendGrid, Mailgun, Resend, Brevo, SES} {
		configtype.RegisterDSN(configtype.KindMail, string(p), func(v string) error {
			_, err := ParseDSN(v)
			return err
		})
	}
}
