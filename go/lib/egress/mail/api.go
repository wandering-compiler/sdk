package mail

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/mail"
	"net/textproto"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"google.golang.org/grpc/codes"

	"github.com/wandering-compiler/sdk/go/lib/httpheader"
)

// apiSender sends through a transactional-mail API over HTTPS.
type apiSender struct {
	client string
	dsn    *DSN
	http   *http.Client
	// creds sign an ses:// request; nil for every other provider.
	creds aws.CredentialsProvider
}

func (a *apiSender) wantsMIME() bool { return a.dsn.Provider == Mailgun || a.dsn.Provider == SES }

func (d *DSN) baseURL() string {
	if d.Endpoint != "" {
		return d.Endpoint
	}
	switch d.Provider {
	case Postmark:
		return "https://api.postmarkapp.com"
	case SendGrid:
		return "https://api.sendgrid.com"
	case Mailgun:
		if d.Region == "eu" {
			return "https://api.eu.mailgun.net"
		}
		return "https://api.mailgun.net"
	case Resend:
		return "https://api.resend.com"
	case Brevo:
		return "https://api.brevo.com"
	case SES:
		return "https://email." + d.Region + ".amazonaws.com"
	}
	return ""
}

func (a *apiSender) send(ctx context.Context, m *message, raw []byte) (string, outcome) {
	req, err := a.request(ctx, m, raw)
	if errors.Is(err, errNoCredentials) {
		// Nothing was sent; a role's credentials may come back.
		return "", notSent(callError(codes.Unavailable, a.client, ReasonTransport, err.Error(), nil))
	}
	if err != nil {
		return "", final(callError(codes.InvalidArgument, a.client, ReasonInvalid, err.Error(), nil))
	}
	resp, err := a.http.Do(req)
	if err != nil {
		e := transportFailure(a.client, transportText(err))
		if neverSent(err) || a.idempotent() {
			return "", notSent(e)
		}
		return "", final(callError(codes.Unavailable, a.client, ReasonOutcomeUnknown,
			"the request failed before the provider answered: the message may have been accepted — not retried, to send no second copy",
			map[string]string{"cause": transportText(err)}))
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if resp.StatusCode/100 == 2 {
		return a.providerID(resp, body), sent()
	}
	meta := map[string]string{"http_status": strconv.Itoa(resp.StatusCode)}
	if len(body) > 0 {
		meta["body"] = truncate(body, maxErrorBody)
	}
	e := callError(codeFor(resp.StatusCode), a.client, "UPSTREAM_HTTP_"+strconv.Itoa(resp.StatusCode),
		"the provider answered HTTP "+strconv.Itoa(resp.StatusCode), meta)
	// 429 and 503 say the request was not taken; with an idempotency key
	// any 5xx may be repeated.
	if resp.StatusCode == 429 || resp.StatusCode == 503 || (resp.StatusCode >= 500 && a.idempotent()) {
		return "", notSent(e).after(retryAfter(resp.Header.Get(httpheader.RetryAfter)))
	}
	return "", final(e)
}

// idempotent: the provider takes an idempotency key, so a repeated request
// never sends twice.
func (a *apiSender) idempotent() bool { return a.dsn.Provider == Resend }

// neverSent: the connection was never made, so the request never left.
func neverSent(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

func codeFor(s int) codes.Code {
	switch {
	case s == 400, s == 422:
		return codes.InvalidArgument
	case s == 401, s == 403:
		// Our key, never the caller's fault.
		return codes.Internal
	case s == 429, s >= 500:
		return codes.Unavailable
	}
	return codes.Internal
}

func retryAfter(v string) time.Duration {
	if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
		return time.Duration(n) * time.Second
	}
	return 0
}

func (a *apiSender) request(ctx context.Context, m *message, raw []byte) (*http.Request, error) {
	base := a.dsn.baseURL()
	var (
		target, ctype string
		body          []byte
		err           error
	)
	switch a.dsn.Provider {
	case Postmark:
		target, ctype = base+"/email", "application/json"
		body, err = json.Marshal(postmarkBody(m, a.dsn.Stream))
	case SendGrid:
		target, ctype = base+"/v3/mail/send", "application/json"
		body, err = json.Marshal(sendgridBody(m))
	case Resend:
		target, ctype = base+"/emails", "application/json"
		body, err = json.Marshal(resendBody(m))
	case Mailgun:
		target = base + "/v3/" + a.dsn.Host + "/messages.mime"
		body, ctype, err = mailgunBody(m, raw)
	case Brevo:
		target, ctype = base+"/v3/smtp/email", "application/json"
		var b map[string]any
		if b, err = brevoBody(m); err == nil {
			body, err = json.Marshal(b)
		}
	case SES:
		target, ctype = base+"/v2/email/outbound-emails", "application/json"
		body, err = json.Marshal(sesBody(m, raw))
	}
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set(httpheader.ContentType, ctype)
	req.Header.Set(httpheader.Accept, "application/json")
	switch a.dsn.Provider {
	case Postmark:
		req.Header.Set("X-Postmark-Server-Token", a.dsn.Password)
	case SendGrid, Resend:
		req.Header.Set(httpheader.Authorization, "Bearer "+a.dsn.Password)
	case Mailgun:
		req.SetBasicAuth("api", a.dsn.Password)
	case Brevo:
		req.Header.Set("api-key", a.dsn.Password)
	case SES:
		if err := a.signSES(ctx, req, body); err != nil {
			return nil, err
		}
	}
	if a.idempotent() {
		// One key per message: every attempt of the call repeats it.
		req.Header.Set("Idempotency-Key", strings.Trim(m.messageID, "<>"))
	}
	return req, nil
}

func (a *apiSender) providerID(resp *http.Response, body []byte) string {
	if a.dsn.Provider == SendGrid {
		return resp.Header.Get("X-Message-Id")
	}
	// Postmark's MessageID, Brevo's messageId and SES's MessageId: one
	// field, as encoding/json matches a key without regard to case.
	var r struct {
		MessageID string `json:"MessageID"`
		ID        string `json:"id"`
	}
	_ = json.Unmarshal(body, &r)
	switch a.dsn.Provider {
	case Postmark, Brevo, SES:
		return r.MessageID
	}
	return r.ID
}

func joinAddrs(l []*mail.Address) string { return addressList(l) }

func postmarkBody(m *message, stream string) map[string]any {
	b := map[string]any{"From": formatAddress(m.from), "Subject": m.in.GetSubject()}
	for k, l := range map[string][]*mail.Address{"To": m.to, "Cc": m.cc, "Bcc": m.bcc, "ReplyTo": m.replyTo} {
		if len(l) > 0 {
			b[k] = joinAddrs(l)
		}
	}
	if t := m.in.GetText(); t != "" {
		b["TextBody"] = t
	}
	if h := m.in.GetHtml(); h != "" {
		b["HtmlBody"] = h
	}
	if stream != "" {
		b["MessageStream"] = stream
	}
	var hs []map[string]string
	for _, k := range sortedKeys(m.in.GetHeaders()) {
		hs = append(hs, map[string]string{"Name": k, "Value": m.in.GetHeaders()[k]})
	}
	if hs != nil {
		b["Headers"] = hs
	}
	var at []map[string]string
	for _, x := range m.in.GetAttachments() {
		e := map[string]string{"Name": x.GetFilename(), "Content": base64.StdEncoding.EncodeToString(x.GetContent()), "ContentType": contentType(x)}
		if id := x.GetContentId(); id != "" {
			e["ContentID"] = "cid:" + id
		}
		at = append(at, e)
	}
	if at != nil {
		b["Attachments"] = at
	}
	return b
}

type sgAddr struct {
	Email string `json:"email"`
	Name  string `json:"name,omitempty"`
}

func sgAddrs(l []*mail.Address) []sgAddr {
	out := make([]sgAddr, len(l))
	for i, a := range l {
		out[i] = sgAddr{a.Address, a.Name}
	}
	return out
}

func sendgridBody(m *message) map[string]any {
	p := map[string]any{}
	for k, l := range map[string][]*mail.Address{"to": m.to, "cc": m.cc, "bcc": m.bcc} {
		if len(l) > 0 {
			p[k] = sgAddrs(l)
		}
	}
	b := map[string]any{
		"personalizations": []any{p},
		"from":             sgAddr{m.from.Address, m.from.Name},
		"subject":          m.in.GetSubject(),
	}
	if len(m.replyTo) > 0 {
		b["reply_to_list"] = sgAddrs(m.replyTo)
	}
	// text/plain must come first.
	var content []map[string]string
	if t := m.in.GetText(); t != "" {
		content = append(content, map[string]string{"type": "text/plain", "value": t})
	}
	if h := m.in.GetHtml(); h != "" {
		content = append(content, map[string]string{"type": "text/html", "value": h})
	}
	b["content"] = content
	if len(m.in.GetHeaders()) > 0 {
		b["headers"] = m.in.GetHeaders()
	}
	var at []map[string]string
	for _, x := range m.in.GetAttachments() {
		e := map[string]string{"content": base64.StdEncoding.EncodeToString(x.GetContent()), "filename": x.GetFilename(),
			"type": contentType(x), "disposition": "attachment"}
		if id := x.GetContentId(); id != "" {
			e["disposition"], e["content_id"] = "inline", id
		}
		at = append(at, e)
	}
	if at != nil {
		b["attachments"] = at
	}
	return b
}

func addrStrings(l []*mail.Address) []string {
	out := make([]string, len(l))
	for i, a := range l {
		out[i] = formatAddress(a)
	}
	return out
}

func resendBody(m *message) map[string]any {
	b := map[string]any{"from": formatAddress(m.from), "subject": m.in.GetSubject()}
	for k, l := range map[string][]*mail.Address{"to": m.to, "cc": m.cc, "bcc": m.bcc, "reply_to": m.replyTo} {
		if len(l) > 0 {
			b[k] = addrStrings(l)
		}
	}
	if t := m.in.GetText(); t != "" {
		b["text"] = t
	}
	if h := m.in.GetHtml(); h != "" {
		b["html"] = h
	}
	if len(m.in.GetHeaders()) > 0 {
		b["headers"] = m.in.GetHeaders()
	}
	var at []map[string]string
	for _, x := range m.in.GetAttachments() {
		e := map[string]string{"filename": x.GetFilename(), "content": base64.StdEncoding.EncodeToString(x.GetContent()), "content_type": contentType(x)}
		if id := x.GetContentId(); id != "" {
			e["content_id"] = id
		}
		at = append(at, e)
	}
	if at != nil {
		b["attachments"] = at
	}
	return b
}

// mailgunBody is the MIME endpoint's form: every envelope recipient as a
// `to` (Bcc included — the message itself never names them) and the
// composed message as the `message` file.
func mailgunBody(m *message, raw []byte) ([]byte, string, error) {
	var b bytes.Buffer
	w := multipart.NewWriter(&b)
	for _, r := range m.recipients() {
		if err := w.WriteField("to", r); err != nil {
			return nil, "", err
		}
	}
	h := textproto.MIMEHeader{}
	h.Set("Content-Disposition", `form-data; name="message"; filename="message.mime"`)
	h.Set("Content-Type", "message/rfc822")
	fw, err := w.CreatePart(h)
	if err != nil {
		return nil, "", err
	}
	if _, err := fw.Write(raw); err != nil {
		return nil, "", err
	}
	if err := w.Close(); err != nil {
		return nil, "", err
	}
	return b.Bytes(), w.FormDataContentType(), nil
}

type brevoAddr struct {
	Email string `json:"email"`
	Name  string `json:"name,omitempty"`
}

func brevoAddrs(l []*mail.Address) []brevoAddr {
	out := make([]brevoAddr, len(l))
	for i, a := range l {
		out[i] = brevoAddr{a.Address, a.Name}
	}
	return out
}

// brevoBody is Brevo's transactional email (POST /v3/smtp/email). Brevo
// takes one reply-to address and no inline (Content-ID) part, so a message
// that needs either is refused rather than sent other than written.
func brevoBody(m *message) (map[string]any, error) {
	b := map[string]any{
		"sender":  brevoAddr{m.from.Address, m.from.Name},
		"subject": m.in.GetSubject(),
	}
	for k, l := range map[string][]*mail.Address{"to": m.to, "cc": m.cc, "bcc": m.bcc} {
		if len(l) > 0 {
			b[k] = brevoAddrs(l)
		}
	}
	switch len(m.replyTo) {
	case 0:
	case 1:
		b["replyTo"] = brevoAddr{m.replyTo[0].Address, m.replyTo[0].Name}
	default:
		return nil, errors.New("brevo:// takes one reply-to address; the message names " + strconv.Itoa(len(m.replyTo)))
	}
	if t := m.in.GetText(); t != "" {
		b["textContent"] = t
	}
	if h := m.in.GetHtml(); h != "" {
		b["htmlContent"] = h
	}
	if len(m.in.GetHeaders()) > 0 {
		b["headers"] = m.in.GetHeaders()
	}
	var at []map[string]string
	for _, x := range m.in.GetAttachments() {
		if x.GetContentId() != "" {
			return nil, errors.New("brevo:// sends no inline attachment (content_id " + x.GetContentId() + "); link the image, or use another provider")
		}
		at = append(at, map[string]string{"name": x.GetFilename(), "content": base64.StdEncoding.EncodeToString(x.GetContent())})
	}
	if at != nil {
		b["attachment"] = at
	}
	return b, nil
}

// sesBody is SES v2 SendEmail with the composed message: its Message-ID is
// ours, as over SMTP. The envelope names every recipient, Bcc included,
// which the message itself never does.
func sesBody(m *message, raw []byte) map[string]any {
	dest := map[string]any{}
	for k, l := range map[string][]*mail.Address{"ToAddresses": m.to, "CcAddresses": m.cc, "BccAddresses": m.bcc} {
		if len(l) > 0 {
			out := make([]string, len(l))
			for i, a := range l {
				out[i] = a.Address
			}
			dest[k] = out
		}
	}
	return map[string]any{
		"FromEmailAddress": m.from.Address,
		"Destination":      dest,
		"Content":          map[string]any{"Raw": map[string]string{"Data": base64.StdEncoding.EncodeToString(raw)}},
	}
}
