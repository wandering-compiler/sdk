package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// The WebSocket wire of a generated gateway (sdk/go/lib/restgw): the JSON
// subprotocol, the frame discriminator a JSON frame carries, and the
// half-close sentinel a client-streaming client sends when it is done.
const (
	wsJSONSubprotocol = "w17.json"
	wsFrameData       = "d"
	wsFrameError      = "e"
	// WSHalfClose is the text frame that ends a client stream (restgw's
	// WSClientStreamEOF).
	WSHalfClose = `{"w17":"f"}`
	// wsReadLimit bounds one frame of an answer: far above a message a
	// gateway sends (the library's own default is 32 KiB).
	wsReadLimit = 16 << 20
)

// WSCaller opens the WebSocket route of a REST surface — a client- or
// bidi-streaming method, or a server stream served in WS mode — sends JSON
// messages on it and collects what comes back. It is transport only: it
// judges nothing, and a refusal comes back as a *CallError like the other
// callers' (the handshake's HTTP status, or the error frame's code).
//
// A surface that binds devices is called through WithSigner: the handshake
// GET carries `Authorization: DPoP <token>` and a proof for it, made by the
// same signer the REST caller uses.
type WSCaller struct {
	BaseURL string
	Client  *http.Client

	signer Signer
}

// NewWSCaller builds a WebSocket caller for the surface at baseURL
// (http(s)://host[:port]); routes are joined to it as the REST caller
// joins them. A nil client uses http.DefaultClient.
func NewWSCaller(baseURL string, client *http.Client) *WSCaller {
	gateHost(baseURL)
	if client == nil {
		client = http.DefaultClient
	}
	return &WSCaller{BaseURL: strings.TrimRight(baseURL, "/"), Client: client}
}

// WithSigner makes the handshake carry a device proof (see
// RESTCaller.WithSigner). It returns c.
func (c *WSCaller) WithSigner(s Signer) *WSCaller {
	c.Client = s.Client(c.Client, c.BaseURL)
	c.signer = s
	return c
}

// WSExchange is one WebSocket conversation: the messages to send, in
// order, and when to stop reading.
type WSExchange struct {
	// Send are the request messages, each a JSON object; each goes out as
	// one data frame (`{"w17":"d","data":<message>}`).
	Send []map[string]any
	// RawFrames, when set, are sent verbatim as text frames instead of
	// Send: a probe that must send what no message renders (an oversized
	// or malformed frame).
	RawFrames [][]byte
	// HalfClose sends WSHalfClose after the messages: the end of a client
	// stream.
	HalfClose bool
	// MaxFrames stops reading after this many frames (0: read until the
	// server closes or Timeout passes).
	MaxFrames int
	// Timeout bounds the whole conversation (0: 10 s).
	Timeout time.Duration
	// Origin, when set, is sent as the handshake's Origin header (a CORS
	// probe of the handshake).
	Origin string
}

// WSResult is what a WebSocket conversation came back with.
type WSResult struct {
	// Status is the handshake's HTTP status: 101 when the upgrade
	// happened.
	Status int
	// Header is the handshake answer's headers.
	Header http.Header
	// Subprotocol is the one the server chose.
	Subprotocol string
	// Frames are the data frames' messages, in order.
	Frames []map[string]any
	// CloseCode and CloseReason are the server's close frame (-1 when the
	// conversation ended otherwise).
	CloseCode   int
	CloseReason string
}

// Exchange dials path (a route template already filled, e.g.
// `/api/v1/chat`) with the credential, sends the exchange's messages and
// reads the answer. token is the bearer ("" for none); credential, when
// set, is the whole Authorization value and replaces it, as on Call.
//
// The error is a *CallError when the server refused — the handshake's
// status and body, or an error frame's code — and a plain error for a
// transport failure. The result is returned in both cases with what was
// seen before it.
func (c *WSCaller) Exchange(ctx context.Context, path, token, credential string, headers map[string]string, ex WSExchange) (*WSResult, error) {
	timeout := ex.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	target := c.BaseURL + "/" + strings.TrimLeft(path, "/")
	h := http.Header{}
	for k, v := range headers {
		if strings.EqualFold(k, "Authorization") {
			continue
		}
		h.Set(k, v)
	}
	if ex.Origin != "" {
		h.Set("Origin", ex.Origin)
	}
	if c.signer != nil {
		if tok, ok := signedCredential(credential); ok {
			token, credential = tok, ""
		}
		ctx = withCallAuth(ctx, token, false)
	}
	switch {
	case credential != "":
		h.Set("Authorization", credential)
	case token != "" && c.signer == nil:
		h.Set("Authorization", "Bearer "+token)
	}
	res := &WSResult{CloseCode: -1}
	conn, resp, err := websocket.Dial(ctx, target, &websocket.DialOptions{
		HTTPClient:      c.Client,
		HTTPHeader:      h,
		Subprotocols:    []string{wsJSONSubprotocol},
		CompressionMode: websocket.CompressionDisabled,
	})
	if resp != nil {
		res.Status, res.Header = resp.StatusCode, resp.Header
	}
	if err != nil {
		if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			var raw []byte
			if resp.Body != nil {
				raw, _ = io.ReadAll(io.LimitReader(resp.Body, 64<<10))
				_ = resp.Body.Close()
			}
			if len(raw) == 0 {
				raw = []byte(err.Error())
			}
			return res, newCallError("ws GET "+target, resp.StatusCode, raw)
		}
		return res, fmt.Errorf("ws GET %s: %w", target, err)
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(wsReadLimit)
	res.Subprotocol = conn.Subprotocol()

	frames := ex.RawFrames
	if frames == nil {
		for _, m := range ex.Send {
			data, err := json.Marshal(m)
			if err != nil {
				return res, fmt.Errorf("ws %s: encode message: %w", target, err)
			}
			frames = append(frames, append(append([]byte(`{"w17":"d","data":`), data...), '}'))
		}
	}
	if ex.HalfClose {
		frames = append(frames, []byte(WSHalfClose))
	}
	// A server may refuse on the first message and close while the rest is
	// still going out: what it said is read before the write error counts.
	var writeErr error
	for _, f := range frames {
		if writeErr = conn.Write(ctx, websocket.MessageText, f); writeErr != nil {
			break
		}
	}
	for ex.MaxFrames == 0 || len(res.Frames) < ex.MaxFrames {
		typ, data, err := conn.Read(ctx)
		if err != nil {
			var ce websocket.CloseError
			if writeErr != nil && !errors.As(err, &ce) {
				err = writeErr
			}
			return res, c.closed(res, target, err)
		}
		if typ != websocket.MessageText {
			continue
		}
		var env struct {
			W17   string          `json:"w17"`
			Data  json.RawMessage `json:"data"`
			Error json.RawMessage `json:"error"`
		}
		if err := json.Unmarshal(data, &env); err != nil {
			return res, fmt.Errorf("ws %s: frame is not a JSON envelope: %w", target, err)
		}
		switch env.W17 {
		case wsFrameData:
			var m map[string]any
			if err := json.Unmarshal(env.Data, &m); err != nil {
				return res, fmt.Errorf("ws %s: data frame: %w", target, err)
			}
			res.Frames = append(res.Frames, m)
		case wsFrameError:
			ce := newCallError("ws "+target, 0, append(append([]byte(`{"error":`), env.Error...), '}'))
			ce.Raw = truncate(data, 512)
			return res, ce
		default:
			return res, fmt.Errorf("ws %s: unknown frame kind %q", target, env.W17)
		}
	}
	_ = conn.Close(websocket.StatusNormalClosure, "")
	return res, nil
}

// closed reads a read or write error: a normal close ends the
// conversation, a policy close is a refusal (the gateway's error close),
// anything else a transport failure.
func (c *WSCaller) closed(res *WSResult, target string, err error) error {
	var ce websocket.CloseError
	if errors.As(err, &ce) {
		res.CloseCode, res.CloseReason = int(ce.Code), ce.Reason
		if ce.Code == websocket.StatusNormalClosure {
			return nil
		}
		return &CallError{Op: "ws " + target, Code: "WS_CLOSE_" + fmt.Sprint(int(ce.Code)), Message: ce.Reason, Raw: ce.Reason}
	}
	if errors.Is(err, context.DeadlineExceeded) && len(res.Frames) > 0 {
		return nil
	}
	return fmt.Errorf("ws %s: %w", target, err)
}
