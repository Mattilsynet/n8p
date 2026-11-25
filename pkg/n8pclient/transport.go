// Package n8pclient connects Go's net/http client to configured n8pd routes.
package n8pclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/Mattilsynet/n8p/pkg/msgcrypto"
	"github.com/Mattilsynet/n8p/pkg/n8p"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
)

// ErrRouteNotAllowed means the request did not match a method and full URL in
// the transport's route list. No request was published.
var ErrRouteNotAllowed = errors.New("n8p client: route not configured")

// Route describes an endpoint configured on n8pd. Set SSE if the endpoint can
// return an event stream; other routes use NATS's multiplexed request inbox.
type Route struct {
	Method string
	URL    string
	SSE    bool
}

type target struct {
	subject string
	sse     bool
}

type routeKey struct{ method, url string }

// CryptoConfig pins the n8pd curve public key and supplies the caller's own
// key. The recipient is taken from configuration, never from a reply header.
type CryptoConfig struct {
	Key       *msgcrypto.Key
	Recipient string
}

// Transport implements http.RoundTripper over a caller-owned NATS connection.
// It supports HTTP and SSE; WebSocket sessions use a different wire protocol.
type Transport struct {
	nc     *nats.Conn
	routes map[routeKey]target
	crypto *CryptoConfig
}

var _ http.RoundTripper = (*Transport)(nil)

// NewTransport binds the transport to the given exact methods and URLs,
// including port and query, even though those are omitted from NATS subjects.
func NewTransport(nc *nats.Conn, routes ...Route) (*Transport, error) {
	return newTransport(nc, nil, routes)
}

// NewTransportWithCrypto seals unary requests to a pinned n8pd key and opens
// the sealed replies. SSE routes are rejected: the phase-1 wire contract
// encrypts unary bodies only.
func NewTransportWithCrypto(nc *nats.Conn, crypto CryptoConfig, routes ...Route) (*Transport, error) {
	if crypto.Key == nil || crypto.Key.PublicKey() == "" {
		return nil, errors.New("n8p client: a crypto key is required")
	}
	if !nkeys.IsValidPublicCurveKey(crypto.Recipient) {
		return nil, errors.New("n8p client: a valid n8pd curve public key is required")
	}
	return newTransport(nc, &crypto, routes)
}

func newTransport(nc *nats.Conn, crypto *CryptoConfig, routes []Route) (*Transport, error) {
	if nc == nil || len(routes) == 0 {
		return nil, errors.New("n8p client: a NATS connection and at least one route are required")
	}
	t := &Transport{nc: nc, routes: make(map[routeKey]target, len(routes)), crypto: crypto}
	seen := make(map[string]bool, len(routes))
	for i, route := range routes {
		subject, err := n8p.RequestSubject(route.Method, route.URL)
		if err != nil {
			return nil, fmt.Errorf("n8p client: route %d: %w", i+1, err)
		}
		u, err := url.Parse(route.URL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
			return nil, fmt.Errorf("n8p client: route %d must be HTTP(S)", i+1)
		}
		if crypto != nil && route.SSE {
			return nil, fmt.Errorf("n8p client: route %d: SSE is not supported with encryption", i+1)
		}
		if seen[subject] {
			return nil, fmt.Errorf("n8p client: duplicate route subject %q", subject)
		}
		seen[subject] = true
		t.routes[routeKey{route.Method, u.String()}] = target{subject: subject, sse: route.SSE}
	}
	return t, nil
}

func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil {
		return nil, errors.New("n8p client: nil request")
	}
	if req.Body != nil {
		if req.Context().Done() == nil {
			defer req.Body.Close()
		} else {
			closeBody := sync.OnceFunc(func() { _ = req.Body.Close() })
			stop := context.AfterFunc(req.Context(), closeBody)
			defer func() { stop(); closeBody() }()
		}
	}
	method := req.Method
	if method == "" {
		method = http.MethodGet
	}
	if req.URL == nil || (req.Host != "" && req.Host != req.URL.Host) {
		return nil, ErrRouteNotAllowed
	}
	route, ok := t.routes[routeKey{method, req.URL.String()}]
	if !ok {
		return nil, ErrRouteNotAllowed
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	var header nats.Header
	if t.crypto != nil {
		// Clone: the caller's header map must not gain X-N8p-From.
		header = nats.Header(req.Header.Clone())
		if header == nil {
			header = make(nats.Header)
		}
	} else {
		header = nats.Header(req.Header)
	}
	msg := &nats.Msg{Subject: route.subject, Header: header}
	if req.Body != nil && req.Body != http.NoBody {
		limit := t.nc.MaxPayload()
		body, err := io.ReadAll(io.LimitReader(req.Body, limit+1))
		if err != nil {
			return nil, err
		}
		if int64(len(body)) > limit {
			return nil, nats.ErrMaxPayload
		}
		msg.Data = body
	}
	if t.crypto != nil {
		msg.Header.Set(n8p.CryptoFromHeader, t.crypto.Key.PublicKey())
		sealed, err := t.crypto.Key.Seal(msg.Data, t.crypto.Recipient)
		if err != nil {
			return nil, fmt.Errorf("n8p client: seal request: %w", err)
		}
		if len(sealed) > int(t.nc.MaxPayload()) {
			return nil, nats.ErrMaxPayload
		}
		msg.Data = sealed
	}
	if route.sse {
		return t.roundTripStream(req, msg)
	}
	reply, err := t.nc.RequestMsgWithContext(req.Context(), msg)
	if err != nil {
		return nil, err
	}
	if reply.Header.Get(n8p.StreamHeader) != "" {
		// The server may have opened a stream on a route not marked SSE locally.
		// Do not return headers as a complete unary response or abandon it.
		if session := sessionSubject(reply.Header.Get(n8p.SessionHeader)); session != "" {
			_ = t.nc.Publish(session, nil)
		}
		return nil, errors.New("n8p client: streaming reply requires an SSE route")
	}
	if t.crypto != nil {
		opened, err := t.crypto.Key.Open(reply.Data, t.crypto.Recipient)
		if err != nil {
			// Infrastructure errors (overload, timeout, no worker) are sent
			// before a request can be decrypted and carry no secret. Accept
			// them only when they are errors; a plaintext success is refused.
			if isPlaintextErrorReply(reply) {
				return httpResponse(req, reply)
			}
			return nil, errors.New("n8p client: encrypted reply could not be opened")
		}
		reply.Header.Del(n8p.CryptoHintHeader)
		reply.Data = opened
	}
	return httpResponse(req, reply)
}

func isPlaintextErrorReply(msg *nats.Msg) bool {
	if msg.Header.Get(n8p.CryptoHintHeader) != "" {
		return false
	}
	code, err := strconv.Atoi(msg.Header.Get(n8p.StatusHeader))
	return err == nil && code >= 400
}

func httpResponse(req *http.Request, reply *nats.Msg) (*http.Response, error) {
	code, err := strconv.Atoi(reply.Header.Get(n8p.StatusHeader))
	if err != nil || code < 100 || code > 999 {
		return nil, errors.New("n8p client: invalid HTTP status in reply")
	}
	headers := http.Header(reply.Header).Clone()
	headers.Del(n8p.StatusHeader)
	headers.Del(n8p.StreamHeader)
	headers.Del(n8p.SessionHeader)
	headers.Del(n8p.CryptoHintHeader)
	return &http.Response{
		StatusCode: code, Status: strings.TrimSpace(strconv.Itoa(code) + " " + http.StatusText(code)),
		Header: headers, Body: io.NopCloser(bytes.NewReader(reply.Data)),
		ContentLength: int64(len(reply.Data)), Request: req,
	}, nil
}
