// Package n8p serves requests for explicitly configured HTTP endpoints over NATS.
package n8p

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
)

const (
	StatusHeader           = "Status-Code"
	ErrorHeader            = "N8p-Error"
	maxResponseBody        = 1 << 20
	maxResponseHeaderBytes = 64 << 10
)

// Route binds a fixed HTTP method and URL to their derived NATS subject.
type Route struct {
	Method string
	URL    string
}

type binding struct {
	Route
	subject string
	workers int
}

type Proxy struct {
	bindings    []binding
	client      *http.Client
	wsDialer    websocket.Dialer
	timeout     time.Duration
	sessions    streamSessions
	bodyBuffers *responseBuffers
	httpMu      sync.Mutex
	httpPools   []*httpWorkerPool
	httpStopped bool
	crypto      *cryptoConfig
}

// New validates all routes before the proxy is allowed to subscribe.
func New(routes []Route, timeout time.Duration, opts ...Option) (*Proxy, error) {
	if len(routes) == 0 {
		return nil, errors.New("at least one route is required")
	}
	if timeout <= 0 {
		return nil, errors.New("HTTP timeout must be positive")
	}
	p := &Proxy{timeout: timeout}
	seen := make(map[string]bool, len(routes))
	for i, route := range routes {
		subject, err := RequestSubject(route.Method, route.URL)
		if err != nil {
			return nil, fmt.Errorf("route %d: %w", i+1, err)
		}
		if seen[subject] {
			return nil, fmt.Errorf("duplicate route subject %q", subject)
		}
		seen[subject] = true
		p.bindings = append(p.bindings, binding{Route: route, subject: subject})
	}
	for _, opt := range opts {
		if err := opt(p); err != nil {
			return nil, err
		}
	}
	if err := p.validateCrypto(); err != nil {
		return nil, err
	}
	p.client = &http.Client{
		Transport: &http.Transport{
			Proxy:                  http.ProxyFromEnvironment,
			ForceAttemptHTTP2:      true,
			DisableCompression:     true,
			MaxIdleConns:           100,
			IdleConnTimeout:        90 * time.Second,
			MaxResponseHeaderBytes: maxResponseHeaderBytes,
		},
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	p.wsDialer = websocket.Dialer{Proxy: http.ProxyFromEnvironment}
	p.sessions.init()
	p.bodyBuffers = newResponseBuffers()
	return p, nil
}

// Subscribe registers the routes in a shared queue group. The caller owns nc
// and should stop streams and HTTP workers before draining it on shutdown.
func (p *Proxy) Subscribe(nc *nats.Conn) error {
	p.httpMu.Lock()
	defer p.httpMu.Unlock()
	if p.httpStopped {
		return errors.New("proxy has stopped")
	}
	var subscriptions []*nats.Subscription
	var pools []*httpWorkerPool
	for _, route := range p.bindings {
		var pool *httpWorkerPool
		if route.workers > 1 {
			pool = newHTTPWorkerPool(route.workers, func(job httpJob) {
				p.serveHTTP(nc, route, job.msg, job.deadline, job.seal)
			})
			pools = append(pools, pool)
		}
		sub, err := nc.QueueSubscribe(route.subject, QueueGroup, func(msg *nats.Msg) {
			p.handle(nc, route, msg, pool)
		})
		if err == nil {
			subscriptions = append(subscriptions, sub)
			err = sub.SetPendingLimits(64, 8<<20)
		}
		if err != nil {
			for _, s := range subscriptions {
				_ = s.Unsubscribe()
			}
			return fmt.Errorf("subscribe to %s: %w", route.subject, err)
		}
	}
	// Start workers only once all subscriptions were installed successfully.
	for _, pool := range pools {
		pool.start()
	}
	p.httpPools = append(p.httpPools, pools...)
	return nil
}

func (p *Proxy) handle(nc *nats.Conn, route binding, msg *nats.Msg, pool *httpWorkerPool) {
	// Ignore one-way publishes and don't let callers use an HTTP response
	// to publish to arbitrary application subjects.
	if !strings.HasPrefix(msg.Reply, "_INBOX.") {
		return
	}
	if strings.EqualFold(route.Method, "ws") {
		// Sealing WebSocket frames is not part of the unary contract. Refuse
		// encrypted opens, and refuse plaintext opens when encryption is
		// mandatory, rather than silently downgrading either way.
		if p.crypto != nil && (p.crypto.require || msg.Header.Get(CryptoFromHeader) != "") {
			replyError(nc, msg.Reply, http.StatusBadRequest, "encryption_unsupported_for_streams")
			return
		}
		if !p.sessions.start(func() { p.serveWebSocket(nc, route, msg) }) {
			replyError(nc, msg.Reply, http.StatusServiceUnavailable, "stream_unavailable")
		}
		return
	}
	seal, ok := p.openRequest(nc, msg)
	if !ok {
		return
	}
	deadline := time.Now().Add(p.timeout)
	if pool != nil {
		if reason := pool.submit(httpJob{msg: msg, deadline: deadline, size: msg.Size(), seal: seal}); reason != "" {
			replyErrorTo(nc, msg.Reply, http.StatusServiceUnavailable, reason, seal)
		}
		return
	}
	p.serveHTTP(nc, route, msg, deadline, seal)
}

func reply(nc *nats.Conn, inbox string, code int, headers http.Header, body []byte) bool {
	return replyTo(nc, inbox, code, headers, body, nil)
}

// replyTo seals the body when the request was encrypted. The reply inbox was
// chosen by the caller, and the recipient key is pinned from the request, so a
// response header can never redirect or weaken the reply.
func replyTo(nc *nats.Conn, inbox string, code int, headers http.Header, body []byte, seal *sealContext) bool {
	if headers == nil {
		headers = make(http.Header)
	}
	if seal != nil {
		sealed, err := seal.key.Seal(body, seal.sender)
		if err != nil {
			slog.Error("reply seal failed", "error", err)
			return false
		}
		headers = headers.Clone()
		headers.Set(CryptoHintHeader, "1")
		body = sealed
	}
	// An empty reply with Status: 503 is reserved for NATS no-responders.
	headers.Set(StatusHeader, strconv.Itoa(code))
	err := nc.PublishMsg(&nats.Msg{Subject: inbox, Header: nats.Header(headers), Data: body})
	if err == nil {
		return true
	}
	if errors.Is(err, nats.ErrMaxPayload) {
		// NATS counts encoded headers as well as the response body. Keep the
		// fallback openable for an encrypted caller, too.
		fallback := http.Header{StatusHeader: {"502"}, ErrorHeader: {"response_too_large"}}
		var fallbackBody []byte
		if seal != nil {
			fallbackBody, err = seal.key.Seal(nil, seal.sender)
			if err != nil {
				slog.Error("sealed error reply failed", "error", err)
				return false
			}
			fallback.Set(CryptoHintHeader, "1")
		}
		err = nc.PublishMsg(&nats.Msg{Subject: inbox, Header: nats.Header(fallback), Data: fallbackBody})
	}
	if err != nil {
		slog.Error("reply publish failed", "error", err)
	}
	return false
}

func replyError(nc *nats.Conn, inbox string, status int, reason string) {
	replyErrorTo(nc, inbox, status, reason, nil)
}

func replyErrorTo(nc *nats.Conn, inbox string, status int, reason string, seal *sealContext) {
	replyTo(nc, inbox, status, http.Header{ErrorHeader: {reason}}, nil, seal)
}

func (p *Proxy) serveHTTP(nc *nats.Conn, route binding, msg *nats.Msg, deadline time.Time, seal *sealContext) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		replyErrorTo(nc, msg.Reply, http.StatusGatewayTimeout, "request_expired", seal)
		return
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	timer := time.AfterFunc(remaining, func() { cancel(context.DeadlineExceeded) })
	defer timer.Stop()
	var streaming bool
	defer func() {
		if !streaming {
			cancel(nil)
		}
	}()
	req, err := http.NewRequestWithContext(ctx, route.Method, route.URL, bytes.NewReader(msg.Data))
	if err != nil {
		replyErrorTo(nc, msg.Reply, http.StatusBadGateway, "upstream_failure", seal)
		return
	}
	req.Header = endToEndHeaders(http.Header(msg.Header))
	resp, err := p.client.Do(req)
	if err != nil {
		replyUpstreamError(nc, msg.Reply, err, seal)
		return
	}
	defer func() {
		if !streaming {
			resp.Body.Close()
		}
	}()
	contentType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode == http.StatusOK && contentType == "text/event-stream" {
		// The unary timeout applies to opening the stream, not its lifetime.
		if !timer.Stop() {
			replyErrorTo(nc, msg.Reply, http.StatusGatewayTimeout, "upstream_timeout", seal)
			return
		}
		if seal != nil {
			// Encrypting an event stream is a separate wire contract. Fail
			// closed instead of switching the caller to plaintext frames.
			replyErrorTo(nc, msg.Reply, http.StatusBadGateway, "streaming_not_encrypted", seal)
			return
		}
		streaming = p.sessions.start(func() { p.serveSSE(ctx, cancel, nc, msg.Reply, resp) })
		if !streaming {
			replyError(nc, msg.Reply, http.StatusServiceUnavailable, "stream_unavailable")
		}
		return
	}
	if resp.StatusCode == http.StatusSwitchingProtocols {
		replyErrorTo(nc, msg.Reply, http.StatusBadGateway, "unsupported_upgrade", seal)
		return
	}
	limit := min(nc.MaxPayload(), maxResponseBody)
	body, err := readHTTPResponseBody(req.Method, resp, limit, p.bodyBuffers)
	if err != nil {
		if errors.Is(err, errHTTPResponseTooLarge) {
			replyErrorTo(nc, msg.Reply, http.StatusBadGateway, "response_too_large", seal)
		} else {
			replyUpstreamError(nc, msg.Reply, err, seal)
		}
		return
	}
	if resp.ContentLength < 0 {
		// Core NATS copies the reply data before PublishMsg returns, even
		// when buffering on reconnect. Don't recycle the buffer before that.
		defer p.bodyBuffers.put(body)
	}
	replyTo(nc, msg.Reply, resp.StatusCode, endToEndHeaders(resp.Header), body, seal)
}

func replyUpstreamError(nc *nats.Conn, inbox string, err error, seal *sealContext) {
	var timeout net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &timeout) && timeout.Timeout()) {
		replyErrorTo(nc, inbox, http.StatusGatewayTimeout, "upstream_timeout", seal)
		return
	}
	replyErrorTo(nc, inbox, http.StatusBadGateway, "upstream_failure", seal)
}

func endToEndHeaders(src http.Header) http.Header {
	h := make(http.Header, len(src))
	for name, values := range src {
		for _, value := range values {
			h.Add(name, value)
		}
	}
	for _, value := range h.Values("Connection") {
		for name := range strings.SplitSeq(value, ",") {
			h.Del(strings.TrimSpace(name))
		}
	}
	for _, name := range []string{
		"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
		"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length", "Host",
		"Status", StatusHeader, ErrorHeader, StreamHeader, SessionHeader, FrameHeader, CloseCodeHeader,
	} {
		h.Del(name)
	}
	for name := range h {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "nats-") || strings.HasPrefix(lower, "x-h8s-") || strings.HasPrefix(lower, "x-n8p-") {
			delete(h, name)
		}
	}
	return h
}
