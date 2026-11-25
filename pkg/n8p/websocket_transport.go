package n8p

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"

	xproxy "golang.org/x/net/proxy"
)

var errHandshakeHeaderLimit = errors.New("WebSocket handshake response headers too large")

// handshakeConn caps the plaintext handed to an HTTP response parser, including
// the status line and final CRLF. Only the handshake reader uses it until release.
type handshakeConn struct {
	net.Conn
	remaining int
	limitHit  bool
}

func (c *handshakeConn) Read(p []byte) (int, error) {
	if c.remaining < 0 {
		return c.Conn.Read(p)
	}
	if c.remaining == 0 {
		c.limitHit = true
		return 0, errHandshakeHeaderLimit
	}
	n, err := c.Conn.Read(p[:min(len(p), c.remaining)])
	c.remaining -= n
	return n, err
}

func (c *handshakeConn) release() { c.remaining = -1 }

type bufferedTunnel struct {
	net.Conn
	reader *bufio.Reader
}

func (c *bufferedTunnel) Read(p []byte) (int, error) { return c.reader.Read(p) }

// openWebSocketConn builds the complete transport before handing it to Gorilla.
// The CONNECT response and the later Upgrade response get separate plaintext
// budgets, even when both the proxy and the origin use TLS.
func openWebSocketConn(ctx context.Context, network, target string, proxyURL *url.URL, tlsHost string, tlsConfig *tls.Config) (conn net.Conn, detach func() bool, err error) {
	dialer := &net.Dialer{}
	dialAddr := target
	dial := dialer.DialContext
	tunnel := false
	if proxyURL != nil {
		switch proxyURL.Scheme {
		case "http", "https":
			tunnel = true
			port := proxyURL.Port()
			if port == "" {
				port = "80"
				if proxyURL.Scheme == "https" {
					port = "443"
				}
			}
			dialAddr = net.JoinHostPort(proxyURL.Hostname(), port)
		case "socks5", "socks5h":
			via, err := xproxy.FromURL(proxyURL, dialer)
			if err != nil {
				return nil, nil, err
			}
			ctxDialer, ok := via.(xproxy.ContextDialer)
			if !ok {
				return nil, nil, errors.New("WebSocket proxy dialer does not support cancellation")
			}
			dial = ctxDialer.DialContext
		default:
			return nil, nil, errors.New("unsupported WebSocket proxy scheme")
		}
	}
	raw, err := dial(ctx, network, dialAddr)
	if err != nil {
		return nil, nil, err
	}
	// Raw HTTP reads and writes don't observe context cancellation by themselves.
	stop := context.AfterFunc(ctx, func() { _ = raw.Close() })
	defer func() {
		if err != nil {
			stop()
			_ = raw.Close()
		}
	}()
	if deadline, ok := ctx.Deadline(); ok {
		if err := raw.SetDeadline(deadline); err != nil {
			return nil, nil, err
		}
	}
	conn = raw
	if tunnel {
		if proxyURL.Scheme == "https" {
			// Use the system roots and verify the proxy's hostname separately.
			// Never send origin TLS client credentials to the proxy.
			conn, err = handshakeTLS(ctx, conn, proxyURL.Hostname(), nil)
			if err != nil {
				return nil, nil, err
			}
		}
		conn, err = connectWebSocketTunnel(conn, target, proxyURL.User)
		if err != nil {
			return nil, nil, err
		}
	}
	if tlsHost != "" {
		conn, err = handshakeTLS(ctx, conn, tlsHost, tlsConfig)
		if err != nil {
			return nil, nil, err
		}
	}
	return conn, stop, nil
}

func handshakeTLS(ctx context.Context, conn net.Conn, host string, cfg *tls.Config) (net.Conn, error) {
	if cfg == nil {
		cfg = &tls.Config{}
	} else {
		cfg = cfg.Clone()
	}
	cfg.ServerName = host
	c := tls.Client(conn, cfg)
	if err := c.HandshakeContext(ctx); err != nil {
		return nil, err
	}
	return c, nil
}

func connectWebSocketTunnel(conn net.Conn, target string, user *url.Userinfo) (net.Conn, error) {
	req := &http.Request{
		Method: http.MethodConnect,
		URL:    &url.URL{Opaque: target},
		Host:   target,
		Header: make(http.Header),
	}
	if user != nil {
		password, _ := user.Password()
		req.Header.Set("Proxy-Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(user.Username()+":"+password)))
	}
	if err := req.Write(conn); err != nil {
		return nil, err
	}
	limited := &handshakeConn{Conn: conn, remaining: maxResponseHeaderBytes}
	br := bufio.NewReader(limited)
	resp, err := http.ReadResponse(br, req)
	if limited.limitHit {
		// The HTTP parser can replace the read error with a syntax error
		// when the limit is reached in the middle of a header line.
		return nil, errHandshakeHeaderLimit
	}
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("WebSocket proxy rejected CONNECT with status %d", resp.StatusCode)
	}
	// The tunnel starts immediately after the headers. Do not drain resp.Body;
	// keep any bytes the header parser already buffered for the next protocol.
	limited.release()
	return &bufferedTunnel{Conn: conn, reader: br}, nil
}
