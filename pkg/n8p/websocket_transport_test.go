package n8p

import (
	"bufio"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestConnectWebSocketTunnelHeaderBudget(t *testing.T) {
	const start = "HTTP/1.1 200 Connection Established\r\nX-Test: "
	const end = "\r\n\r\n"
	const next = "first bytes of tunnel"
	for _, tc := range []struct {
		name string
		size int
	}{
		{"preserves buffered tunnel data", 128},
		{"exact limit", maxResponseHeaderBytes},
		{"over limit", maxResponseHeaderBytes + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			_ = client.SetDeadline(time.Now().Add(2 * time.Second))
			go func() {
				defer server.Close()
				if _, err := http.ReadRequest(bufio.NewReader(server)); err == nil {
					_, _ = io.WriteString(server, start+strings.Repeat("a", tc.size-len(start)-len(end))+end+next)
				}
			}()
			tunnel, err := connectWebSocketTunnel(client, "upstream.example:443", nil)
			if tc.size > maxResponseHeaderBytes {
				if !errors.Is(err, errHandshakeHeaderLimit) {
					t.Fatalf("expected header limit error, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, len(next))
			if _, err := io.ReadFull(tunnel, buf); err != nil || string(buf) != next {
				t.Fatalf("tunnel bytes = %q, err = %v; want %q", buf, err, next)
			}
		})
	}
}

func TestWSSConnectLimitsAndTLSVerification(t *testing.T) {
	upgrader := websocket.Upgrader{}
	origin := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Proxy-Authorization") != "" {
			t.Error("proxy credentials reached the origin")
		}
		headers := make(http.Header)
		switch r.URL.Path {
		case "/large":
			headers.Set("X-Large", strings.Repeat("x", maxResponseHeaderBytes))
		case "/extension":
			// Use a noncanonical map key so the test origin can send the
			// extension even though Gorilla's upgrader normally forbids it.
			headers["Sec-WebSocket-Extensions"] = []string{"permessage-deflate; server_no_context_takeover; client_no_context_takeover"}
		}
		ws, err := upgrader.Upgrade(w, r, headers)
		if err != nil {
			return
		}
		defer ws.Close()
		_ = ws.WriteMessage(websocket.TextMessage, []byte("greeting"))
	}))
	t.Cleanup(origin.Close)
	_, port, err := net.SplitHostPort(origin.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	proxyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect || r.Header.Get("Proxy-Authorization") != "Basic ZGV2OnRlc3Q=" {
			t.Errorf("unexpected proxy request: method=%q, proxy auth present=%t", r.Method, r.Header.Get("Proxy-Authorization") != "")
			http.Error(w, "CONNECT required", http.StatusBadRequest)
			return
		}
		client, brw, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer client.Close()
		if r.Host == "large-connect.example.com:"+port {
			_, _ = io.WriteString(client, "HTTP/1.1 200 Connection Established\r\nX-Large: "+strings.Repeat("x", maxResponseHeaderBytes)+"\r\n\r\n")
			return
		}
		dst, err := net.DialTimeout("tcp", origin.Listener.Addr().String(), time.Second)
		if err != nil {
			return
		}
		defer dst.Close()
		if _, err := io.WriteString(client, "HTTP/1.1 200 Connection Established\r\nX-Proxy: test\r\n\r\n"); err != nil {
			return
		}
		copied := make(chan struct{})
		go func() {
			defer close(copied)
			_, _ = io.Copy(dst, brw.Reader)
			_ = dst.Close()
		}()
		_, _ = io.Copy(client, dst)
		_ = client.Close()
		<-copied
	}))
	t.Cleanup(proxyServer.Close)
	proxyURL, err := url.Parse(proxyServer.URL)
	if err != nil {
		t.Fatal(err)
	}
	proxyURL.User = url.UserPassword("dev", "test")
	good := Route{"WS", "wss://example.com:" + port + "/ok"}
	cases := []struct {
		route   Route
		failure string
	}{
		{Route{"WS", "wss://example.com:" + port + "/large"}, "handshake_headers_too_large"},
		{Route{"WS", "wss://large-connect.example.com:" + port + "/ok"}, "handshake_headers_too_large"},
		{Route{"WS", "wss://example.com:" + port + "/extension"}, "unsupported_websocket_extensions"},
		{Route{"WS", "wss://hostname-mismatch.test:" + port + "/ok"}, "upstream_failure"},
	}
	routes := []Route{good}
	for _, tc := range cases {
		routes = append(routes, tc.route)
	}
	proxy, err := New(routes, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	proxy.wsDialer.TLSClientConfig = origin.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	proxy.wsDialer.Proxy = func(req *http.Request) (*url.URL, error) {
		if req.URL.Scheme != "https" {
			t.Errorf("proxy selection scheme = %q; want https", req.URL.Scheme)
		}
		return proxyURL, nil
	}
	natsURL := startNATS(t, 0)
	subscribeReplica(t, natsURL, proxy)
	client := connect(t, natsURL)
	sub := openStream(t, client, subjectFor(t, good), nil)
	if ack := nextReply(t, sub); ack.Header.Get(StatusHeader) != "101" {
		t.Fatalf("proxied WSS open failed: %+v", ack)
	}
	assertFrame(t, nextReply(t, sub), "text", []byte("greeting"))
	for _, tc := range cases {
		t.Run(tc.route.URL, func(t *testing.T) {
			reply, err := client.Request(subjectFor(t, tc.route), nil, 3*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if reply.Header.Get(StatusHeader) != "502" || reply.Header.Get(ErrorHeader) != tc.failure || reply.Header.Get(SessionHeader) != "" {
				t.Fatalf("unexpected open reply: %+v; want 502 %s with no session", reply, tc.failure)
			}
		})
	}
}

func TestReadWebSocketPayloadBoundsDecodedBytes(t *testing.T) {
	const limit = 32
	exact := strings.Repeat("a", limit)
	if data, err := readWebSocketPayload(strings.NewReader(exact), limit); err != nil || string(data) != exact {
		t.Fatalf("exact-limit decoded payload = %q, err = %v", data, err)
	}
	input := strings.NewReader(strings.Repeat("a", 4096))
	if data, err := readWebSocketPayload(input, limit); !errors.Is(err, websocket.ErrReadLimit) || data != nil || input.Len() != 4096-limit-1 {
		t.Fatalf("oversized decoded payload length = %d, err = %v, unread bytes = %d", len(data), err, input.Len())
	}
}
