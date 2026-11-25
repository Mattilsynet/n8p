package n8pclient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Mattilsynet/n8p/pkg/n8p"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func TestTransportWithHTTPClient(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/unavailable" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.Method != "POST" || r.URL.RequestURI() != "/orders?limit=1" || r.Header.Get("X-Test") != "example" {
			t.Errorf("unexpected upstream request: %s %s headers=%v", r.Method, r.URL, r.Header)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
		}
		w.Header().Set("X-Reply", "echo")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	}))
	t.Cleanup(upstream.Close)
	post := Route{Method: "POST", URL: upstream.URL + "/orders?limit=1"}
	unavailable := Route{Method: "GET", URL: upstream.URL + "/unavailable"}
	missing := Route{Method: "GET", URL: upstream.URL + "/missing", SSE: true}
	nc := startTransportFixture(t, post, unavailable)
	transport, err := NewTransport(nc, post, unavailable, missing)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: time.Second}
	req, err := http.NewRequest("POST", post.URL, strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Test", "example")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || string(data) != "payload" || resp.StatusCode != 201 || resp.Header.Get("X-Reply") != "echo" {
		t.Fatalf("unexpected response: %s headers=%v data=%q, err=%v", resp.Status, resp.Header, data, err)
	}
	if resp, err := client.Post(upstream.URL+"/orders?limit=2", "text/plain", nil); !errors.Is(err, ErrRouteNotAllowed) {
		t.Fatalf("query override was not rejected: %v, %v", resp, err)
	}
	if resp, err := client.Get(unavailable.URL); err != nil {
		t.Fatalf("upstream HTTP 503 should be a valid response: %v", err)
	} else {
		resp.Body.Close()
		if resp.StatusCode != 503 || resp.Header.Get(n8p.ErrorHeader) != "" {
			t.Fatalf("unexpected upstream 503 response: %+v", resp)
		}
	}
	if _, err := client.Get(missing.URL); !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("expected NATS no-responders, got %v", err)
	}
}

func TestTransportSSEReadAndCancel(t *testing.T) {
	const event = "data: example\n\n"
	stopped := make(chan struct{}, 2)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.(http.Flusher).Flush()
		_, _ = io.WriteString(w, event)
		w.(http.Flusher).Flush()
		if r.URL.Path != "/finite" {
			<-r.Context().Done()
			stopped <- struct{}{}
		}
	}))
	t.Cleanup(upstream.Close)
	finite := Route{Method: "GET", URL: upstream.URL + "/finite", SSE: true}
	ongoing := Route{Method: "GET", URL: upstream.URL + "/ongoing", SSE: true}
	nc := startTransportFixture(t, finite, ongoing)
	transport, err := NewTransport(nc, finite, ongoing)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: 2 * time.Second}
	resp, err := client.Get(finite.URL)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || string(data) != event || resp.ContentLength != -1 {
		t.Fatalf("unexpected finite stream: %q, err=%v, length=%d", data, err, resp.ContentLength)
	}
	for _, closeBody := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ongoing.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, len(event))
		if _, err := io.ReadFull(resp.Body, buf); err != nil || string(buf) != event {
			resp.Body.Close()
			t.Fatalf("unexpected open stream: %q, err=%v", buf, err)
		}
		if closeBody {
			if err := resp.Body.Close(); err != nil {
				t.Fatal(err)
			}
		} else {
			cancel()
		}
		select {
		case <-stopped:
		case <-time.After(time.Second):
			t.Fatal("client did not cancel the upstream SSE request")
		}
		resp.Body.Close()
		cancel()
	}
}

func startTransportFixture(t *testing.T, routes ...Route) *nats.Conn {
	return startTransportFixtureWithOptions(t, 0, nil, routes...)
}

func startTransportFixtureWithOptions(t *testing.T, maxPayload int32, opts []n8p.Option, routes ...Route) *nats.Conn {
	t.Helper()
	ns, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoSigs: true, MaxPayload: maxPayload})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(func() { ns.Shutdown(); ns.WaitForShutdown() })
	if !ns.ReadyForConnections(2 * time.Second) {
		t.Fatal("NATS failed to start")
	}
	connect := func() *nats.Conn {
		nc, err := nats.Connect(ns.ClientURL(), nats.CustomInboxPrefix(n8p.InboxPrefix))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(nc.Close)
		return nc
	}
	daemon := connect()
	var configured []n8p.Route
	for _, route := range routes {
		configured = append(configured, n8p.Route{Method: route.Method, URL: route.URL})
	}
	proxy, err := n8p.New(configured, time.Second, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(proxy.StopHTTPWorkers)
	t.Cleanup(proxy.StopStreams)
	if err := proxy.Subscribe(daemon); err != nil {
		t.Fatal(err)
	}
	if err := daemon.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
	return connect()
}
