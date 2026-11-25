package n8p

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func TestRequestReplyAcrossReplicas(t *testing.T) {
	var calls atomic.Int32
	payload := []byte{0x00, 0x7f, 0xff}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(body, payload) || r.Method != "POST" || r.URL.RequestURI() != "/v1/items?fixed=1" {
			t.Errorf("unexpected HTTP request: %s %s body=%x, err=%v", r.Method, r.URL, body, err)
		}
		if r.Host == "other.example.com" || r.Header.Get("Nats-Test") != "" || r.Header.Get("X-H8s-Original-Path") != "" || r.Header.Get("X-Hop") != "" || r.Header.Get("Content-Type") != "application/octet-stream" {
			t.Errorf("incorrect HTTP headers: Host=%s %+v", r.Host, r.Header)
		}
		w.Header().Add("Set-Cookie", "a=1")
		w.Header().Add("Set-Cookie", "b=2")
		w.Header().Set("Connection", "X-Hop")
		w.Header().Set("X-Hop", "ignored")
		w.Header().Set(StatusHeader, "999")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	}))
	t.Cleanup(upstream.Close)

	url := startNATS(t, 0)
	route := Route{"POST", upstream.URL + "/v1/items?fixed=1"}
	startReplica(t, url, time.Second, route)
	startReplica(t, url, time.Second, route)
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))
	subject := subjectFor(t, route)

	const requests = 12
	for range requests {
		reply, err := client.RequestMsg(&nats.Msg{
			Subject: subject,
			Data:    payload,
			Header: nats.Header{
				"Content-Type": {"application/octet-stream"}, "host": {"other.example.com"},
				"Connection": {"X-Hop"}, "x-hop": {"ignored"}, "Nats-Test": {"ignored"},
				"X-H8s-Original-Path": {"/different"},
			},
		}, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(reply.Subject, InboxPrefix+".") || reply.Header.Get(StatusHeader) != "201" || !bytes.Equal(reply.Data, payload) || len(reply.Header.Values("Set-Cookie")) != 2 || reply.Header.Get("X-Hop") != "" {
			t.Fatalf("unexpected NATS reply: %+v", reply)
		}
	}
	if _, err := client.Request(subject+".unconfigured", nil, time.Second); !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("unconfigured route error = %v; want ErrNoResponders", err)
	}
	if err := client.Publish(subject, payload); err != nil {
		t.Fatal(err)
	}
	if err := client.PublishRequest(subject, "other.reply", payload); err != nil {
		t.Fatal(err)
	}

	// Retain the subscription after the first reply so a second replica doing
	// the same work cannot be hidden by NATS's single-reply request helper.
	inbox := nats.NewInbox()
	sub, err := client.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.PublishMsg(&nats.Msg{
		Subject: subject, Reply: inbox, Data: payload,
		Header: nats.Header{"Content-Type": {"application/octet-stream"}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.NextMsg(time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := sub.NextMsg(100 * time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
		t.Fatalf("expected no second reply, got err=%v", err)
	}
	if calls.Load() != requests+1 {
		t.Fatalf("HTTP calls = %d; want %d", calls.Load(), requests+1)
	}
}

func TestUpstreamStatusesAndFailures(t *testing.T) {
	var redirected atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/unavailable":
			w.WriteHeader(http.StatusServiceUnavailable) // Empty body must not look like NATS no-responders.
		case "/redirect":
			w.Header().Set("Location", "/destination")
			w.WriteHeader(http.StatusFound)
		case "/timeout":
			<-r.Context().Done()
		case "/big-body":
			_, _ = io.WriteString(w, strings.Repeat("a", 257))
		case "/big-chunked":
			w.(http.Flusher).Flush()
			_, _ = io.WriteString(w, strings.Repeat("a", 257))
		case "/big-declared":
			w.Header().Set("Content-Length", "1000")
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case "/truncated":
			w.Header().Set("Content-Length", "10")
			_, _ = io.WriteString(w, "short")
		case "/head":
			w.Header().Set("Content-Length", "1000")
			w.WriteHeader(http.StatusOK)
		case "/big-headers":
			w.Header().Set("X-Big", strings.Repeat("a", 257))
			w.WriteHeader(http.StatusOK)
		case "/destination":
			redirected.Store(true)
		}
	}))
	t.Cleanup(upstream.Close)

	url := startNATS(t, 256)
	cases := []struct{ path, status, failure string }{
		{"/unavailable", "503", ""}, {"/redirect", "302", ""}, {"/timeout", "504", "upstream_timeout"},
		{"/big-body", "502", "response_too_large"}, {"/big-chunked", "502", "response_too_large"},
		{"/big-headers", "502", "response_too_large"},
		{"/big-declared", "502", "response_too_large"}, {"/truncated", "502", "upstream_failure"},
	}
	var routes []Route
	for _, tc := range cases {
		routes = append(routes, Route{"GET", upstream.URL + tc.path})
	}
	head := Route{"HEAD", upstream.URL + "/head"}
	routes = append(routes, head)
	startReplica(t, url, 200*time.Millisecond, routes...)
	client := connect(t, url)
	for i, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			reply, err := client.Request(subjectFor(t, routes[i]), nil, 2*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			if reply.Header.Get(StatusHeader) != tc.status || reply.Header.Get(ErrorHeader) != tc.failure {
				t.Fatalf("headers = %v; want status %s and error %q", reply.Header, tc.status, tc.failure)
			}
			if tc.path == "/redirect" && reply.Header.Get("Location") != "/destination" {
				t.Fatal("missing Location in redirect response")
			}
		})
	}
	if redirected.Load() {
		t.Error("followed redirect to non-allowlisted endpoint")
	}
	if reply, err := client.Request(subjectFor(t, head), nil, time.Second); err != nil || reply.Header.Get(StatusHeader) != "200" || len(reply.Data) != 0 {
		t.Fatalf("HEAD representation length should not count against the body limit: %v, %v", reply, err)
	}
}

func startNATS(t testing.TB, maxPayload int32) string {
	t.Helper()
	ns, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoSigs: true, MaxPayload: maxPayload})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(func() {
		ns.Shutdown()
		ns.WaitForShutdown()
	})
	if !ns.ReadyForConnections(2 * time.Second) {
		t.Fatal("NATS server not ready")
	}
	return ns.ClientURL()
}

func connect(t testing.TB, url string, opts ...nats.Option) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(url, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func startReplica(t testing.TB, url string, timeout time.Duration, routes ...Route) *Proxy {
	t.Helper()
	proxy, err := New(routes, timeout)
	if err != nil {
		t.Fatal(err)
	}
	subscribeReplica(t, url, proxy)
	return proxy
}

func subscribeReplica(t testing.TB, url string, proxy *Proxy) {
	t.Helper()
	t.Cleanup(proxy.client.CloseIdleConnections)
	nc := connect(t, url, nats.Name(DaemonName), nats.CustomInboxPrefix(InboxPrefix))
	t.Cleanup(proxy.StopHTTPWorkers)
	t.Cleanup(proxy.StopStreams)
	if err := proxy.Subscribe(nc); err != nil {
		t.Fatal(err)
	}
	if err := nc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}
}

func subjectFor(t testing.TB, route Route) string {
	t.Helper()
	subject, err := RequestSubject(route.Method, route.URL)
	if err != nil {
		t.Fatal(err)
	}
	return subject
}
