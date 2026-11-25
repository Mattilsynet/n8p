package n8p

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
)

func TestWSSSessionsAcrossReplicas(t *testing.T) {
	var accepted atomic.Int32
	pongs := make(chan string, 2)
	callerClose := make(chan string, 2)
	upgrader := websocket.Upgrader{Subprotocols: []string{"echo"}}
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RequestURI() != "/socket?configured=1" || r.Header.Get("Origin") != "https://"+r.Host {
			t.Errorf("unexpected WebSocket target: %s %s Origin=%q", r.Host, r.URL, r.Header.Get("Origin"))
		}
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Errorf("upstream upgrade: %v", err)
			return
		}
		defer ws.Close()
		accepted.Add(1)
		tag := r.Header.Get("X-Test-Tag")
		ws.SetPongHandler(func(payload string) error {
			pongs <- payload
			return nil
		})
		if err := ws.WriteControl(websocket.PingMessage, []byte(tag), time.Now().Add(time.Second)); err != nil {
			return
		}
		if err := ws.WriteMessage(websocket.TextMessage, []byte("hello "+tag)); err != nil {
			return
		}
		for {
			kind, data, err := ws.ReadMessage()
			if err != nil {
				if websocket.IsCloseError(err, websocket.CloseNormalClosure) {
					callerClose <- tag
				}
				return
			}
			if string(data) == "peer-close" {
				_ = ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseGoingAway, "bye"), time.Now().Add(time.Second))
				return
			}
			if err := ws.WriteMessage(kind, data); err != nil {
				return
			}
		}
	}))
	t.Cleanup(upstream.Close)
	url := startNATS(t, 0)
	route := Route{"WS", "wss" + strings.TrimPrefix(upstream.URL, "https") + "/socket?configured=1"}
	for range 2 {
		proxy, err := New([]Route{route}, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		proxy.wsDialer.TLSClientConfig = upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
		subscribeReplica(t, url, proxy)
	}
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))
	subject := subjectFor(t, route)
	open := func(tag string) (*nats.Subscription, string) {
		sub := openStream(t, client, subject, nats.Header{
			"Sec-WebSocket-Protocol": {"echo"}, "Sec-WebSocket-Key": {"caller-must-not-control-it"},
			"Origin": {"https://other.invalid"}, "X-Test-Tag": {tag},
		})
		ack := nextReply(t, sub)
		session := ack.Header.Get(SessionHeader)
		if ack.Header.Get(StatusHeader) != "101" || ack.Header.Get(StreamHeader) != "ws" ||
			ack.Header.Get("Sec-Websocket-Protocol") != "echo" || !strings.HasPrefix(session, "n8p.session.ws.") {
			t.Fatalf("unexpected WSS ack: %+v", ack)
		}
		assertFrame(t, nextReply(t, sub), "text", []byte("hello "+tag))
		return sub, session
	}
	first, firstSession := open("first")
	second, secondSession := open("second")
	if firstSession == secondSession {
		t.Fatal("sessions share an input subject")
	}

	// Writes only reach the replica/socket owning their session, not a random
	// queue member. Test binary and a zero-length text message concurrently.
	binary := []byte{0x00, 0x7f, 0xff}
	sendFrame(t, client, secondSession, "binary", binary)
	sendFrame(t, client, firstSession, "text", nil)
	assertFrame(t, nextReply(t, first), "text", nil)
	assertFrame(t, nextReply(t, second), "binary", binary)
	seenPongs := map[string]bool{}
	for range 2 {
		select {
		case tag := <-pongs:
			seenPongs[tag] = true
		case <-time.After(time.Second):
			t.Fatal("proxy didn't respond to upstream ping")
		}
	}
	if !seenPongs["first"] || !seenPongs["second"] {
		t.Fatalf("wrong pong payloads: %v", seenPongs)
	}
	sendFrame(t, client, firstSession, "close", nil)
	assertClose(t, nextReply(t, first), "1000", "", "")
	select {
	case tag := <-callerClose:
		if tag != "first" {
			t.Fatalf("closed wrong upstream session: %q", tag)
		}
	case <-time.After(time.Second):
		t.Fatal("upstream didn't receive the caller's close")
	}
	sendFrame(t, client, secondSession, "text", []byte("peer-close"))
	assertClose(t, nextReply(t, second), "1001", "bye", "")
	if got := accepted.Load(); got != 2 {
		t.Fatalf("upstream connections = %d; want one per open", got)
	}
}

func TestWebSocketPayloadLimitAndShutdown(t *testing.T) {
	upgrader := websocket.Upgrader{}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		if r.URL.Path == "/limit" {
			// The raw message fits; the encoded NATS frame header does not.
			_ = ws.WriteMessage(websocket.BinaryMessage, make([]byte, 500))
		}
		_, _, _ = ws.ReadMessage()
	}))
	t.Cleanup(upstream.Close)
	url := startNATS(t, 512)
	endpoint := "ws" + strings.TrimPrefix(upstream.URL, "http")
	limited := Route{"WS", endpoint + "/limit"}
	idle := Route{"WS", endpoint + "/idle"}
	proxy := startReplica(t, url, time.Second, limited, idle)
	client := connect(t, url)
	limitSub := openStream(t, client, subjectFor(t, limited), nil)
	if got := nextReply(t, limitSub).Header.Get(StatusHeader); got != "101" {
		t.Fatalf("limited WebSocket status = %q", got)
	}
	assertClose(t, nextReply(t, limitSub), "1009", "", "response_too_large")

	idleSub := openStream(t, client, subjectFor(t, idle), nil)
	if got := nextReply(t, idleSub).Header.Get(StatusHeader); got != "101" {
		t.Fatalf("idle WebSocket status = %q", got)
	}
	proxy.StopStreams()
	assertClose(t, nextReply(t, idleSub), "1001", "", "")
}

func TestWebSocketOpenFailures(t *testing.T) {
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/redirect" {
			t.Errorf("followed WebSocket redirect: %s", r.URL.Path)
		}
		w.Header().Set("Location", "/not-allowed")
		w.WriteHeader(http.StatusFound)
	}))
	t.Cleanup(plain.Close)
	tls := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("bypassed TLS certificate verification")
	}))
	t.Cleanup(tls.Close)
	redirect := Route{"WS", "ws" + strings.TrimPrefix(plain.URL, "http") + "/redirect"}
	untrusted := Route{"WS", "wss" + strings.TrimPrefix(tls.URL, "https")}
	url := startNATS(t, 0)
	startReplica(t, url, time.Second, redirect, untrusted)
	client := connect(t, url)
	for _, tc := range []struct {
		route        Route
		status, code string
	}{{redirect, "302", "websocket_handshake_failed"}, {untrusted, "502", "upstream_failure"}} {
		msg, err := client.Request(subjectFor(t, tc.route), nil, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if msg.Header.Get(StatusHeader) != tc.status || msg.Header.Get(ErrorHeader) != tc.code || msg.Header.Get(SessionHeader) != "" {
			t.Fatalf("unexpected WebSocket failure: %+v", msg)
		}
	}
}

func TestStopStreamsCancelsPendingWebSocketUpgrade(t *testing.T) {
	entered := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
	}))
	t.Cleanup(upstream.Close)
	url := startNATS(t, 0)
	route := Route{"WS", "ws" + strings.TrimPrefix(upstream.URL, "http")}
	proxy := startReplica(t, url, 5*time.Second, route)
	sub := openStream(t, connect(t, url), subjectFor(t, route), nil)
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream handshake didn't start")
	}
	stopped := make(chan struct{})
	go func() {
		proxy.StopStreams()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("stalled WebSocket upgrade blocked shutdown")
	}
	if reply := nextReply(t, sub); reply.Header.Get(StatusHeader) != "502" || reply.Header.Get(SessionHeader) != "" {
		t.Fatalf("unexpected canceled upgrade reply: %+v", reply)
	}
}

func sendFrame(t *testing.T, nc *nats.Conn, subject, kind string, data []byte) {
	t.Helper()
	if err := nc.PublishMsg(&nats.Msg{Subject: subject, Header: nats.Header{FrameHeader: {kind}}, Data: data}); err != nil {
		t.Fatal(err)
	}
}

func assertFrame(t *testing.T, msg *nats.Msg, kind string, data []byte) {
	t.Helper()
	if msg.Header.Get(FrameHeader) != kind || !bytes.Equal(msg.Data, data) {
		t.Fatalf("frame = %+v; want %s %x", msg, kind, data)
	}
}

func assertClose(t *testing.T, msg *nats.Msg, code, reason, failure string) {
	t.Helper()
	assertFrame(t, msg, "close", []byte(reason))
	if msg.Header.Get(CloseCodeHeader) != code || msg.Header.Get(ErrorHeader) != failure {
		t.Fatalf("close = %v; want code %s and error %q", msg.Header, code, failure)
	}
}
