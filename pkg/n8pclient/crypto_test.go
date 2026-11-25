package n8pclient

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mattilsynet/n8p/pkg/msgcrypto"
	"github.com/Mattilsynet/n8p/pkg/n8p"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

func TestEncryptedTransportRoundTrip(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		if string(body) != "payload" {
			t.Errorf("upstream body %q, want plaintext", body)
		}
		if r.Header.Get(n8p.CryptoFromHeader) != "" {
			t.Errorf("crypto header leaked upstream")
		}
		w.Header().Set("X-Reply", "echo")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	}))
	t.Cleanup(upstream.Close)

	serverKey := clientTestKey(t)
	clientKey := clientTestKey(t)
	route := Route{Method: "POST", URL: upstream.URL + "/echo"}
	nc := startTransportFixtureWithOptions(t, 0, []n8p.Option{n8p.WithCryptoKey(serverKey)}, route)
	transport, err := NewTransportWithCrypto(nc, CryptoConfig{Key: clientKey, Recipient: serverKey.PublicKey()}, route)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: time.Second}

	req, err := http.NewRequest("POST", route.URL, strings.NewReader("payload"))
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
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusCreated || string(data) != "payload" || resp.Header.Get("X-Reply") != "echo" {
		t.Fatalf("unexpected response: %s headers=%v data=%q", resp.Status, resp.Header, data)
	}
	if got := resp.Header.Get(n8p.CryptoHintHeader); got != "" {
		t.Fatalf("crypto hint leaked to the caller: %q", got)
	}
	if got := req.Header.Get(n8p.CryptoFromHeader); got != "" {
		t.Fatalf("RoundTrip mutated the caller's headers: %q", got)
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", calls.Load())
	}
}

func TestEncryptedTransportWrongPin(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(upstream.Close)

	serverKey := clientTestKey(t)
	clientKey := clientTestKey(t)
	wrong := clientTestKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	nc := startTransportFixtureWithOptions(t, 0, []n8p.Option{n8p.WithCryptoKey(serverKey)}, route)
	transport, err := NewTransportWithCrypto(nc, CryptoConfig{Key: clientKey, Recipient: wrong.PublicKey()}, route)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: time.Second}
	if resp, err := client.Get(route.URL); err == nil {
		resp.Body.Close()
		t.Fatal("reply sealed by the real server opened with the wrong pin")
	}
}

func TestEncryptedTransportAcceptsPlaintextError(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("sealed request reached an unconfigured upstream")
	}))
	t.Cleanup(upstream.Close)

	serverKey := clientTestKey(t)
	clientKey := clientTestKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	nc := startTransportFixture(t, route)
	transport, err := NewTransportWithCrypto(nc, CryptoConfig{Key: clientKey, Recipient: serverKey.PublicKey()}, route)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: time.Second}
	resp, err := client.Get(route.URL)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadGateway || resp.Header.Get(n8p.ErrorHeader) != "encryption_not_configured" {
		t.Fatalf("unexpected plaintext error reply: %s headers=%v", resp.Status, resp.Header)
	}
}

func TestEncryptedTransportRejectsPlaintextSuccess(t *testing.T) {
	route := Route{Method: "GET", URL: "http://example.com/"}
	nc := startBareNATS(t)
	subject, err := n8p.RequestSubject(route.Method, route.URL)
	if err != nil {
		t.Fatal(err)
	}
	sub, err := nc.Subscribe(subject, func(msg *nats.Msg) {
		_ = nc.PublishMsg(&nats.Msg{Subject: msg.Reply, Header: nats.Header{n8p.StatusHeader: {"200"}}, Data: []byte("plaintext")})
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := nc.FlushTimeout(time.Second); err != nil {
		t.Fatal(err)
	}

	serverKey := clientTestKey(t)
	clientKey := clientTestKey(t)
	transport, err := NewTransportWithCrypto(nc, CryptoConfig{Key: clientKey, Recipient: serverKey.PublicKey()}, route)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: time.Second}
	if resp, err := client.Get(route.URL); err == nil {
		resp.Body.Close()
		t.Fatal("a plaintext success reply was accepted by an encrypted transport")
	}
}

func TestEncryptedTransportMaxPayload(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(upstream.Close)

	serverKey := clientTestKey(t)
	clientKey := clientTestKey(t)
	route := Route{Method: "POST", URL: upstream.URL + "/"}
	nc := startTransportFixtureWithOptions(t, 2048, []n8p.Option{n8p.WithCryptoKey(serverKey)}, route)
	transport, err := NewTransportWithCrypto(nc, CryptoConfig{Key: clientKey, Recipient: serverKey.PublicKey()}, route)
	if err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: transport, Timeout: time.Second}
	body := strings.Repeat("a", 2020) // Sealing adds 44 bytes, over the 2048 cap.
	if _, err := client.Post(route.URL, "text/plain", strings.NewReader(body)); !errors.Is(err, nats.ErrMaxPayload) {
		t.Fatalf("got %v, want nats.ErrMaxPayload", err)
	}
}

func TestEncryptedTransportRejectsSSERoute(t *testing.T) {
	serverKey := clientTestKey(t)
	clientKey := clientTestKey(t)
	route := Route{Method: "GET", URL: "http://example.com/events", SSE: true}
	nc := startBareNATS(t)
	if _, err := NewTransportWithCrypto(nc, CryptoConfig{Key: clientKey, Recipient: serverKey.PublicKey()}, route); err == nil {
		t.Fatal("SSE route was accepted by an encrypted transport")
	}
}

func TestCryptoConfigValidation(t *testing.T) {
	serverKey := clientTestKey(t)
	clientKey := clientTestKey(t)
	route := Route{Method: "GET", URL: "http://example.com/"}
	nc := startBareNATS(t)

	if _, err := NewTransportWithCrypto(nc, CryptoConfig{Recipient: serverKey.PublicKey()}, route); err == nil {
		t.Fatal("missing client key was accepted")
	}
	if _, err := NewTransportWithCrypto(nc, CryptoConfig{Key: clientKey}, route); err == nil {
		t.Fatal("missing recipient was accepted")
	}
	if _, err := NewTransportWithCrypto(nc, CryptoConfig{Key: clientKey, Recipient: "not-a-key"}, route); err == nil {
		t.Fatal("invalid recipient was accepted")
	}
}

func startBareNATS(t *testing.T) *nats.Conn {
	t.Helper()
	ns, err := server.NewServer(&server.Options{Host: "127.0.0.1", Port: -1, NoSigs: true})
	if err != nil {
		t.Fatal(err)
	}
	go ns.Start()
	t.Cleanup(func() { ns.Shutdown(); ns.WaitForShutdown() })
	if !ns.ReadyForConnections(2 * time.Second) {
		t.Fatal("NATS failed to start")
	}
	nc, err := nats.Connect(ns.ClientURL(), nats.CustomInboxPrefix(n8p.InboxPrefix))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

func clientTestKey(t *testing.T) *msgcrypto.Key {
	t.Helper()
	key, err := msgcrypto.Generate()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Wipe)
	return key
}
