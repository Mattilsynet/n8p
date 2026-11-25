package n8p

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mattilsynet/n8p/pkg/msgcrypto"
	"github.com/nats-io/nats.go"
)

func TestEncryptedRoundTrip(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		if string(body) != "hello" {
			t.Errorf("upstream body %q, want plaintext", body)
		}
		if r.Header.Get(CryptoFromHeader) != "" {
			t.Errorf("crypto header leaked upstream: %q", r.Header.Get(CryptoFromHeader))
		}
		if r.Header.Get("X-Test") != "example" {
			t.Errorf("end-to-end header missing: %v", r.Header)
		}
		w.Header().Set("X-Reply", "echo")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(body)
	}))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	clientKey := testKey(t)
	route := Route{Method: "POST", URL: upstream.URL + "/echo"}
	url := startNATS(t, 0)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route}, WithCryptoKey(serverKey))
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	reply := encryptedRequest(t, client, subjectFor(t, route), clientKey, serverKey, []byte("hello"),
		http.Header{"X-Test": {"example"}})
	if got := reply.Header.Get(StatusHeader); got != "201" {
		t.Fatalf("status %q, want 201 (headers %v)", got, reply.Header)
	}
	if got := reply.Header.Get("X-Reply"); got != "echo" {
		t.Fatalf("X-Reply %q, want echo", got)
	}
	if got := string(openReply(t, clientKey, serverKey, reply)); got != "hello" {
		t.Fatalf("reply body %q, want hello", got)
	}
	if calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", calls.Load())
	}
}

func TestPlaintextAllowedWhenEncryptionOptional(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("plain"))
	}))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	url := startNATS(t, 0)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route}, WithCryptoKey(serverKey))
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	reply, err := client.RequestMsg(&nats.Msg{Subject: subjectFor(t, route)}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := reply.Header.Get(StatusHeader); got != "200" {
		t.Fatalf("status %q, want 200", got)
	}
	if got := reply.Header.Get(CryptoHintHeader); got != "" {
		t.Fatalf("plaintext reply was marked encrypted: %q", got)
	}
	if got := string(reply.Data); got != "plain" {
		t.Fatalf("body %q, want plain", got)
	}
}

func TestEncryptedRequestWithoutServerKey(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	clientKey := testKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	url := startNATS(t, 0)
	startReplica(t, url, 2*time.Second, route)
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	reply := encryptedRequest(t, client, subjectFor(t, route), clientKey, serverKey, nil, nil)
	if got := reply.Header.Get(StatusHeader); got != "502" {
		t.Fatalf("status %q, want 502", got)
	}
	if got := reply.Header.Get(ErrorHeader); got != "encryption_not_configured" {
		t.Fatalf("error %q, want encryption_not_configured", got)
	}
	if got := reply.Header.Get(CryptoHintHeader); got != "" {
		t.Fatalf("plaintext error was marked encrypted: %q", got)
	}
	if calls.Load() != 0 {
		t.Fatal("ciphertext reached the upstream")
	}
}

func TestRequireEncryptionRejectsPlaintext(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("plaintext request reached the upstream")
	}))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	url := startNATS(t, 0)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route},
		WithCryptoKey(serverKey), WithRequireEncryption())
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	reply, err := client.RequestMsg(&nats.Msg{Subject: subjectFor(t, route)}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := reply.Header.Get(StatusHeader); got != "400" {
		t.Fatalf("status %q, want 400", got)
	}
	if got := reply.Header.Get(ErrorHeader); got != "encryption_required" {
		t.Fatalf("error %q, want encryption_required", got)
	}
}

func TestTamperedCiphertext(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	clientKey := testKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	url := startNATS(t, 0)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route}, WithCryptoKey(serverKey))
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	sealed, err := clientKey.Seal([]byte("secret"), serverKey.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	sealed[len(sealed)-1] ^= 0xff
	reply, err := client.RequestMsg(&nats.Msg{
		Subject: subjectFor(t, route),
		Header:  nats.Header{CryptoFromHeader: {clientKey.PublicKey()}},
		Data:    sealed,
	}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := reply.Header.Get(StatusHeader); got != "400" {
		t.Fatalf("status %q, want 400", got)
	}
	if got := string(openReply(t, clientKey, serverKey, reply)); got != "" {
		t.Fatalf("error body %q, want empty", got)
	}
	if got := reply.Header.Get(ErrorHeader); got != "decrypt_failed" {
		t.Fatalf("error %q, want decrypt_failed", got)
	}
	if calls.Load() != 0 {
		t.Fatal("tampered request reached the upstream")
	}
}

func TestUntrustedSender(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("untrusted request reached the upstream")
	}))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	clientKey := testKey(t)
	trusted := testKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	url := startNATS(t, 0)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route},
		WithCryptoKey(serverKey), WithTrustedClients(trusted.PublicKey()))
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))
	subject := subjectFor(t, route)

	reply := encryptedRequest(t, client, subject, clientKey, serverKey, nil, nil)
	if got := reply.Header.Get(StatusHeader); got != "403" {
		t.Fatalf("status %q, want 403", got)
	}
	if got := reply.Header.Get(ErrorHeader); got != "untrusted_sender" {
		t.Fatalf("error %q, want untrusted_sender", got)
	}

	// An allowlist implies encryption; plaintext must not bypass it.
	reply, err := client.RequestMsg(&nats.Msg{Subject: subject}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := reply.Header.Get(ErrorHeader); got != "encryption_required" {
		t.Fatalf("plaintext error %q, want encryption_required", got)
	}
}

func TestTrustedSenderAllowed(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	clientKey := testKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	url := startNATS(t, 0)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route},
		WithCryptoKey(serverKey), WithTrustedClients(clientKey.PublicKey()))
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	reply := encryptedRequest(t, client, subjectFor(t, route), clientKey, serverKey, nil, nil)
	if got := string(openReply(t, clientKey, serverKey, reply)); got != "ok" {
		t.Fatalf("reply body %q, want ok", got)
	}
}

func TestEncryptedSSEFailsClosed(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	clientKey := testKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/events"}
	url := startNATS(t, 0)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route}, WithCryptoKey(serverKey))
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	reply := encryptedRequest(t, client, subjectFor(t, route), clientKey, serverKey, nil, nil)
	if got := reply.Header.Get(StatusHeader); got != "502" {
		t.Fatalf("status %q, want 502", got)
	}
	if got := reply.Header.Get(SessionHeader); got != "" {
		t.Fatalf("encrypted request opened a session: %q", got)
	}
	if got := reply.Header.Get(ErrorHeader); got != "streaming_not_encrypted" {
		t.Fatalf("error %q, want streaming_not_encrypted", got)
	}
	_ = openReply(t, clientKey, serverKey, reply)
}

func TestEncryptedWebSocketRejected(t *testing.T) {
	serverKey := testKey(t)
	clientKey := testKey(t)
	route := Route{Method: "ws", URL: "ws://127.0.0.1:1/"}
	url := startNATS(t, 0)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route}, WithCryptoKey(serverKey))
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	sealed, err := clientKey.Seal(nil, serverKey.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	reply, err := client.RequestMsg(&nats.Msg{
		Subject: subjectFor(t, route),
		Header:  nats.Header{CryptoFromHeader: {clientKey.PublicKey()}},
		Data:    sealed,
	}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if got := reply.Header.Get(StatusHeader); got != "400" {
		t.Fatalf("status %q, want 400", got)
	}
	if got := reply.Header.Get(ErrorHeader); got != "encryption_unsupported_for_streams" {
		t.Fatalf("error %q, want encryption_unsupported_for_streams", got)
	}
}

func TestSealedReplyMaxPayloadFallback(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte("a"), 2048))
	}))
	t.Cleanup(upstream.Close)

	serverKey := testKey(t)
	clientKey := testKey(t)
	route := Route{Method: "GET", URL: upstream.URL + "/"}
	url := startNATS(t, 2048)
	startReplicaWithOptions(t, url, 2*time.Second, []Route{route}, WithCryptoKey(serverKey))
	client := connect(t, url, nats.CustomInboxPrefix(InboxPrefix))

	reply := encryptedRequest(t, client, subjectFor(t, route), clientKey, serverKey, nil, nil)
	if got := reply.Header.Get(StatusHeader); got != "502" {
		t.Fatalf("status %q, want 502 (headers %v)", got, reply.Header)
	}
	if got := reply.Header.Get(ErrorHeader); got != "response_too_large" {
		t.Fatalf("error %q, want response_too_large", got)
	}
	if got := string(openReply(t, clientKey, serverKey, reply)); got != "" {
		t.Fatalf("fallback body %q, want empty", got)
	}
}

func TestCryptoOptionValidation(t *testing.T) {
	routes := []Route{{Method: "GET", URL: "http://example.com/"}}
	if _, err := New(routes, time.Second, WithRequireEncryption()); err == nil {
		t.Fatal("requiring encryption without a key was accepted")
	}
	if _, err := New(routes, time.Second, WithCryptoKey(nil)); err == nil {
		t.Fatal("nil crypto key was accepted")
	}
	if _, err := New(routes, time.Second, WithTrustedClients("not-a-key")); err == nil {
		t.Fatal("invalid trusted client key was accepted")
	}
	if _, err := New(routes, time.Second, WithTrustedClients()); err == nil {
		t.Fatal("empty trusted client list was accepted")
	}
}

func startReplicaWithOptions(t testing.TB, url string, timeout time.Duration, routes []Route, opts ...Option) *Proxy {
	t.Helper()
	proxy, err := New(routes, timeout, opts...)
	if err != nil {
		t.Fatal(err)
	}
	subscribeReplica(t, url, proxy)
	return proxy
}

func encryptedRequest(t *testing.T, client *nats.Conn, subject string, clientKey, serverKey *msgcrypto.Key, body []byte, header http.Header) *nats.Msg {
	t.Helper()
	sealed, err := clientKey.Seal(body, serverKey.PublicKey())
	if err != nil {
		t.Fatal(err)
	}
	if header == nil {
		header = make(http.Header)
	}
	header.Set(CryptoFromHeader, clientKey.PublicKey())
	reply, err := client.RequestMsg(&nats.Msg{Subject: subject, Header: nats.Header(header), Data: sealed}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

func openReply(t *testing.T, clientKey, serverKey *msgcrypto.Key, reply *nats.Msg) []byte {
	t.Helper()
	if got := reply.Header.Get(CryptoHintHeader); got != "1" {
		t.Fatalf("reply is not marked encrypted (headers %v)", reply.Header)
	}
	body, err := clientKey.Open(reply.Data, serverKey.PublicKey())
	if err != nil {
		t.Fatalf("open reply: %v", err)
	}
	return body
}

func testKey(t *testing.T) *msgcrypto.Key {
	t.Helper()
	key, err := msgcrypto.Generate()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(key.Wipe)
	return key
}
