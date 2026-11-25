package n8p

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestHTTPWorkersConcurrentAdmissionAndDrain(t *testing.T) {
	const workers = 2
	entered := make(chan struct{}, workers)
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-release:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(upstream.Close)
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	url := startNATS(t, 0)
	route := Route{"GET", upstream.URL}
	p, err := New([]Route{route}, 5*time.Second, WithRouteConcurrency(route, workers))
	if err != nil {
		t.Fatal(err)
	}
	subscribeReplica(t, url, p)
	client := connect(t, url)
	subject := subjectFor(t, route)
	inbox := client.NewInbox()
	replies, err := client.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	for range workers {
		if err := client.PublishRequest(subject, inbox, nil); err != nil {
			t.Fatal(err)
		}
	}
	for range workers {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("requests didn't reach two workers concurrently")
		}
	}
	for range httpQueueMessages {
		if err := client.PublishRequest(subject, inbox, nil); err != nil {
			t.Fatal(err)
		}
	}
	reply, err := client.Request(subject, nil, time.Second)
	if err != nil || reply.Header.Get(StatusHeader) != "503" || reply.Header.Get(ErrorHeader) != "overloaded" {
		t.Fatalf("expected fail-fast HTTP overload reply, got %v, %v", reply, err)
	}
	unblock()
	p.StopHTTPWorkers()
	for range workers + httpQueueMessages {
		if reply := nextReply(t, replies); reply.Header.Get(StatusHeader) != "204" {
			t.Fatalf("accepted job did not drain successfully: %+v", reply)
		}
	}
	reply, err = client.Request(subject, nil, time.Second)
	if err != nil || reply.Header.Get(ErrorHeader) != "shutting_down" {
		t.Fatalf("expected no new admission after shutdown, got %v, %v", reply, err)
	}
}

func TestRouteConcurrencyValidation(t *testing.T) {
	route := Route{"GET", "http://example.test/"}
	ws := Route{"WS", "wss://example.test/"}
	for _, option := range []Option{
		WithRouteConcurrency(route, 0), WithRouteConcurrency(route, maxRouteWorkers+1),
		WithRouteConcurrency(Route{"GET", "http://other.test/"}, 2), WithRouteConcurrency(ws, 2),
	} {
		if _, err := New([]Route{route, ws}, time.Second, option); err == nil {
			t.Error("invalid route concurrency accepted")
		}
	}
}
