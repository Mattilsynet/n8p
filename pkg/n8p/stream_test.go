package n8p

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestSSEStreamingAndCancellation(t *testing.T) {
	const timeout = 300 * time.Millisecond
	const firstEvent = "id: 42\ndata: first\n\n"
	const secondEvent = "id: 43\ndata: second\n\n"
	releaseFirst := make(chan struct{})
	releaseSecond := make(chan struct{})
	upstreamCanceled := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Accept") != "text/event-stream" {
			_, _ = io.WriteString(w, "unary response")
			return
		}
		w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.(http.Flusher).Flush()
		if r.Header.Get("X-Test-Mode") == "cancel" {
			<-r.Context().Done()
			close(upstreamCanceled)
			return
		}
		select {
		case <-releaseFirst:
			_, _ = io.WriteString(w, firstEvent)
			w.(http.Flusher).Flush()
		case <-r.Context().Done():
			return
		}
		select {
		case <-releaseSecond:
			_, _ = io.WriteString(w, secondEvent)
			w.(http.Flusher).Flush()
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(upstream.Close)
	natsURL := startNATS(t, 0)
	route := Route{"GET", upstream.URL + "/events"}
	startReplica(t, natsURL, timeout, route)
	client := connect(t, natsURL, nats.CustomInboxPrefix(InboxPrefix))
	subject := subjectFor(t, route)

	sub := openStream(t, client, subject, nats.Header{"Accept": {"text/event-stream"}})
	start := nextReply(t, sub)
	if start.Header.Get(StatusHeader) != "200" || start.Header.Get(StreamHeader) != "sse" ||
		start.Header.Get("Content-Type") != "text/event-stream; charset=utf-8" || len(start.Data) != 0 {
		t.Fatalf("unexpected SSE start: %+v", start)
	}
	if session := start.Header.Get(SessionHeader); !strings.HasPrefix(session, "n8p.session.sse.") {
		t.Fatalf("missing SSE session subject: %q", session)
	}
	// An open SSE response should not block other requests on the same route.
	unary, err := client.Request(subject, nil, time.Second)
	if err != nil || string(unary.Data) != "unary response" || unary.Header.Get(StreamHeader) != "" {
		t.Fatalf("unary request while SSE open: %v, %v", unary, err)
	}
	cancelSub := openStream(t, client, subject, nats.Header{
		"Accept": {"text/event-stream"}, "X-Test-Mode": {"cancel"},
	})
	toCancel := nextReply(t, cancelSub).Header.Get(SessionHeader)
	if err := client.Publish(toCancel, nil); err != nil {
		t.Fatal(err)
	}
	if end := nextReply(t, cancelSub); end.Header.Get(StreamHeader) != "end" || end.Header.Get(ErrorHeader) != "" {
		t.Fatalf("unexpected cancellation reply: %+v", end)
	}
	select {
	case <-upstreamCanceled:
	case <-time.After(time.Second):
		t.Fatal("upstream SSE request was not canceled")
	}

	// Deliver the first event only after the HTTP opening timeout has elapsed.
	<-time.After(timeout + 25*time.Millisecond)
	close(releaseFirst)
	var data strings.Builder
	for data.Len() < len(firstEvent) {
		msg := nextReply(t, sub)
		if msg.Header.Get(StreamHeader) == "end" {
			t.Fatalf("stream ended before first event: %+v", msg)
		}
		data.Write(msg.Data)
	}
	if data.String() != firstEvent {
		t.Fatalf("first SSE event = %q; want %q", data.String(), firstEvent)
	}
	close(releaseSecond)
	for {
		msg := nextReply(t, sub)
		if msg.Header.Get(StreamHeader) == "end" {
			if msg.Header.Get(ErrorHeader) != "" || len(msg.Data) != 0 {
				t.Fatalf("unexpected SSE end: %+v", msg)
			}
			break
		}
		data.Write(msg.Data)
	}
	if want := firstEvent + secondEvent; data.String() != want {
		t.Fatalf("SSE data = %q; want %q", data.String(), want)
	}
}

func TestSSEUnexpectedEOF(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Length", "1000")
		_, _ = io.WriteString(w, "data: truncated")
	}))
	t.Cleanup(upstream.Close)
	url := startNATS(t, 0)
	route := Route{"GET", upstream.URL}
	startReplica(t, url, time.Second, route)
	sub := openStream(t, connect(t, url), subjectFor(t, route), nil)
	if msg := nextReply(t, sub); msg.Header.Get(StreamHeader) != "sse" {
		t.Fatalf("expected SSE start, got %+v", msg)
	}
	for {
		msg := nextReply(t, sub)
		if msg.Header.Get(StreamHeader) == "end" {
			if msg.Header.Get(ErrorHeader) != "upstream_failure" {
				t.Fatalf("unexpected SSE end: %+v", msg)
			}
			break
		}
	}
}

func openStream(t testing.TB, nc *nats.Conn, subject string, header nats.Header) *nats.Subscription {
	t.Helper()
	inbox := nc.NewInbox()
	sub, err := nc.SubscribeSync(inbox)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := nc.PublishMsg(&nats.Msg{Subject: subject, Reply: inbox, Header: header}); err != nil {
		t.Fatal(err)
	}
	return sub
}

func nextReply(t testing.TB, sub *nats.Subscription) *nats.Msg {
	t.Helper()
	msg, err := sub.NextMsg(2 * time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return msg
}
