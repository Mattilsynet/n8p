package n8p

import (
	"bytes"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func TestUnknownHTTPBodyBounds(t *testing.T) {
	p := newResponseBuffers()
	for _, limit := range []int{0, 257, 1 << 10, 16 << 10, 64 << 10, maxResponseBody} {
		for _, size := range []int{max(0, limit-1), limit, limit + 1} {
			want := bytes.Repeat([]byte{'a'}, size)
			got, err := readUnknownHTTPBody(bytes.NewReader(want), limit, p)
			if size > limit {
				if got != nil || !errors.Is(err, errHTTPResponseTooLarge) {
					t.Fatalf("limit=%d size=%d: got %d bytes, %v; want oversized error", limit, size, len(got), err)
				}
				continue
			}
			if err != nil || !bytes.Equal(got, want) || cap(got) > limit {
				t.Fatalf("limit=%d size=%d: got %d bytes (cap %d), %v", limit, size, len(got), cap(got), err)
			}
			p.put(got)
		}
	}
}

type responseTestReader struct {
	data string
	err  error
}

func (r responseTestReader) Read(b []byte) (int, error) { return copy(b, r.data), r.err }

func TestUnknownHTTPBodyReadErrors(t *testing.T) {
	readErr := errors.New("upstream failed")
	p := newResponseBuffers()
	if got, err := readUnknownHTTPBody(responseTestReader{"partial", readErr}, 2048, p); got != nil || !errors.Is(err, readErr) {
		t.Fatalf("trailing read error lost: %q, %v", got, err)
	}
	if got, err := readUnknownHTTPBody(responseTestReader{}, 2048, p); got != nil || !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("empty reads did not stop: %q, %v", got, err)
	}
	if got, err := readUnknownHTTPBody(responseTestReader{"final", io.EOF}, 2048, p); string(got) != "final" || err != nil {
		t.Fatalf("bytes returned with EOF were lost: %q, %v", got, err)
	} else {
		p.put(got)
	}
}

func TestResponseBuffersClearAndBoundIdle(t *testing.T) {
	p := newResponseBuffers()
	for i, size := range responseBufferSizes {
		buf := bytes.Repeat([]byte{0xff}, size)
		p.put(buf[:1]) // A reader may have used even the unpublished tail as scratch.
		if got := p.take(size); !bytes.Equal(got, make([]byte, size)) {
			t.Fatalf("%d-byte buffer was not fully cleared", size)
		}
		for range idleBuffersPerSize + 1 {
			p.put(make([]byte, size))
		}
		if got := len(p.idle[i]); got != idleBuffersPerSize {
			t.Fatalf("retained %d buffers of size %d, want %d", got, size, idleBuffersPerSize)
		}
	}
	p.put(make([]byte, 128<<10))
	for i := range p.idle {
		if got := len(p.idle[i]); got != idleBuffersPerSize {
			t.Fatalf("large buffer unexpectedly retained: class %d, count %d", i, got)
		}
	}
}

func TestParallelChunkedRepliesKeepTheirBytes(t *testing.T) {
	const size = 64 << 10
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.(http.Flusher).Flush() // Force unknown Content-Length.
		_, _ = io.WriteString(w, strings.Repeat(r.Header.Get("X-Test-Byte"), size))
	}))
	t.Cleanup(upstream.Close)
	url := startNATS(t, 0)
	route := Route{"GET", upstream.URL}
	p, err := New([]Route{route}, 2*time.Second, WithRouteConcurrency(route, 4))
	if err != nil {
		t.Fatal(err)
	}
	subscribeReplica(t, url, p)
	client := connect(t, url)
	subject := subjectFor(t, route)
	var callers sync.WaitGroup
	for lane := range 8 {
		callers.Go(func() {
			for i := range 8 {
				tag := byte('a' + (i*8+lane)%26)
				reply, err := client.RequestMsg(&nats.Msg{
					Subject: subject, Header: nats.Header{"X-Test-Byte": {string(tag)}},
				}, 2*time.Second)
				if err != nil || !bytes.Equal(reply.Data, bytes.Repeat([]byte{tag}, size)) {
					t.Errorf("unexpected chunked reply for %q: %v", tag, err)
					return
				}
			}
		})
	}
	callers.Wait()
}
