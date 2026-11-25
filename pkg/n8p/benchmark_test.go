package n8p

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
)

const benchmarkTimeout = 2 * time.Second

var errBenchmarkOverload = errors.New("route overloaded")

type responseFraming int

const (
	defaultFraming responseFraming = iota
	contentLengthFraming
	chunkedFraming
)

func BenchmarkHTTP(b *testing.B) {
	for _, tc := range []struct {
		name                  string
		size, lanes, replicas int
	}{
		{"Unary1KiB", 1 << 10, 1, 1},
		{"Unary64KiB", 64 << 10, 1, 1},
		{"Concurrent8Replicas1", 1 << 10, 8, 1},
		{"Concurrent8Replicas2", 1 << 10, 8, 2},
	} {
		b.Run(tc.name, func(b *testing.B) {
			benchmarkHTTPEcho(b, tc.size, tc.lanes, tc.replicas, 1, 1, false, defaultFraming)
		})
	}
}

func BenchmarkHTTPThroughput(b *testing.B) {
	cases := []struct{ replicas, lanes int }{
		{1, 1}, {1, 4}, {1, 16}, {1, 32}, {1, 64},
		{2, 4}, {2, 16}, {2, 32}, {2, 64},
		{4, 8}, {4, 16}, {4, 32}, {4, 64},
		{8, 8}, {8, 16}, {8, 32}, {8, 64},
		{16, 16}, {16, 32}, {16, 64},
		{24, 64}, {32, 64},
	}
	if os.Getenv("N8P_BENCH_WIDE") == "1" {
		// A wide window can overflow a replica's queue even at moderate
		// average load. Keep it opt-in and fail rather than count lost replies.
		cases = append(cases, []struct{ replicas, lanes int }{
			{8, 128}, {16, 128}, {16, 256}, {24, 128},
			{32, 128}, {32, 256}, {48, 128}, {48, 256}, {64, 256},
		}...)
	}
	for _, size := range []int{1 << 10, 64 << 10} {
		b.Run(fmt.Sprintf("%dKiB", size>>10), func(b *testing.B) {
			for _, tc := range cases {
				b.Run(fmt.Sprintf("R%d/C%d", tc.replicas, tc.lanes), func(b *testing.B) {
					// Use multiple requester connections to exercise broker I/O in
					// parallel. The larger windows are only tested with several
					// replicas so load can spread across their pending queues.
					benchmarkHTTPEcho(b, size, tc.lanes, tc.replicas, min(8, tc.lanes), 1, false, defaultFraming)
				})
			}
		})
	}
}

func BenchmarkHTTPWorkers(b *testing.B) {
	for _, size := range []int{1 << 10, 64 << 10} {
		for _, workers := range []int{1, 2, 4, 8, 16} {
			b.Run(fmt.Sprintf("%dKiB/W%d", size>>10, workers), func(b *testing.B) {
				benchmarkHTTPEcho(b, size, 32, 1, 8, workers, true, defaultFraming)
			})
		}
	}
}

func BenchmarkHTTPResponseFraming(b *testing.B) {
	b.Run("ContentLength64KiB", func(b *testing.B) {
		benchmarkHTTPEcho(b, 64<<10, 32, 1, 8, 4, false, contentLengthFraming)
	})
	b.Run("Chunked64KiB", func(b *testing.B) {
		benchmarkHTTPEcho(b, 64<<10, 32, 1, 8, 4, false, chunkedFraming)
	})
}

func benchmarkHTTPEcho(b *testing.B, size, lanes, replicas, requesterConns, workers int, measureTail bool, framing responseFraming) {
	b.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch framing {
		case contentLengthFraming:
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		case chunkedFraming:
			w.(http.Flusher).Flush()
		}
		_, _ = w.Write(body)
	}))
	b.Cleanup(upstream.Close)
	natsURL := startNATS(b, 0)
	route := Route{"POST", upstream.URL}
	for range replicas {
		if workers == 1 {
			startReplica(b, natsURL, benchmarkTimeout, route)
		} else {
			p, err := New([]Route{route}, benchmarkTimeout, WithRouteConcurrency(route, workers))
			if err != nil {
				b.Fatal(err)
			}
			subscribeReplica(b, natsURL, p)
		}
	}
	clients := make([]*nats.Conn, requesterConns)
	for i := range clients {
		clients[i] = connect(b, natsURL, nats.CustomInboxPrefix(InboxPrefix))
	}
	subject := subjectFor(b, route)
	payload := bytes.Repeat([]byte("x"), size)
	request := func(client *nats.Conn) error {
		msg, err := client.Request(subject, payload, benchmarkTimeout)
		if err != nil {
			return err
		}
		if msg.Header.Get(StatusHeader) == "503" && msg.Header.Get(ErrorHeader) == "overloaded" {
			return errBenchmarkOverload
		}
		if msg.Header.Get(StatusHeader) != "200" || len(msg.Data) != len(payload) {
			return fmt.Errorf("unexpected unary reply: headers=%v bytes=%d", msg.Header, len(msg.Data))
		}
		return nil
	}
	// Warm the NATS reply muxes and upstream HTTP connections.
	for i := range max(lanes, replicas) {
		if err := request(clients[i%len(clients)]); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	var latencies []time.Duration
	var overloads atomic.Int64
	if lanes == 1 {
		for b.Loop() {
			if err := request(clients[0]); err != nil {
				b.Fatal(err)
			}
		}
	} else {
		// Fixed lanes keep offered concurrency independent of GOMAXPROCS.
		var workers sync.WaitGroup
		if measureTail {
			latencies = make([]time.Duration, b.N)
		}
		b.ResetTimer()
		for lane := range lanes {
			client := clients[lane%len(clients)]
			workers.Go(func() {
				for i := lane; i < b.N; i += lanes {
					var start time.Time
					if measureTail {
						start = time.Now()
					}
					if err := request(client); err != nil {
						if measureTail && errors.Is(err, errBenchmarkOverload) {
							overloads.Add(1)
							continue
						}
						b.Error(err)
						return
					}
					if measureTail {
						latencies[i] = time.Since(start)
					}
				}
			})
		}
		workers.Wait()
		b.StopTimer()
	}
	completed := b.N - int(overloads.Load())
	if measureTail {
		slices.Sort(latencies)
		if completed > 0 {
			p99 := latencies[b.N-completed+(99*completed+99)/100-1]
			b.ReportMetric(float64(p99)/float64(time.Microsecond), "p99-us")
		}
		b.ReportMetric(float64(b.N-completed)/float64(b.N), "overloads/op")
		b.ReportMetric(float64(completed*len(payload))/b.Elapsed().Seconds()/1e6, "MB/s")
	}
	b.ReportMetric(float64(completed)/b.Elapsed().Seconds(), "req/s")
}

func BenchmarkSSE(b *testing.B) {
	b.Run("Event1KiB", func(b *testing.B) {
		const syntax = "data: \n\n"
		event := []byte("data: " + strings.Repeat("x", 1024-len(syntax)) + "\n\n")
		send := make(chan struct{}, 1)
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			flusher := w.(http.Flusher)
			flusher.Flush()
			for {
				select {
				case <-r.Context().Done():
					return
				case <-send:
					if _, err := w.Write(event); err != nil {
						return
					}
					flusher.Flush()
				}
			}
		}))
		b.Cleanup(upstream.Close)
		natsURL := startNATS(b, 0)
		route := Route{"GET", upstream.URL}
		startReplica(b, natsURL, benchmarkTimeout, route)
		client := connect(b, natsURL, nats.CustomInboxPrefix(InboxPrefix))
		sub := openStream(b, client, subjectFor(b, route), nats.Header{"Accept": {"text/event-stream"}})
		start := nextReply(b, sub)
		if start.Header.Get(StreamHeader) != "sse" {
			b.Fatalf("unexpected SSE start: %+v", start)
		}
		b.ReportAllocs()
		b.SetBytes(int64(len(event)))
		for b.Loop() {
			send <- struct{}{}
			received := 0
			for received < len(event) {
				msg := nextReply(b, sub)
				if len(msg.Data) == 0 {
					b.Fatalf("unexpected SSE reply: %+v", msg)
				}
				received += len(msg.Data)
			}
			if received != len(event) {
				b.Fatalf("received %d SSE bytes; want %d", received, len(event))
			}
		}
		if err := client.Publish(start.Header.Get(SessionHeader), nil); err != nil {
			b.Fatal(err)
		}
		if end := nextReply(b, sub); end.Header.Get(StreamHeader) != "end" {
			b.Fatalf("unexpected SSE end: %+v", end)
		}
	})
}

func BenchmarkWebSocket(b *testing.B) {
	for _, tc := range []struct {
		name   string
		frame  string
		size   int
		secure bool
	}{
		{"WSText1KiB", "text", 1 << 10, false},
		{"WSSText1KiB", "text", 1 << 10, true},
		{"WSSBinary64KiB", "binary", 64 << 10, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			upgrader := websocket.Upgrader{}
			upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				ws, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer ws.Close()
				for {
					kind, data, err := ws.ReadMessage()
					if err != nil {
						return
					}
					if err := ws.WriteMessage(kind, data); err != nil {
						return
					}
				}
			}))
			if tc.secure {
				upstream.StartTLS()
			} else {
				upstream.Start()
			}
			b.Cleanup(upstream.Close)
			natsURL := startNATS(b, 0)
			route := Route{"WS", "ws" + strings.TrimPrefix(upstream.URL, "http")}
			proxy, err := New([]Route{route}, benchmarkTimeout)
			if err != nil {
				b.Fatal(err)
			}
			if tc.secure {
				proxy.wsDialer.TLSClientConfig = upstream.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
			}
			subscribeReplica(b, natsURL, proxy)
			client := connect(b, natsURL, nats.CustomInboxPrefix(InboxPrefix))
			sub := openStream(b, client, subjectFor(b, route), nil)
			start := nextReply(b, sub)
			if start.Header.Get(StatusHeader) != "101" {
				b.Fatalf("unexpected WebSocket start: %+v", start)
			}
			session := start.Header.Get(SessionHeader)
			payload := bytes.Repeat([]byte("x"), tc.size)
			frame := &nats.Msg{Subject: session, Header: nats.Header{FrameHeader: {tc.frame}}, Data: payload}
			b.ReportAllocs()
			b.SetBytes(int64(len(payload)))
			for b.Loop() {
				if err := client.PublishMsg(frame); err != nil {
					b.Fatal(err)
				}
				if msg := nextReply(b, sub); msg.Header.Get(FrameHeader) != tc.frame || len(msg.Data) != len(payload) {
					b.Fatalf("unexpected WebSocket reply: headers=%v bytes=%d", msg.Header, len(msg.Data))
				}
			}
			if err := client.PublishMsg(&nats.Msg{Subject: session, Header: nats.Header{FrameHeader: {"close"}}}); err != nil {
				b.Fatal(err)
			}
			if end := nextReply(b, sub); end.Header.Get(FrameHeader) != "close" {
				b.Fatalf("unexpected WebSocket end: %+v", end)
			}
		})
	}
}
