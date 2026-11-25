package n8p

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"

	"github.com/nats-io/nats.go"
)

const (
	StreamHeader    = "N8p-Stream"
	SessionHeader   = "N8p-Session"
	maxSessions     = 128
	streamChunkSize = 32 << 10
)

type streamSessions struct {
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	active int
	wg     sync.WaitGroup
}

func (s *streamSessions) init() {
	s.ctx, s.cancel = context.WithCancel(context.Background())
}

func (s *streamSessions) start(run func()) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ctx.Err() != nil || s.active >= maxSessions {
		return false
	}
	s.active++
	s.wg.Go(func() {
		defer func() {
			s.mu.Lock()
			s.active--
			s.mu.Unlock()
		}()
		run()
	})
	return true
}

// StopStreams stops accepting streams and closes all active sessions. Call it
// before draining the NATS connection so terminal replies can still be sent.
// Ordinary HTTP requests are not affected.
func (p *Proxy) StopStreams() {
	p.sessions.mu.Lock()
	p.sessions.cancel()
	p.sessions.mu.Unlock()
	p.sessions.wg.Wait()
}

func (p *Proxy) sessionSubscription(ctx context.Context, nc *nats.Conn, kind string) (*nats.Subscription, error) {
	sub, err := nc.SubscribeSync("n8p.session." + kind + "." + rand.Text())
	if err != nil {
		return nil, err
	}
	if err = sub.SetPendingLimits(64, 8<<20); err == nil {
		// The client can publish to the session as soon as it sees the ack.
		flushCtx, cancel := context.WithTimeout(ctx, p.timeout)
		err = nc.FlushWithContext(flushCtx)
		cancel()
	}
	if err != nil {
		_ = sub.Unsubscribe()
		return nil, err
	}
	return sub, nil
}

func publishStreamReply(nc *nats.Conn, inbox string, headers nats.Header, data []byte) error {
	return nc.PublishMsg(&nats.Msg{Subject: inbox, Header: headers, Data: data})
}

func (p *Proxy) serveSSE(ctx context.Context, cancel context.CancelCauseFunc, nc *nats.Conn, inbox string, resp *http.Response) {
	defer resp.Body.Close()
	defer cancel(nil)
	stop := context.AfterFunc(p.sessions.ctx, func() { cancel(nil) })
	defer stop()
	sub, err := p.sessionSubscription(ctx, nc, "sse")
	if err != nil {
		replyError(nc, inbox, http.StatusBadGateway, "session_failure")
		return
	}
	defer sub.Unsubscribe()

	headers := endToEndHeaders(resp.Header)
	headers.Set(StreamHeader, "sse")
	headers.Set(SessionHeader, sub.Subject)
	if !reply(nc, inbox, resp.StatusCode, headers, nil) {
		return
	}
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		// An explicit cancel, or loss of the NATS subscription, closes the
		// upstream HTTP body, including a read blocked between events.
		_, _ = sub.NextMsgWithContext(ctx)
		cancel(nil)
	}()
	defer func() {
		cancel(nil)
		<-watchDone
	}()

	buf := make([]byte, min(nc.MaxPayload(), streamChunkSize))
	end := nats.Header{StreamHeader: {"end"}}
	for {
		n, err := resp.Body.Read(buf)
		if n > 0 {
			if pubErr := publishStreamReply(nc, inbox, nil, buf[:n]); pubErr != nil {
				end.Set(ErrorHeader, "stream_publish_failure")
				break
			}
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && ctx.Err() == nil {
				end.Set(ErrorHeader, "upstream_failure")
			}
			break
		}
	}
	if err := publishStreamReply(nc, inbox, end, nil); err != nil {
		slog.Error("SSE end publish failed", "error", err)
	}
}
