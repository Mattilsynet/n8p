package n8pclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/Mattilsynet/n8p/pkg/n8p"
	"github.com/nats-io/nats.go"
)

func (t *Transport) roundTripStream(req *http.Request, msg *nats.Msg) (*http.Response, error) {
	msg.Reply = t.nc.NewInbox()
	sub, err := t.nc.SubscribeSync(msg.Reply)
	if err != nil {
		return nil, err
	}
	keep := false
	defer func() {
		if !keep {
			_ = sub.Unsubscribe()
		}
	}()
	if err := sub.SetPendingLimits(64, 8<<20); err != nil {
		return nil, err
	}
	if err := req.Context().Err(); err != nil {
		return nil, err
	}
	if err := t.nc.PublishMsg(msg); err != nil {
		return nil, err
	}
	reply, err := sub.NextMsgWithContext(req.Context())
	if err != nil {
		return nil, err
	}
	resp, err := httpResponse(req, reply)
	if reply.Header.Get(n8p.StreamHeader) == "" {
		return resp, err // Upstream may return a regular HTTP response instead.
	}
	session := sessionSubject(reply.Header.Get(n8p.SessionHeader))
	if err != nil || reply.Header.Get(n8p.StreamHeader) != "sse" || session == "" ||
		resp.StatusCode != http.StatusOK || len(reply.Data) != 0 {
		if session != "" {
			_ = t.nc.Publish(session, nil)
		}
		return nil, errors.New("n8p client: invalid SSE opening reply")
	}
	ctx, cancel := context.WithCancel(req.Context())
	body := &sseBody{ctx: ctx, cancel: cancel, nc: t.nc, sub: sub, session: session}
	context.AfterFunc(ctx, func() { _ = body.finish(true) })
	resp.Body = body
	resp.ContentLength = -1
	keep = true
	return resp, nil
}

func sessionSubject(subject string) string {
	id, ok := strings.CutPrefix(subject, "n8p.session.sse.")
	if !ok || id == "" || strings.ContainsAny(id, ".*> \t\r\n\x00") {
		return ""
	}
	return subject
}

type sseBody struct {
	ctx     context.Context
	cancel  context.CancelFunc
	nc      *nats.Conn
	sub     *nats.Subscription
	session string
	once    sync.Once
	endErr  error // set once by finish, read after once.Do
	chunk   []byte
	readErr error // read state is owned by Read, not Close
}

func (b *sseBody) Read(buf []byte) (int, error) {
	if len(buf) == 0 {
		return 0, nil
	}
	if b.readErr != nil {
		return 0, b.readErr
	}
	if err := b.ctx.Err(); err != nil {
		return 0, err
	}
	if len(b.chunk) == 0 {
		msg, err := b.sub.NextMsgWithContext(b.ctx)
		if err != nil {
			b.readErr = err
			_ = b.finish(true)
			return 0, err
		}
		switch msg.Header.Get(n8p.StreamHeader) {
		case "end":
			b.readErr = io.EOF
			if reason := msg.Header.Get(n8p.ErrorHeader); reason != "" {
				b.readErr = fmt.Errorf("n8p client: SSE ended with %s", reason)
			}
			_ = b.finish(false)
			return 0, b.readErr
		case "":
			b.chunk = msg.Data
		}
		if len(b.chunk) == 0 {
			b.readErr = errors.New("n8p client: invalid SSE data reply")
			_ = b.finish(true)
			return 0, b.readErr
		}
	}
	n := copy(buf, b.chunk)
	b.chunk = b.chunk[n:]
	return n, nil
}

func (b *sseBody) Close() error { return b.finish(true) }

func (b *sseBody) finish(cancelUpstream bool) error {
	b.once.Do(func() {
		b.cancel()
		if cancelUpstream {
			b.endErr = b.nc.Publish(b.session, nil)
		}
		_ = b.sub.Unsubscribe()
	})
	return b.endErr
}
