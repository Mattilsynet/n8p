package n8p

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	"github.com/nats-io/nats.go"
)

const (
	FrameHeader     = "N8p-Frame"
	CloseCodeHeader = "N8p-Close-Code"
)

type socketEnd struct {
	code    int
	reason  string
	failure string
}

func (p *Proxy) serveWebSocket(nc *nats.Conn, route binding, msg *nats.Msg) {
	inbox := msg.Reply
	if len(msg.Data) != 0 {
		replyError(nc, inbox, http.StatusBadRequest, "invalid_websocket_open")
		return
	}
	ws, resp, err := p.dialWebSocket(route.URL, http.Header(msg.Header))
	if resp != nil {
		defer resp.Body.Close()
	}
	if err != nil {
		if errors.Is(err, errHandshakeHeaderLimit) {
			replyError(nc, inbox, http.StatusBadGateway, "handshake_headers_too_large")
		} else if resp != nil && resp.StatusCode != http.StatusSwitchingProtocols {
			headers := websocketHeaders(resp.Header)
			headers.Set(ErrorHeader, "websocket_handshake_failed")
			reply(nc, inbox, resp.StatusCode, headers, nil)
		} else {
			replyUpstreamError(nc, inbox, err, nil)
		}
		return
	}
	defer ws.Close()
	// We don't offer extensions. Gorilla may accept unsolicited compression;
	// reject it (and any other extension) before opening the NATS session.
	if len(resp.Header.Values("Sec-WebSocket-Extensions")) != 0 {
		replyError(nc, inbox, http.StatusBadGateway, "unsupported_websocket_extensions")
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := context.AfterFunc(p.sessions.ctx, func() {
		_ = p.writeWebSocketClose(ws, websocket.CloseGoingAway)
		_ = ws.Close()
	})
	defer stop()
	sub, err := p.sessionSubscription(p.sessions.ctx, nc, "ws")
	if err != nil {
		replyError(nc, inbox, http.StatusBadGateway, "session_failure")
		return
	}
	defer sub.Unsubscribe()

	headers := websocketHeaders(resp.Header)
	headers.Set(StreamHeader, "ws")
	headers.Set(SessionHeader, sub.Subject)
	if !reply(nc, inbox, http.StatusSwitchingProtocols, headers, nil) {
		return
	}
	ws.SetReadLimit(max(1, min(nc.MaxPayload(), maxResponseBody)))
	writerDone := make(chan socketEnd, 1)
	go func() {
		end := p.writeWebSocket(ctx, ws, sub)
		_ = ws.Close()
		writerDone <- end
	}()
	end := p.readWebSocket(nc, inbox, ws)
	cancel()
	_ = ws.Close()
	fromWriter := <-writerDone
	if fromWriter.failure != "" || (fromWriter.code != 0 && end.code == websocket.CloseAbnormalClosure) {
		end = fromWriter
	}
	if p.sessions.ctx.Err() != nil {
		end = socketEnd{code: websocket.CloseGoingAway}
	}
	terminal := nats.Header{
		FrameHeader: {"close"}, CloseCodeHeader: {strconv.Itoa(end.code)},
	}
	if end.failure != "" {
		terminal.Set(ErrorHeader, end.failure)
	}
	if err := publishStreamReply(nc, inbox, terminal, []byte(end.reason)); err != nil {
		slog.Error("WebSocket close publish failed", "error", err)
	}
}

func (p *Proxy) dialWebSocket(endpoint string, src http.Header) (*websocket.Conn, *http.Response, error) {
	ctx, cancel := context.WithTimeout(p.sessions.ctx, p.timeout)
	defer cancel()
	headers := websocketHeaders(src)
	u, _ := url.Parse(endpoint) // validated before subscribing
	originScheme := "http"
	tlsHost := ""
	if u.Scheme == "wss" {
		originScheme = "https"
		tlsHost = u.Hostname()
	}
	headers.Set("Origin", originScheme+"://"+u.Host)

	dialer := p.wsDialer
	var proxyURL *url.URL
	if dialer.Proxy != nil {
		target := *u
		target.Scheme = originScheme // Match net/http's HTTP_PROXY/HTTPS_PROXY selection.
		var err error
		proxyURL, err = dialer.Proxy(&http.Request{URL: &target})
		if err != nil {
			return nil, nil, err
		}
	}
	// Return the complete transport, including verified origin TLS for WSS,
	// so Gorilla parses the Upgrade through a plaintext byte limit.
	dialer.Proxy = nil
	dialer.HandshakeTimeout = 0 // The outer context spans CONNECT, TLS, and Upgrade.
	dialer.EnableCompression = false
	var detach func() bool
	var limited *handshakeConn
	dialUpgrade := func(dialCtx context.Context, network, addr string) (net.Conn, error) {
		conn, stop, err := openWebSocketConn(dialCtx, network, addr, proxyURL, tlsHost, dialer.TLSClientConfig)
		if err != nil {
			return nil, err
		}
		detach = stop
		limited = &handshakeConn{Conn: conn, remaining: maxResponseHeaderBytes}
		return limited, nil
	}
	dialer.NetDialContext = dialUpgrade
	dialer.NetDialTLSContext = dialUpgrade
	ws, resp, err := dialer.DialContext(ctx, endpoint, headers)
	if detach != nil {
		detach()
	}
	if ctx.Err() != nil {
		if ws != nil {
			_ = ws.Close()
		}
		return nil, resp, ctx.Err()
	}
	// Don't mistake an exhausted budget during Gorilla's diagnostic body
	// sample on a rejected upgrade for oversized response headers.
	if limited != nil && limited.limitHit && (resp == nil || err == nil) {
		if ws != nil {
			_ = ws.Close()
		}
		return nil, nil, errHandshakeHeaderLimit
	}
	if ws != nil {
		limited.release()
	}
	return ws, resp, err
}

func websocketHeaders(src http.Header) http.Header {
	h := endToEndHeaders(src)
	for _, key := range []string{"Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Extensions", "Sec-WebSocket-Accept"} {
		h.Del(key)
	}
	return h
}

func (p *Proxy) readWebSocket(nc *nats.Conn, inbox string, ws *websocket.Conn) socketEnd {
	for {
		kind, reader, err := ws.NextReader()
		frame := "text"
		if kind == websocket.BinaryMessage {
			frame = "binary"
		}
		var data []byte
		if err == nil {
			data, err = readWebSocketPayload(reader, webSocketPayloadLimit(nc.MaxPayload(), frame))
		}
		if err != nil {
			var closeErr *websocket.CloseError
			if errors.As(err, &closeErr) {
				return socketEnd{code: closeErr.Code, reason: closeErr.Text}
			}
			if errors.Is(err, websocket.ErrReadLimit) {
				_ = p.writeWebSocketClose(ws, websocket.CloseMessageTooBig)
				return socketEnd{code: websocket.CloseMessageTooBig, failure: "response_too_large"}
			}
			return socketEnd{code: websocket.CloseAbnormalClosure, failure: "upstream_failure"}
		}
		err = publishStreamReply(nc, inbox, nats.Header{FrameHeader: {frame}}, data)
		if errors.Is(err, nats.ErrMaxPayload) {
			_ = p.writeWebSocketClose(ws, websocket.CloseMessageTooBig)
			return socketEnd{code: websocket.CloseMessageTooBig, failure: "response_too_large"}
		}
		if err != nil {
			return socketEnd{code: websocket.CloseAbnormalClosure, failure: "stream_publish_failure"}
		}
	}
}

func webSocketPayloadLimit(maxPayload int64, frame string) int64 {
	// A reply contains exactly one NATS header; NATS counts it toward MaxPayload.
	headerSize := int64(len("NATS/1.0\r\n" + FrameHeader + ": " + frame + "\r\n\r\n"))
	return max(0, min(maxResponseBody, maxPayload-headerSize))
}

func readWebSocketPayload(reader io.Reader, limit int64) ([]byte, error) {
	// NextReader exposes decoded bytes; the library's frame limit is on wire bytes.
	data, err := io.ReadAll(io.LimitReader(reader, limit+1))
	if int64(len(data)) > limit {
		return nil, websocket.ErrReadLimit
	}
	return data, err
}

func (p *Proxy) writeWebSocket(ctx context.Context, ws *websocket.Conn, sub *nats.Subscription) socketEnd {
	for {
		msg, err := sub.NextMsgWithContext(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return socketEnd{}
			}
			if errors.Is(err, nats.ErrSlowConsumer) {
				_ = p.writeWebSocketClose(ws, websocket.CloseTryAgainLater)
				return socketEnd{code: websocket.CloseTryAgainLater, failure: "session_overflow"}
			}
			return socketEnd{code: websocket.CloseAbnormalClosure, failure: "session_failure"}
		}
		var kind int
		var failure socketEnd
		switch msg.Header.Get(FrameHeader) {
		case "", "text":
			kind = websocket.TextMessage
			if !utf8.Valid(msg.Data) {
				failure = socketEnd{code: websocket.CloseInvalidFramePayloadData, failure: "invalid_text_frame"}
			}
		case "binary":
			kind = websocket.BinaryMessage
		case "close":
			if err := p.writeWebSocketClose(ws, websocket.CloseNormalClosure); err != nil {
				return socketEnd{code: websocket.CloseAbnormalClosure, failure: "upstream_failure"}
			}
			wait, cancel := context.WithTimeout(ctx, min(p.timeout, time.Second))
			<-wait.Done() // allow a bounded time for the peer's close frame
			cancel()
			return socketEnd{code: websocket.CloseNormalClosure}
		default:
			failure = socketEnd{code: websocket.CloseUnsupportedData, failure: "invalid_frame_type"}
		}
		if len(msg.Data) > maxResponseBody {
			failure = socketEnd{code: websocket.CloseMessageTooBig, failure: "frame_too_large"}
		}
		if failure.code != 0 {
			_ = p.writeWebSocketClose(ws, failure.code)
			return failure
		}
		_ = ws.SetWriteDeadline(time.Now().Add(p.timeout))
		if err := ws.WriteMessage(kind, msg.Data); err != nil {
			if ctx.Err() != nil {
				return socketEnd{}
			}
			return socketEnd{code: websocket.CloseAbnormalClosure, failure: "upstream_failure"}
		}
	}
}

func (p *Proxy) writeWebSocketClose(ws *websocket.Conn, code int) error {
	return ws.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(code, ""), time.Now().Add(min(p.timeout, time.Second)))
}
