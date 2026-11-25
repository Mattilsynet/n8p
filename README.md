# n8p — NATS to HTTP

`n8pd` is the egress counterpart to [h8s](https://github.com/Mattilsynet/h8s).
It consumes Core NATS requests and connects to explicitly configured HTTP(S),
SSE, and WebSocket upstreams. Replies go to the requester's NATS inbox. It does
not expose an HTTP listener.

## Run

With a NATS server running, build the daemon and configure one or more routes:

```sh
task build # or: go build -o n8pd ./cmd/n8pd
./n8pd -route 'POST https://api.example.com/v1/jobs' \
       -route 'GET https://api.example.com/events' \
       -route 'WS wss://api.example.com/v1/socket'
```

Replace the example URLs with your upstreams. `-nats-url` defaults to `$NATS_URL`
or `nats://127.0.0.1:4222`. `-nats-creds` defaults to `$NATS_CREDS_PATH`.
`-http-timeout` defaults to `10s`. It covers the full unary HTTP exchange,
HTTP response headers for SSE, and the WebSocket handshake and message writes.
It does not limit the lifetime of an established stream.

HTTP routes are serial by default. To let one replica handle several requests
on a route at once, pass the worker count (up to 64) as a third field:

```sh
./n8pd -route 'POST https://api.example.com/v1/jobs 8'
```

Parallel routes queue at most 32 waiting requests or 8 MiB per route per
replica. When that queue fills, `n8pd` replies `503` with `N8p-Error: overloaded`
without starting the upstream call. Time in this local queue counts toward the
HTTP timeout. The worker is released once a successful SSE response is handed
off to the stream; WebSocket session limits are unchanged.

```sh
nats --inbox-prefix _INBOX.n8p request n8p.https.POST.com.example.api.v1.jobs \
  -H 'Content-Type: application/json' '{"job":"example"}'
```

### Optional upstream proxy

Set proxy variables on the **`n8pd` process**, not on the NATS client. Use
`HTTPS_PROXY` for `https://` and `wss://` routes, `HTTP_PROXY` for `http://`
and `ws://` routes, and `NO_PROXY` for destinations that should go direct.
With no proxy configured, connections go directly to the upstream.

```sh
HTTPS_PROXY=http://proxy.corp.example:3128 NO_PROXY=.internal.example \
  ./n8pd -route 'GET https://api.example.com/events' \
         -route 'WS wss://api.example.com/v1/socket'
```

For HTTPS and WSS, the proxy opens a CONNECT tunnel. `n8pd` still establishes
TLS to the upstream inside that tunnel and verifies its certificate and
hostname. No TLS interception is required or configured by `n8pd`.

## Subjects and message format

- **Request:** `n8p.<scheme>.<method>.<reversed-host>[.<path>]`. WebSocket
  routes use `n8p.ws.ws...` or `n8p.wss.ws...`. Following h8s,
  DNS labels are reversed, IPv4 is unchanged, and IPv6 colons become `_`.
  Empty path segments are omitted; segments are URL-escaped, including literal
  dots (`%2E`) and NATS wildcards. The port and query are not in the subject, but
  the configured URL, including its port and query, is used for the HTTP call.
  Routes that map to the same subject are rejected. Go clients can use
  [`n8p.RequestSubject`](pkg/n8p/subject.go) to compute the subject.
- **Inbox:** The requester owns the inbox. Use `_INBOX.n8p` as the client inbox
  prefix (e.g. `nats.CustomInboxPrefix(n8p.InboxPrefix)` in Go) for subjects like
  `_INBOX.n8p.<client-id>.<request-id>`. The daemon identifies itself as `n8pd`
  in NATS and replies to the exact `Reply` subject from the request. Standard
  `_INBOX.>` reply subjects are also accepted; messages without an `_INBOX.`
  reply subject do not trigger HTTP calls.
- **Payload:** NATS `Data` is the HTTP body. HTTP headers travel as NATS
  headers, except transport headers (e.g. `Host`, framing and hop-by-hop
  headers) and reserved protocol headers. Callers cannot override the configured
  method, URL, or host. Redirects are returned, never followed.
- **Unary reply:** A single NATS message carries the HTTP body and a `Status-Code`
  header. Upstream 4xx/5xx are forwarded as-is; an upstream HTTP 503 is not a
  NATS no-responders error. Daemon-generated failures also carry `N8p-Error`:
  `upstream_timeout` (504), or `upstream_failure`, `response_too_large`, or
  `unsupported_upgrade` (502). Unary responses must fit in one NATS message,
  including headers, with a 1 MiB cap on the response body.
  Known-length bodies are preallocated only after the declared size passes the
  limit. Unknown-length bodies grow in bounded steps up to the same limit.
  The daemon clears and reuses buffers up to 64 KiB, retaining at most about
  1.33 MiB of idle buffer capacity per proxy. Larger buffers are not retained.

## SSE and WebSocket sessions

Subscribe to a fresh inbox **before** publishing a request with that inbox in
`Reply`. Standard NATS `Request` returns only the first message; use a live
subscription to receive the rest. For example, in Go:

```go
inbox := nc.NewInbox() // nc can use nats.CustomInboxPrefix(n8p.InboxPrefix)
replies, err := nc.SubscribeSync(inbox)
if err != nil {
    return err
}
defer replies.Unsubscribe()
err = nc.PublishMsg(&nats.Msg{
    Subject: "n8p.https.GET.com.example.api.events",
    Reply:   inbox,
    Header:  nats.Header{"Accept": {"text/event-stream"}},
})
if err != nil {
    return err
}
// Read the first reply and subsequent messages with replies.NextMsgWithContext.
```

### SSE

An HTTP `200` with media type `text/event-stream` opens a stream. The first
reply carries `Status-Code`, the HTTP headers, `N8p-Stream: sse`, and a
`N8p-Session` subject. This reply has no body so it can arrive before the first
event. Each subsequent data message carries raw SSE bytes: concatenate them as
they arrive, since a NATS message need not align with an SSE event. A terminal
empty message has `N8p-Stream: end` and may have `N8p-Error` for a failed stream.
To cancel, publish an empty message to the `N8p-Session` subject. This closes
the upstream HTTP request.

### WebSockets

Publish an empty request with a `Reply` inbox to the `n8p.ws.ws...` or
`n8p.wss.ws...` subject. On success, the first reply has `Status-Code: 101`,
`N8p-Stream: ws`, and an `N8p-Session` subject. The configured URL supplies
the endpoint and `Origin`; clients can send `Sec-WebSocket-Protocol` to offer
subprotocols and read the selected protocol in the handshake reply
(`Sec-Websocket-Protocol` with Go's header canonicalization). WSS verifies the
upstream certificate and hostname using the system trust store. As with HTTP,
redirects are not followed.

Upgrade response headers and WebSocket proxy CONNECT response headers each
have a separate 64 KiB limit, including the status line. An oversized response
fails to open the session (`N8p-Error: handshake_headers_too_large`). `n8pd`
does not negotiate WebSocket extensions and rejects unsolicited ones.

Send messages to `N8p-Session` and receive messages on the original inbox.
`N8p-Frame: text` or `binary` describes the payload in `Data`; the default for
caller messages is `text`. Empty data is a valid message. A message must fit
in one NATS publish, including its headers, and its decoded payload is capped
at 1 MiB. The daemon handles ping/pong on the
upstream socket. Publish `N8p-Frame: close` to the session subject to request a
normal close. A final inbox message has `N8p-Frame: close`, `N8p-Close-Code`,
and the upstream close reason, if any, in `Data`. Gateway failures can also
carry `N8p-Error`.

## Replicas and permissions

All replicas subscribe to each configured subject in the `n8pd` queue group.
Run replicas with the same route configuration: a publish is delivered to one
eligible replica per matching group, rather than to every replica. Don't add a
second forwarding subscription outside this group for the same route. SSE and
WebSocket sessions run independently once opened, with up to 128 per replica.
The session input subject is owned by the replica that opened it and is **not**
queue-balanced. `SIGINT` and `SIGTERM` close active streams before draining NATS.

Core NATS does not redeliver a request or migrate a session if the selected
replica fails. A caller timeout or inbox unsubscribe does not cancel the HTTP
call or close an active session: send an explicit cancel or close. Retry
side-effecting calls only if the upstream supports deduplication or the
operation is otherwise safe to retry.

Restrict client publish permissions to the intended route subjects. For
streaming, clients also need to publish to the applicable `n8p.session.sse.>`
or `n8p.session.ws.>` prefix, and `n8pd` needs to subscribe to it. Give `n8pd`
permission to publish multiple replies to the clients' inbox namespace (e.g.
`_INBOX.n8p.>`); a single-response `allow_responses` rule is not enough for
streams. Use separate NATS accounts for independent or untrusted deployments.

## Message encryption

`n8pd` can seal the HTTP body of unary requests and replies end to end. The
daemon holds a static curve key; callers pin its public key and supply their own
key in `X-N8p-From`. This keeps request and reply bodies confidential from a
NATS operator that can read message payloads. Only `Data` is sealed: subjects,
headers (including `Authorization`), status codes, sizes, and timing remain
visible. Replay and downgrade protection are not part of this first contract, so
keep using TLS to the upstream.

This covers unary HTTP only. An encrypted request that would open an SSE stream
fails with `502 streaming_not_encrypted`; an encrypted WebSocket open fails with
`400 encryption_unsupported_for_streams`. Do not combine `-require-crypto` with
streaming routes.

### Daemon

Generate a curve keypair and write the `SX...` seed to a file only `n8pd` can
read:

```go
kp, _ := nkeys.CreateCurveKeys()
seed, _ := kp.Seed()
_ = os.WriteFile("/run/secrets/n8pd.seed", seed, 0o600)
pub, _ := kp.PublicKey() // pin this in clients
```

```sh
./n8pd -route 'POST https://api.example.com/v1/jobs' \
       -crypto-seed-file /run/secrets/n8pd.seed \
       -require-crypto \
       -trusted-client X...
```

- `-crypto-seed-file` (or `N8P_CRYPTO_SEED_FILE`) enables encryption. The file
  must contain an `SX...` seed and must not be group- or world-readable. Every
  replica in the `n8pd` queue group must use the same seed; the public key is
  logged at startup.
- `-require-crypto` rejects unsealed requests with `400 encryption_required`.
- `-trusted-client` (repeatable) restricts callers to the listed `X...` keys and
  implies `-require-crypto`. Without it, any caller that seals to the daemon key
  is accepted, subject to NATS permissions.

Failures are answered without calling the upstream: `encryption_not_configured`
(502), `invalid_sender_key` (`400`), `untrusted_sender` (`403`), and
`decrypt_failed` (`400`). A sealed reply carries `X-N8p-Encrypted: 1`; the
caller must still open it to verify. Sealing adds 44 bytes, so leave that much
headroom below the NATS maximum payload.

### Go client

```go
transport, err := n8pclient.NewTransportWithCrypto(nc,
    n8pclient.CryptoConfig{
        Key:       callerKey, // msgcrypto.FromSeedFile(...)
        Recipient: "X...",    // n8pd public key, pinned in configuration
    },
    n8pclient.Route{Method: http.MethodPost, URL: "https://api.example.com/v1/jobs"},
)
```

The recipient comes from configuration, never from a reply header. SSE routes
are rejected when encryption is configured. A plaintext reply is accepted only
when it is an error (`Status-Code` at least 400), so daemon errors such as
`overloaded` still reach the caller; a plaintext success is refused. Request
bodies must leave room for the 44-byte seal.

Key discovery is deliberately not used: a hostile NATS operator could answer
it. Pin the daemon public key out of band, alongside the route list.

## Go HTTP client

[`n8pclient.Transport`](pkg/n8pclient/transport.go) implements `http.RoundTripper`
and works with the standard `http.Client`. It reuses your NATS connection; the
client library does not own it or dial the HTTP upstream itself.

```go
transport, err := n8pclient.NewTransport(nc,
    n8pclient.Route{Method: http.MethodGet, URL: "https://api.example.com/health"},
    n8pclient.Route{Method: http.MethodGet, URL: "https://api.example.com/events", SSE: true},
)
if err != nil {
    return err
}
client := &http.Client{Transport: transport}
resp, err := client.Get("https://api.example.com/health")
if err != nil {
    return err
}
defer resp.Body.Close()
```

The method and full URL must match a configured client route, including the port
and query. With `SSE: true`, read event bytes from `resp.Body`; closing the body
or canceling the request context cancels an acknowledged upstream stream.
`http.Client.Timeout` includes reading the body, so use a request context when
you want to control a long-lived stream explicitly. A NATS no-responders error
is distinct from a valid HTTP `503` response. Redirect policy belongs to your
`http.Client`; any follow-up URL must also be on the transport's route list.
WebSockets still use the separate NATS frame/session protocol.

## Development

Run `task` to list the available [Go Task](https://taskfile.dev/) commands:

```sh
task build        # Build ./n8pd
task devinstall   # Install to /usr/local/sbin (uses sudo if needed)
task ci           # Check formatting, run go vet, and run tests
task test-race    # Run tests with the race detector
```

To install without sudo, use `task devinstall INSTALL_DIR="$HOME/.local/bin"`.
`task clean` removes only the local build. You can also run `go test ./...`
without Go Task.

Integration tests run an embedded NATS server and local HTTP, SSE, and WebSocket
upstreams, including TLS for WSS.

### Benchmarks and profiles

```sh
task bench
task bench BENCH='^BenchmarkHTTP$' BENCH_COUNT=5
task profile BENCH='^BenchmarkWebSocket$/^WSSText1KiB$' BENCH_TIME=5s
go tool pprof -top profiles/n8p.test profiles/cpu.pprof
go tool pprof -top -alloc_space profiles/n8p.test profiles/heap.pprof
```

The benchmarks measure unary HTTP echo (1 KiB and 64 KiB), HTTP with eight
concurrent requests and one or two replicas, SSE event delivery on an open
stream, and WS/WSS message echo on an open session. Setup and stream handshakes
are excluded from the benchmark timings. A round trip counts the application
payload once for MB/s; concurrent HTTP reports aggregate throughput, not
per-request or tail latency.

These are loopback benchmarks. CPU and heap profiles cover the whole test
process, including the NATS broker, callers, and upstream fixtures—not just
`n8pd`. No profiling listener is started. `task profile` writes `cpu.pprof`,
`heap.pprof`, and the matching test binary to `profiles/` by default; set
`PROFILE_DIR` to keep different runs separate. It profiles the 1 KiB unary HTTP
benchmark unless `BENCH` is set. For before/after comparisons, repeat the same
benchmark with `BENCH_COUNT=5` on the same host and Go version.

For a unary HTTP saturation sweep, select `BenchmarkHTTPThroughput`. It varies
the payload size, replica count (`R`), and maximum in-flight requests (`C`)
and reports completed `req/s` as well as payload MB/s. On Linux, use
`lscpu -e=CPU,CORE,SOCKET` to pick one CPU per physical core, then pin the
benchmark and set `GOMAXPROCS` to match. For example, on a host where CPUs
`0-7` are on distinct physical cores:

```sh
taskset -c 2 env GOMAXPROCS=1 task bench BENCH='^BenchmarkHTTPThroughput$' BENCH_TIME=300ms
taskset -c 0-7 env GOMAXPROCS=8 task bench BENCH='^BenchmarkHTTPThroughput$' BENCH_TIME=300ms
```

Repeat the best candidates with a longer `BENCH_TIME` and `BENCH_COUNT=3`;
the fastest single short run isn't a reliable capacity estimate. The CPU
budget in these tests covers the entire loopback harness, not just the proxy.
`BENCH_WIDE=1` enables larger in-flight windows for selected replica counts.
A wide run can hit NATS pending limits and fail; don't count it as sustainable
throughput if any requests were lost.

To compare worker counts within one replica, run
`task bench BENCH='^BenchmarkHTTPWorkers$' BENCH_COUNT=3`. It keeps 32 requests
in flight and reports successful requests per second, p99 latency for successful
requests (`p99-us`), and the fraction rejected as overload (`overloads/op`).

To compare response buffering, use `task bench BENCH='^BenchmarkHTTPResponseFraming$'`
for 64 KiB HTTP echoes with explicit `Content-Length` versus chunked replies.
`BenchmarkHTTPBodyBuffer64KiB` isolates the buffer allocation from network I/O.
`BenchmarkUnknownHTTPBodyBuffers` compares reuse, fresh allocation, and
the original bounded `io.ReadAll` path across several body sizes.

## License

[MIT License](LICENSE). Copyright (c) 2026 Lars Erik Thorsplass \<thorsplass@gmail.com\>.
