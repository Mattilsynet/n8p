package n8p

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	maxRouteWorkers   = 64
	httpQueueMessages = 32
	httpQueueBytes    = 8 << 20
)

// Option configures a proxy before it starts subscribing.
type Option func(*Proxy) error

// WithRouteConcurrency configures the number of HTTP requests to process at
// once on a route. The default of 1 keeps the serial subscription handler.
func WithRouteConcurrency(route Route, workers int) Option {
	return func(p *Proxy) error {
		if workers < 1 || workers > maxRouteWorkers {
			return fmt.Errorf("HTTP route workers must be between 1 and %d", maxRouteWorkers)
		}
		if strings.EqualFold(route.Method, "ws") {
			return errors.New("HTTP workers cannot be configured on a WebSocket route")
		}
		for i := range p.bindings {
			if p.bindings[i].Route == route {
				p.bindings[i].workers = workers
				return nil
			}
		}
		return errors.New("cannot configure workers for an unregistered route")
	}
}

type httpJob struct {
	msg      *nats.Msg
	deadline time.Time
	size     int
	seal     *sealContext
}

type httpWorkerPool struct {
	workers int
	jobs    chan httpJob
	run     func(httpJob)
	wg      sync.WaitGroup
	mu      sync.Mutex
	bytes   int
	closed  bool
}

func newHTTPWorkerPool(workers int, run func(httpJob)) *httpWorkerPool {
	return &httpWorkerPool{workers: workers, jobs: make(chan httpJob, httpQueueMessages), run: run}
}

func (p *httpWorkerPool) start() {
	for range p.workers {
		p.wg.Go(func() {
			for job := range p.jobs {
				p.mu.Lock()
				p.bytes -= job.size
				p.mu.Unlock()
				p.run(job)
			}
		})
	}
}

func (p *httpWorkerPool) submit(job httpJob) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return "shutting_down"
	}
	if job.size > httpQueueBytes-p.bytes {
		return "overloaded"
	}
	select {
	case p.jobs <- job:
		p.bytes += job.size
		return ""
	default:
		return "overloaded"
	}
}

func (p *httpWorkerPool) stop() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.closed {
		p.closed = true
		close(p.jobs)
	}
}

// StopHTTPWorkers stops admission to parallel HTTP routes and waits for their
// accepted jobs to reply or expire. Call before draining NATS. Serial routes
// still run in subscription callbacks, which NATS drains itself.
func (p *Proxy) StopHTTPWorkers() {
	p.httpMu.Lock()
	p.httpStopped = true
	pools := p.httpPools
	for _, pool := range pools {
		pool.stop()
	}
	p.httpMu.Unlock()
	for _, pool := range pools {
		pool.wg.Wait()
	}
}
