package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Mattilsynet/n8p/pkg/n8p"
	"github.com/nats-io/nats.go"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	if err := run(); err != nil {
		slog.Error("n8pd stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	natsURL := flag.String("nats-url", env("NATS_URL", nats.DefaultURL), "NATS server URL")
	creds := flag.String("nats-creds", os.Getenv("NATS_CREDS_PATH"), "NATS credentials file (optional)")
	timeout := flag.Duration("http-timeout", 10*time.Second, "Timeout for unary HTTP exchanges and for establishing streams")
	var routes []n8p.Route
	var routeOpts []n8p.Option
	flag.Func("route", "Route as 'METHOD URL [HTTP_WORKERS]' (repeatable, at least one required)", func(value string) error {
		fields := strings.Fields(value)
		if len(fields) < 2 || len(fields) > 3 {
			return errors.New("expected 'METHOD URL [HTTP_WORKERS]'")
		}
		route := n8p.Route{Method: fields[0], URL: fields[1]}
		if len(fields) == 3 {
			workers, err := strconv.Atoi(fields[2])
			if err != nil {
				return errors.New("HTTP_WORKERS must be an integer")
			}
			routeOpts = append(routeOpts, n8p.WithRouteConcurrency(route, workers))
		}
		routes = append(routes, route)
		return nil
	})
	flag.Parse()
	if flag.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}
	proxy, err := n8p.New(routes, *timeout, routeOpts...)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	closed := make(chan struct{})
	opts := []nats.Option{
		nats.Name(n8p.DaemonName),
		nats.CustomInboxPrefix(n8p.InboxPrefix),
		nats.Timeout(5 * time.Second),
		nats.ReconnectWait(2 * time.Second),
		nats.MaxReconnects(-1),
		nats.ClosedHandler(func(*nats.Conn) { close(closed) }),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			if sub == nil {
				slog.Error("NATS error", "error", err)
				return
			}
			slog.Error("NATS subscription error", "subject", sub.Subject, "error", err)
		}),
	}
	if *creds != "" {
		opts = append(opts, nats.UserCredentials(*creds))
	}
	nc, err := nats.Connect(*natsURL, opts...)
	if err != nil {
		return fmt.Errorf("connect to NATS: %w", err)
	}
	defer nc.Close()
	defer proxy.StopHTTPWorkers()
	defer proxy.StopStreams()
	if err := proxy.Subscribe(nc); err != nil {
		return err
	}
	if err := nc.FlushTimeout(5 * time.Second); err != nil {
		return fmt.Errorf("flush NATS subscriptions: %w", err)
	}
	slog.Info("n8pd listening", "routes", len(routes), "queue_group", n8p.QueueGroup)

	select {
	case <-closed:
		return errors.New("NATS connection closed unexpectedly")
	case <-ctx.Done():
		stop() // A second signal can terminate the process during drain.
		proxy.StopStreams()
		proxy.StopHTTPWorkers()
		if err := nc.Drain(); err != nil {
			return fmt.Errorf("drain NATS connection: %w", err)
		}
		<-closed
		return nil
	}
}

func env(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return value
	}
	return fallback
}
