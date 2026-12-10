// Package httpt is the transport.Transport between real nodes: plain HTTP to
// the peer's internal listener (docs/transport.md §4). It owns no listener;
// the host mounts Handler and decides when to close it.
package httpt

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"storage4/clock"
	"storage4/transport"
)

// notServing marks the answer of a host whose node takes no requests (yet, or
// any more): the request was not executed.
const notServing = "X-Storage4-Not-Serving"

// DefaultTimeout is how long a peer may stay silent in a replica call
// (docs/replication.md §5, ReplicaTimeout).
const DefaultTimeout = 10 * time.Second

// Config configures a Transport.
type Config struct {
	// Self is this node's ID, sent with every request.
	Self transport.NodeID
	// Resolve returns the internal address (host:port) of a node. It is asked
	// again after a failure to connect. Required.
	Resolve func(ctx context.Context, id transport.NodeID) (string, error)
	// Clock measures the timeouts. Required.
	Clock clock.Clock
	// Timeout applies to requests without a transport.DeadlineHeader (replica
	// calls); default DefaultTimeout. A forwarded client request waits until
	// its deadline instead.
	Timeout time.Duration
	// RoundTripper defaults to a connection pool of its own that ignores
	// proxy settings and never compresses.
	RoundTripper http.RoundTripper
}

// Transport implements transport.Transport over HTTP.
type Transport struct {
	cfg Config

	mu      sync.Mutex
	addrs   map[transport.NodeID]string
	handler http.Handler
}

var _ transport.Transport = (*Transport)(nil)

// New returns a Transport.
func New(cfg Config) *Transport {
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	if cfg.RoundTripper == nil {
		cfg.RoundTripper = &http.Transport{
			Proxy:               nil, // node-to-node traffic never goes through a proxy
			DisableCompression:  true,
			MaxIdleConnsPerHost: 32,
			IdleConnTimeout:     time.Minute,
		}
	}
	return &Transport{cfg: cfg, addrs: map[transport.NodeID]string{}}
}

// Serve registers the node's handler for requests from peers.
func (t *Transport) Serve(h http.Handler) (stop func()) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.handler = h
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		t.handler = nil
	}
}

// Handler is what the host serves on the internal listener.
func (t *Transport) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.mu.Lock()
		h := t.handler
		t.mu.Unlock()
		if h == nil {
			w.Header().Set(notServing, "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func (t *Transport) addr(ctx context.Context, to transport.NodeID) (string, error) {
	t.mu.Lock()
	a := t.addrs[to]
	t.mu.Unlock()
	if a != "" {
		return a, nil
	}
	a, err := t.cfg.Resolve(ctx, to)
	if err != nil {
		return "", err
	}
	if a == "" {
		return "", errors.New("no address")
	}
	t.mu.Lock()
	t.addrs[to] = a
	t.mu.Unlock()
	return a, nil
}

func (t *Transport) forget(to transport.NodeID) {
	t.mu.Lock()
	delete(t.addrs, to)
	t.mu.Unlock()
}

// refused: the request provably never arrived.
func refused(to transport.NodeID, why error) error {
	return fmt.Errorf("%w: %w: node %d: %v", transport.ErrNetwork, transport.ErrRefused, to, why)
}

// Forward sends req to node to.
func (t *Transport) Forward(ctx context.Context, to transport.NodeID, req *transport.Request) (*transport.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	timeout := t.cfg.Timeout
	if v := req.Header.Get(transport.DeadlineHeader); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, refused(to, fmt.Errorf("bad deadline: %w", err))
		}
		timeout = time.UnixMilli(ms).Sub(t.cfg.Clock.Now())
	}
	addr, err := t.addr(ctx, to)
	if err != nil {
		return nil, refused(to, err)
	}

	rctx, cancel := context.WithCancelCause(ctx)
	w := &watchdog{clock: t.cfg.Clock, timeout: timeout, cancel: cancel, done: make(chan struct{})}
	hr, err := http.NewRequestWithContext(rctx, req.Method, "http://"+addr+req.Path, bytes.NewReader(req.Body))
	if err != nil {
		cancel(nil)
		return nil, refused(to, errors.New("bad request"))
	}
	if req.Header != nil {
		hr.Header = req.Header.Clone()
	}
	hr.Header.Set(transport.ForwardedHeader, strconv.Itoa(int(t.cfg.Self)))
	w.start()
	resp, err := t.cfg.RoundTripper.RoundTrip(hr)
	w.idle()
	if err != nil {
		w.stop()
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
		if cause := context.Cause(rctx); errors.Is(cause, errTimeout) {
			err = cause
		}
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			t.forget(to)
			return nil, refused(to, op.Err)
		}
		t.forget(to)
		// The URL in the error holds the file name: keep only the cause.
		return nil, fmt.Errorf("%w: node %d: %v", transport.ErrNetwork, to, err)
	}
	if resp.Header.Get(notServing) != "" {
		w.stop()
		_ = resp.Body.Close()
		t.forget(to)
		return nil, refused(to, errors.New("not serving"))
	}
	return &transport.Response{Status: resp.StatusCode, Header: resp.Header,
		Body: &body{rc: resp.Body, w: w, to: to}}, nil
}

var errTimeout = errors.New("peer did not answer in time")

// watchdog cancels an exchange when the peer is silent for the timeout: while
// the answer is awaited, and during each read of its body. Time the caller
// spends elsewhere between reads (a slow client) does not count.
type watchdog struct {
	clock   clock.Clock
	timeout time.Duration
	cancel  context.CancelCauseFunc
	done    chan struct{}
	once    sync.Once

	mu    sync.Mutex
	since time.Time // start of the current wait; zero: not waiting
}

func (w *watchdog) start() {
	w.mu.Lock()
	w.since = w.clock.Now()
	w.mu.Unlock()
	first := w.clock.After(w.timeout)
	go func() {
		next := first
		for {
			select {
			case <-w.done:
				return
			case <-next:
			}
			w.mu.Lock()
			since := w.since
			w.mu.Unlock()
			wait := w.timeout
			if !since.IsZero() {
				wait -= w.clock.Now().Sub(since)
				if wait <= 0 {
					w.cancel(errTimeout)
					return
				}
			}
			next = w.clock.After(max(wait, time.Millisecond))
		}
	}()
}

func (w *watchdog) wait() {
	w.mu.Lock()
	w.since = w.clock.Now()
	w.mu.Unlock()
}

func (w *watchdog) idle() {
	w.mu.Lock()
	w.since = time.Time{}
	w.mu.Unlock()
}

func (w *watchdog) stop() {
	w.once.Do(func() {
		close(w.done)
		w.cancel(nil)
	})
}

type body struct {
	rc io.ReadCloser
	w  *watchdog
	to transport.NodeID
}

func (b *body) Read(p []byte) (int, error) {
	b.w.wait()
	n, err := b.rc.Read(p)
	b.w.idle()
	if err != nil && err != io.EOF {
		err = fmt.Errorf("%w: node %d: %v", transport.ErrNetwork, b.to, err)
	}
	return n, err
}

func (b *body) Close() error {
	err := b.rc.Close()
	b.w.stop()
	return err
}
