// Package mem is the in-memory transport for tests and the simulator. Calls
// run the target's handler in the caller's goroutine, so there is no
// scheduling of its own; faults are set per directed link and are applied
// deterministically, in call order.
package mem

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"

	"storage4/transport"
)

// Fault is what happens to the next exchanges on a link.
type Fault int

const (
	// DropRequest: the peer never sees the request.
	DropRequest Fault = iota + 1
	// DropResponse: the peer executes the request, the answer is lost.
	DropResponse
	// Duplicate: the peer executes the request twice; the caller gets the
	// first answer.
	Duplicate
)

func (f Fault) String() string {
	switch f {
	case DropRequest:
		return "drop-request"
	case DropResponse:
		return "drop-response"
	case Duplicate:
		return "duplicate"
	}
	return fmt.Sprintf("Fault(%d)", int(f))
}

type link struct{ from, to transport.NodeID }

// delayRule parks the next request on a link whose path starts with prefix.
type delayRule struct{ prefix string }

// parked is a request the sender gave up on (it saw a timeout) that is still
// on its way: DeliverParked hands it to the peer later.
type parked struct {
	from, to transport.NodeID
	req      transport.Request
}

// Network connects the endpoints of one simulated cluster.
type Network struct {
	mu        sync.Mutex
	handlers  map[transport.NodeID]http.Handler
	cut       map[link]bool
	faults    map[link][]Fault
	delivered map[link]int
	onDeliver func()
	delays    map[link][]delayRule
	parked    []parked
}

// OnDeliver registers f to run (once per delivery, before the handler) in
// tests that need to change the world between a request and its retry.
func (n *Network) OnDeliver(f func()) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.onDeliver = f
}

// New returns an empty network.
func New() *Network {
	return &Network{handlers: map[transport.NodeID]http.Handler{}, cut: map[link]bool{},
		faults: map[link][]Fault{}, delivered: map[link]int{}, delays: map[link][]delayRule{}}
}

// Endpoint returns the transport of node self.
func (n *Network) Endpoint(self transport.NodeID) transport.Transport {
	return &endpoint{n: n, self: self}
}

// Cut blocks every exchange from a to b (a one-way partition). Call it twice,
// both directions, for a two-way partition.
func (n *Network) Cut(a, b transport.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[link{a, b}] = true
}

// Heal removes every cut and every queued fault and delay rule. Requests
// already parked stay parked: they are on their way.
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut = map[link]bool{}
	n.faults = map[link][]Fault{}
	n.delays = map[link][]delayRule{}
}

// Delay parks the next request on the link from a to b whose path starts
// with prefix: the sender sees a timeout at once, and the peer receives the
// request only when DeliverParked releases it (late delivery after the
// sender moved on). Rules queue in order, one request each.
func (n *Network) Delay(from, to transport.NodeID, prefix string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.delays[link{from, to}] = append(n.delays[link{from, to}], delayRule{prefix})
}

// Parked returns how many requests are parked.
func (n *Network) Parked() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return len(n.parked)
}

// ParkedPath returns the path of parked request i.
func (n *Network) ParkedPath(i int) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.parked[i].req.Path
}

// DeliverParked hands parked request i to its peer's current handler and
// discards the answer. It returns the peer's status, or an error if the peer
// is gone or unreachable now (the request is then lost).
func (n *Network) DeliverParked(i int) (int, error) {
	n.mu.Lock()
	p := n.parked[i]
	n.parked = append(n.parked[:i], n.parked[i+1:]...)
	h := n.handlers[p.to]
	cut := n.cut[link{p.from, p.to}]
	if h != nil && !cut {
		n.delivered[link{p.from, p.to}]++
	}
	n.mu.Unlock()
	if h == nil || cut {
		return 0, netErr("node %d unreachable", p.to)
	}
	e := &endpoint{n: n, self: p.from}
	resp, err := e.call(context.Background(), h, p.to, &p.req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.Status, nil
}

// Inject queues f for the next exchange on the link from a to b; calls queue
// in order, one fault per exchange.
func (n *Network) Inject(from, to transport.NodeID, f Fault) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.faults[link{from, to}] = append(n.faults[link{from, to}], f)
}

// Delivered returns how many requests reached the peer's handler on the link
// from a to b (duplicates count twice).
func (n *Network) Delivered(from, to transport.NodeID) int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.delivered[link{from, to}]
}

type endpoint struct {
	n    *Network
	self transport.NodeID
}

func (e *endpoint) Serve(h http.Handler) func() {
	e.n.mu.Lock()
	defer e.n.mu.Unlock()
	e.n.handlers[e.self] = h
	return func() {
		e.n.mu.Lock()
		defer e.n.mu.Unlock()
		if e.n.handlers[e.self] != nil {
			delete(e.n.handlers, e.self)
		}
	}
}

func netErr(format string, a ...any) error {
	return fmt.Errorf("%w: %s", transport.ErrNetwork, fmt.Sprintf(format, a...))
}

func (e *endpoint) Forward(ctx context.Context, to transport.NodeID, req *transport.Request) (*transport.Response, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	lk := link{e.self, to}
	e.n.mu.Lock()
	h := e.n.handlers[to]
	cut := e.n.cut[lk]
	var f Fault
	if q := e.n.faults[lk]; len(q) > 0 {
		f, e.n.faults[lk] = q[0], q[1:]
	}
	if q := e.n.delays[lk]; len(q) > 0 && !cut && h != nil && strings.HasPrefix(req.Path, q[0].prefix) {
		e.n.delays[lk] = q[1:]
		cp := transport.Request{Method: req.Method, Path: req.Path, Header: req.Header.Clone(), Body: append([]byte(nil), req.Body...)}
		e.n.parked = append(e.n.parked, parked{from: e.self, to: to, req: cp})
		e.n.mu.Unlock()
		return nil, netErr("request to node %d timed out", to)
	}
	e.n.mu.Unlock()
	if h == nil && !cut {
		return nil, fmt.Errorf("%w: %w: node %d not serving", transport.ErrNetwork, transport.ErrRefused, to)
	}
	if cut || h == nil || f == DropRequest {
		return nil, netErr("node %d unreachable", to)
	}
	runs := 1
	if f == Duplicate {
		runs = 2
	}
	var first *transport.Response
	for range runs {
		e.n.mu.Lock()
		e.n.delivered[lk]++
		hook := e.n.onDeliver
		e.n.mu.Unlock()
		if hook != nil {
			hook()
		}
		resp, err := e.call(ctx, h, to, req)
		if err != nil {
			return nil, err
		}
		if first == nil {
			first = resp
		}
	}
	if f == DropResponse {
		return nil, netErr("response from node %d lost", to)
	}
	return first, nil
}

// call runs the handler and captures its answer. A handler that aborts the
// response (http.ErrAbortHandler) is a connection reset.
func (e *endpoint) call(ctx context.Context, h http.Handler, to transport.NodeID, req *transport.Request) (resp *transport.Response, err error) {
	hr := httptest.NewRequest(req.Method, req.Path, bytes.NewReader(req.Body)).WithContext(ctx)
	hr.Header = req.Header.Clone()
	if hr.Header == nil {
		hr.Header = http.Header{}
	}
	hr.Header.Set(transport.ForwardedHeader, strconv.Itoa(int(e.self)))
	hr.ContentLength = int64(len(req.Body))
	rec := httptest.NewRecorder()
	defer func() {
		if p := recover(); p != nil {
			if p == http.ErrAbortHandler {
				resp, err = nil, netErr("connection to node %d reset", to)
				return
			}
			panic(p)
		}
	}()
	h.ServeHTTP(rec, hr)
	r := rec.Result()
	return &transport.Response{Status: r.StatusCode, Header: r.Header, Body: io.NopCloser(bytes.NewReader(rec.Body.Bytes()))}, nil
}
