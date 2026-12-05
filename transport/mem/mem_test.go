package mem

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strconv"
	"testing"

	"storage4/transport"
)

type echo struct {
	calls int
	from  string
	body  string
}

func (h *echo) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.calls++
	h.from = r.Header.Get(transport.ForwardedHeader)
	b, _ := io.ReadAll(r.Body)
	h.body = string(b)
	w.Header().Set("X-Test", "yes")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write([]byte("ok:" + r.Method + ":" + r.URL.Path))
}

func setup(t *testing.T) (*Network, transport.Transport, *echo) {
	t.Helper()
	n := New()
	h := &echo{}
	stop := n.Endpoint(2).Serve(h)
	t.Cleanup(stop)
	return n, n.Endpoint(1), h
}

func fwd(t transport.Transport) (*transport.Response, error) {
	return t.Forward(context.Background(), 2, &transport.Request{Method: "PUT", Path: "/b/x/y", Header: http.Header{"Content-Type": {"application/octet-stream"}}, Body: []byte("payload")})
}

func TestForwardRoundTrip(t *testing.T) {
	_, a, h := setup(t)
	resp, err := fwd(a)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	if resp.Status != 201 || string(b) != "ok:PUT:/b/x/y" || resp.Header.Get("X-Test") != "yes" {
		t.Fatalf("answer %d %q %v", resp.Status, b, resp.Header)
	}
	if h.body != "payload" || h.from != strconv.Itoa(1) {
		t.Fatalf("handler saw body %q from %q", h.body, h.from)
	}
}

func TestFaults(t *testing.T) {
	n, a, h := setup(t)
	n.Inject(1, 2, DropRequest)
	if _, err := fwd(a); !errors.Is(err, transport.ErrNetwork) || h.calls != 0 {
		t.Fatalf("drop request: err=%v calls=%d", err, h.calls)
	}
	n.Inject(1, 2, DropResponse)
	if _, err := fwd(a); !errors.Is(err, transport.ErrNetwork) || h.calls != 1 {
		t.Fatalf("drop response: err=%v calls=%d (the peer must have executed it)", err, h.calls)
	}
	n.Inject(1, 2, Duplicate)
	if resp, err := fwd(a); err != nil || resp.Status != 201 || h.calls != 3 {
		t.Fatalf("duplicate: err=%v calls=%d", err, h.calls)
	}
	if got := n.Delivered(1, 2); got != 3 {
		t.Fatalf("delivered %d, want 3", got)
	}
	if _, err := fwd(a); err != nil {
		t.Fatalf("faults are one-shot: %v", err)
	}
}

func TestPartitionIsDirectedAndHeals(t *testing.T) {
	n, a, h := setup(t)
	n.Cut(1, 2)
	if _, err := fwd(a); !errors.Is(err, transport.ErrNetwork) || h.calls != 0 {
		t.Fatalf("cut: err=%v calls=%d", err, h.calls)
	}
	// The other direction is open: node 2 can still reach node 1.
	hb := &echo{}
	stop := n.Endpoint(1).Serve(hb)
	defer stop()
	if _, err := n.Endpoint(2).Forward(context.Background(), 1, &transport.Request{Method: "GET", Path: "/b/x/y"}); err != nil {
		t.Fatalf("reverse direction: %v", err)
	}
	n.Heal()
	if _, err := fwd(a); err != nil {
		t.Fatalf("after heal: %v", err)
	}
}

func TestStoppedAndUnknownPeers(t *testing.T) {
	n := New()
	h := &echo{}
	stop := n.Endpoint(2).Serve(h)
	a := n.Endpoint(1)
	stop()
	// Nothing listens: the request certainly did not arrive (ErrRefused).
	if _, err := fwd(a); !errors.Is(err, transport.ErrNetwork) || !errors.Is(err, transport.ErrRefused) {
		t.Fatalf("stopped peer: %v", err)
	}
	if _, err := a.Forward(context.Background(), 9, &transport.Request{Method: "GET", Path: "/"}); !errors.Is(err, transport.ErrNetwork) || !errors.Is(err, transport.ErrRefused) {
		t.Fatalf("unknown peer: %v", err)
	}
	// A partition is not a refusal: the sender cannot tell what happened.
	n.Cut(1, 2)
	if _, err := fwd(a); !errors.Is(err, transport.ErrNetwork) || errors.Is(err, transport.ErrRefused) {
		t.Fatalf("cut link to a stopped peer: %v", err)
	}
}

func TestAbortedHandlerIsAConnectionReset(t *testing.T) {
	n := New()
	stop := n.Endpoint(2).Serve(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	defer stop()
	if _, err := fwd(n.Endpoint(1)); !errors.Is(err, transport.ErrNetwork) {
		t.Fatalf("abort: %v", err)
	}
}

func TestCancelledContext(t *testing.T) {
	_, a, h := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := a.Forward(ctx, 2, &transport.Request{Method: "GET", Path: "/"}); !errors.Is(err, context.Canceled) || h.calls != 0 {
		t.Fatalf("cancelled: %v calls=%d", err, h.calls)
	}
}

func TestDelayParksUntilDelivered(t *testing.T) {
	n, a, h := setup(t)
	n.Delay(1, 2, "/internal/")
	// Not matching the prefix: delivered normally, the rule stays queued.
	if _, err := fwd(a); err != nil || h.calls != 1 {
		t.Fatalf("non-matching request: err %v, calls %d", err, h.calls)
	}
	req := &transport.Request{Method: "POST", Path: "/internal/replica/x", Body: []byte("late")}
	_, err := a.Forward(context.Background(), 2, req)
	if !errors.Is(err, transport.ErrNetwork) {
		t.Fatalf("parked request: err %v, want ErrNetwork (timeout)", err)
	}
	req.Body[0] = 'X' // the sender may reuse its buffer: the parked copy is its own
	if h.calls != 1 || n.Parked() != 1 {
		t.Fatalf("calls %d, parked %d", h.calls, n.Parked())
	}
	// The next matching request goes through: one rule, one request.
	if _, err := a.Forward(context.Background(), 2, req); err != nil || h.calls != 2 {
		t.Fatalf("second request: err %v, calls %d", err, h.calls)
	}
	n.Heal() // parked requests survive a heal
	st, err := n.DeliverParked(0)
	if err != nil || st != http.StatusCreated || h.calls != 3 || h.body != "late" || h.from != "1" {
		t.Fatalf("late delivery: status %d err %v calls %d body %q from %q", st, err, h.calls, h.body, h.from)
	}
	if n.Parked() != 0 {
		t.Fatalf("parked %d after delivery", n.Parked())
	}
}

func TestParkedRequestToAGonePeerIsLost(t *testing.T) {
	n := New()
	stop := n.Endpoint(2).Serve(&echo{})
	n.Delay(1, 2, "")
	if _, err := fwd(n.Endpoint(1)); err == nil {
		t.Fatal("want timeout")
	}
	stop()
	if _, err := n.DeliverParked(0); !errors.Is(err, transport.ErrNetwork) {
		t.Fatalf("err %v, want ErrNetwork", err)
	}
	if n.Parked() != 0 {
		t.Fatal("lost request still parked")
	}
}
