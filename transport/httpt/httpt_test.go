package httpt

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"storage4/clock"
	"storage4/transport"
)

// pair is a sender and a peer (node 2) listening on a real socket.
func pair(t *testing.T, clk clock.Clock) (sender, peer *Transport, srv *httptest.Server) {
	t.Helper()
	peer = New(Config{Self: 2, Clock: clk})
	srv = httptest.NewServer(peer.Handler())
	t.Cleanup(srv.Close)
	sender = New(Config{Self: 1, Clock: clk, Resolve: func(context.Context, transport.NodeID) (string, error) {
		return strings.TrimPrefix(srv.URL, "http://"), nil
	}})
	return sender, peer, srv
}

func send(sender *Transport, h http.Header) (*transport.Response, error) {
	return sender.Forward(context.Background(), 2, &transport.Request{Method: http.MethodPut, Path: "/b/bucket/secret-name", Header: h, Body: []byte("payload")})
}

func isRefused(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, transport.ErrNetwork) || !errors.Is(err, transport.ErrRefused) {
		t.Fatalf("want refused, got %v", err)
	}
}

func isUnknownOutcome(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, transport.ErrNetwork) || errors.Is(err, transport.ErrRefused) {
		t.Fatalf("want a network failure of unknown outcome, got %v", err)
	}
	if strings.Contains(err.Error(), "secret-name") {
		t.Fatalf("the file name is in the error: %v", err)
	}
}

func TestForward(t *testing.T) {
	sender, peer, _ := pair(t, clock.NewFake(time.Unix(1000, 0)))

	_, err := send(sender, nil)
	isRefused(t, err) // nothing registered yet

	stop := peer.Serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		w.Header().Set("Echo-From", r.Header.Get(transport.ForwardedHeader))
		w.Header().Set("Echo-Length", strconv.FormatInt(r.ContentLength, 10))
		w.Header().Set("Echo-X", r.Header.Get("X-Thing"))
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write(append([]byte(r.Method+" "+r.URL.Path+" "), b...))
	}))
	resp, err := send(sender, http.Header{"X-Thing": {"x"}, transport.ForwardedHeader: {"99"}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	if err != nil || resp.Body.Close() != nil {
		t.Fatal(err)
	}
	if resp.Status != http.StatusCreated || string(got) != "PUT /b/bucket/secret-name payload" ||
		resp.Header.Get("Echo-From") != "1" || resp.Header.Get("Echo-Length") != "7" || resp.Header.Get("Echo-X") != "x" {
		t.Fatalf("status %d body %q headers %v", resp.Status, got, resp.Header)
	}
	stop()
	_, err = send(sender, nil)
	isRefused(t, err)
}

func TestPeerGone(t *testing.T) {
	sender, _, srv := pair(t, clock.NewFake(time.Unix(1000, 0)))
	srv.Close()
	_, err := send(sender, nil)
	isRefused(t, err)

	unknown := New(Config{Self: 1, Clock: clock.NewFake(time.Unix(1000, 0)),
		Resolve: func(context.Context, transport.NodeID) (string, error) { return "", errors.New("not live") }})
	_, err = send(unknown, nil)
	isRefused(t, err)
}

func TestAbort(t *testing.T) {
	sender, peer, _ := pair(t, clock.NewFake(time.Unix(1000, 0)))
	peer.Serve(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) }))
	_, err := send(sender, nil)
	isUnknownOutcome(t, err)

	peer.Serve(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "100")
		_, _ = w.Write([]byte("part"))
		_ = http.NewResponseController(w).Flush()
		panic(http.ErrAbortHandler)
	}))
	resp, err := send(sender, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	_, err = io.ReadAll(resp.Body)
	isUnknownOutcome(t, err)
}

// advance moves the fake clock on until done is closed.
func advance(clk *clock.Fake, done <-chan struct{}) {
	for {
		select {
		case <-done:
			return
		default:
		}
		if clk.Waiters() > 0 {
			clk.Advance(time.Second)
		}
		<-time.After(time.Millisecond)
	}
}

func TestSilentPeer(t *testing.T) {
	clk := clock.NewFake(time.Unix(1000, 0))
	sender, peer, _ := pair(t, clk)
	release := make(chan struct{})
	defer close(release)
	var partial atomic.Bool
	peer.Serve(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if partial.Load() {
			_, _ = w.Write([]byte("part"))
			_ = http.NewResponseController(w).Flush()
		}
		<-release
	}))
	for _, tc := range []struct {
		name    string
		partial bool
		header  http.Header
		atLeast time.Duration
	}{
		{"replica call, no answer", false, nil, DefaultTimeout},
		{"body stops", true, nil, DefaultTimeout},
		{"forward with a deadline", false, http.Header{transport.DeadlineHeader: {""}}, 30 * time.Second},
	} {
		partial.Store(tc.partial)
		if tc.header != nil {
			tc.header.Set(transport.DeadlineHeader, strconv.FormatInt(clk.Now().Add(30*time.Second).UnixMilli(), 10))
		}
		start, done := clk.Now(), make(chan struct{})
		go advance(clk, done)
		resp, err := send(sender, tc.header)
		if err == nil {
			_, err = io.ReadAll(resp.Body)
			_ = resp.Body.Close()
		}
		close(done)
		isUnknownOutcome(t, err)
		if got := clk.Now().Sub(start); got < tc.atLeast {
			t.Fatalf("%s: gave up after %v, want %v", tc.name, got, tc.atLeast)
		}
	}
}

func TestCallerCancels(t *testing.T) {
	sender, peer, _ := pair(t, clock.NewFake(time.Unix(1000, 0)))
	ctx, cancel := context.WithCancel(context.Background())
	release := make(chan struct{})
	defer close(release)
	peer.Serve(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { cancel(); <-release }))
	_, err := sender.Forward(ctx, 2, &transport.Request{Method: http.MethodGet, Path: "/b/a/b"})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
}
