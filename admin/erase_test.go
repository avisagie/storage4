package admin_test

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"storage4/admin"
	"storage4/catalogue"
	"storage4/catalogue/mem"
	"storage4/clock"
	"storage4/disk"
	"storage4/node"
)

// serve answers a request in-process.
func serve(h http.Handler) func(*http.Request) (*http.Response, error) {
	return func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec.Result(), nil
	}
}

// Erase against a real node: the name is gone and every disk has applied it.
func TestEraseThroughNode(t *testing.T) {
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC))
	meta := catalogue.Meta{ClusterID: [16]byte{1}, ClusterName: "t", SchemaVersion: 1, MinCompat: 1, Incarnation: 1}
	cat := mem.New(clk, meta, catalogue.Options{})
	if _, err := cat.AssignNodeID(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	var disks []disk.FS
	for d := range 3 {
		m := disk.NewMem(disk.MemOptions{})
		if err := disk.WriteIdentity(m, disk.Identity{ClusterID: meta.ClusterID, DiskID: [16]byte{byte(d + 1)}}); err != nil {
			t.Fatal(err)
		}
		disks = append(disks, m)
	}
	n, err := node.Start(ctx, node.Config{NodeName: "a", MinReplicaNodes: 1}, node.Deps{Clock: clk, Rand: rand.NewChaCha8([32]byte{3}), Disks: disks, Catalogue: cat})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := n.Stop(ctx); err != nil {
			t.Error(err)
		}
	}()
	h := n.Handler()
	const path = "/b/b/dir/na:me.1"
	call := func(method string, body []byte) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(method, path, bytes.NewReader(body)))
		return rec.Code
	}
	if code := call(http.MethodPut, []byte("payload")); code != http.StatusCreated {
		t.Fatal(code)
	}
	api := admin.API{BaseURL: "http://node/", Do: serve(h)}
	var asked []string
	if err := admin.Erase(ctx, api, "b", "dir/na:me.1", answer(false, &asked)); !errors.Is(err, admin.ErrNotConfirmed) {
		t.Fatal(err)
	}
	if code := call(http.MethodGet, nil); code != http.StatusOK {
		t.Fatal("erased without confirmation:", code)
	}
	if err := admin.Erase(ctx, api, "b", "dir/na:me.1", answer(true, &asked)); err != nil {
		t.Fatal(err)
	}
	if code := call(http.MethodGet, nil); code != http.StatusNotFound {
		t.Fatal(code)
	}
	pending, err := admin.PendingErasures(ctx, cat)
	if err != nil || len(pending) != 0 {
		t.Fatalf("%+v %v", pending, err)
	}
}

func TestEraseErrors(t *testing.T) {
	ctx := context.Background()
	var asked []string
	var sent []*http.Request
	api := admin.API{BaseURL: "http://node", Token: "secret", Do: func(r *http.Request) (*http.Response, error) {
		sent = append(sent, r)
		return serve(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}))(r)
	}}
	yes := answer(true, &asked)
	for _, bad := range [][2]string{{"b", "../x"}, {"b", "a b"}, {".b", "x"}} {
		if err := admin.Erase(ctx, api, bad[0], bad[1], yes); err == nil {
			t.Fatal("accepted", bad)
		}
	}
	if len(asked)+len(sent) != 0 {
		t.Fatal("asked or sent for an invalid name")
	}
	err := admin.Erase(ctx, api, "b", "secret-name", yes)
	if err == nil || !strings.Contains(err.Error(), "503") || strings.Contains(err.Error(), "secret-name") {
		t.Fatal(err)
	}
	if got := sent[0]; got.Method != http.MethodDelete || got.URL.Path != "/b/b/secret-name" || got.Header.Get("Authorization") != "Bearer secret" {
		t.Fatal(got.Method, got.URL, got.Header)
	}
	// A transport error from net/http carries the URL; the name is cut out.
	api.BaseURL = "http://127.0.0.1:0"
	api.Do = (&http.Client{}).Do
	err = admin.Erase(ctx, api, "b", "secret-name", yes)
	if err == nil || strings.Contains(err.Error(), "secret-name") {
		t.Fatal(err)
	}
}

func TestPendingErasures(t *testing.T) {
	e, ids := newEnv(t, 3, 1)
	l, err := e.cat.AcquireShard(e.ctx, "b", 0, 1, time.Hour)
	e.must(err)
	var locs []catalogue.Locator
	for i := range 1001 {
		locs = append(locs, catalogue.Locator{Volume: ids[0], Seq: uint32(i + 1)})
	}
	e.must(e.cat.AddErasures(e.ctx, l, locs))
	e.must(e.cat.MarkErasureApplied(e.ctx, did(1, 1), locs))
	e.must(e.cat.MarkErasureApplied(e.ctx, did(2, 1), locs[:999]))
	e.must(e.cat.SetDiskState(e.ctx, did(3, 1), catalogue.DiskGone))
	got, err := admin.PendingErasures(e.ctx, e.cat)
	e.must(err)
	want := []admin.DiskPending{
		{Disk: did(2, 1), Node: 2, State: catalogue.DiskActive, Pending: 2},
		{Disk: did(3, 1), Node: 3, State: catalogue.DiskGone, Pending: 1000, More: true},
	}
	if len(got) != 2 || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("%+v", got)
	}
}
