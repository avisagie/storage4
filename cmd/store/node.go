package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"sync"
	"time"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/node"
	"storage4/transport"
	"storage4/transport/httpt"
)

// stopTimeout bounds the clean shutdown: hand the shards over, drain, seal.
const stopTimeout = 2 * time.Minute

// compatEvery is how often a running node checks that its binary may still
// work on the catalogue (design-notes §13).
const compatEvery = 10 * time.Second

// alarms keeps the raised alarms for /status and logs every change.
type alarms struct {
	log    *slog.Logger
	mu     sync.Mutex
	raised map[node.AlarmID]alarm
}

type alarm struct {
	ID       node.AlarmID `json:"id"`
	Severity string       `json:"severity"`
	Detail   string       `json:"detail"`
}

func severityName(s node.Severity) string {
	switch s {
	case node.Critical:
		return "critical"
	case node.Warning:
		return "warning"
	}
	return "info"
}

func (a *alarms) Raise(id node.AlarmID, severity node.Severity, detail string) {
	v := alarm{id, severityName(severity), detail}
	a.mu.Lock()
	changed := a.raised[id] != v
	a.raised[id] = v
	a.mu.Unlock()
	if changed {
		a.log.Warn("alarm raised", "id", string(id), "severity", v.Severity, "detail", detail)
	}
}

func (a *alarms) Clear(id node.AlarmID) {
	a.mu.Lock()
	_, was := a.raised[id]
	delete(a.raised, id)
	a.mu.Unlock()
	if was {
		a.log.Info("alarm cleared", "id", string(id))
	}
}

func (a *alarms) list() []alarm {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := []alarm{}
	for _, v := range a.raised {
		out = append(out, v)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// statusHandler answers GET /status with alarms and metrics.
func statusHandler(version, token string, a *alarms, m node.Metrics) http.HandlerFunc {
	want := sha256.Sum256([]byte("Bearer " + token))
	return func(w http.ResponseWriter, r *http.Request) {
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if token != "" && subtle.ConstantTimeCompare(want[:], got[:]) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		snap := m.Snapshot()
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(map[string]any{"version": version, "alarms": a.list(), "counters": snap.Counters, "gauges": snap.Gauges})
	}
}

// advertised is the address peers use if none is given: the listener's own,
// with the host name where it listens on every address.
func advertised(ln net.Addr, host string) string {
	addr, ok := ln.(*net.TCPAddr)
	if !ok {
		return ln.String()
	}
	if addr.IP.IsUnspecified() {
		return net.JoinHostPort(host, fmt.Sprint(addr.Port))
	}
	return addr.String()
}

func serve(ln net.Listener, h http.Handler, failed chan<- error) *http.Server {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute}
	go func() {
		if err := srv.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			failed <- err
		}
	}()
	return srv
}

func cmdNode(ctx context.Context, e *env, c *call) error {
	var dirs stringList
	c.flags.Var(&dirs, "disk", "")
	name := c.flags.String("name", "", "")
	listen := c.flags.String("listen", ":8080", "")
	internal := c.flags.String("internal-listen", ":8081", "")
	advertise := c.flags.String("advertise", "", "")
	tokenFile := c.flags.String("token-file", "", "")
	internalTokenFile := c.flags.String("internal-token-file", "", "")
	noAuth := c.flags.Bool("insecure-no-auth", false, "")
	shards := c.flags.Int("default-shards", 0, "")
	budget := c.flags.Int64("memory-budget", 0, "")
	minNodes := c.flags.Int("min-replica-nodes", 0, "")
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	if *name == "" || len(dirs) == 0 {
		return fmt.Errorf("%w: --name and at least one --disk are required", errUsage)
	}
	if !*noAuth && (*tokenFile == "" || *internalTokenFile == "") {
		return fmt.Errorf("%w: --token-file and --internal-token-file are required (or --insecure-no-auth)", errUsage)
	}
	token, err := secretFile(*tokenFile)
	if err != nil {
		return err
	}
	internalToken, err := secretFile(*internalTokenFile)
	if err != nil {
		return err
	}
	if token != "" && token == internalToken {
		return fmt.Errorf("%w: the client token and the internal token must differ", errUsage)
	}
	var disks []disk.FS
	for _, dir := range dirs {
		fsys, err := disk.NewOS(dir)
		if err != nil {
			// A node runs on the disks it has; the others raise an alarm.
			fmt.Fprintf(e.stderr, "store node: disk left out: %v\n", err)
			continue
		}
		disks = append(disks, fsys)
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	// The same ID node.Start will get; the transport needs it first.
	self, err := cat.AssignNodeID(ctx, *name)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(e.stderr, nil))
	al := &alarms{log: log, raised: map[node.AlarmID]alarm{}}
	tr := httpt.New(httpt.Config{Self: self, Clock: e.clock, Resolve: resolver(cat)})

	publicLn, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer publicLn.Close()
	internalLn, err := net.Listen("tcp", *internal)
	if err != nil {
		return err
	}
	defer internalLn.Close()
	if *advertise == "" {
		*advertise = advertised(internalLn.Addr(), e.host)
	}

	// The internal listener is up before Start and until after Stop: peers
	// call this node while it seals what it left open, and while it hands
	// over.
	failed := make(chan error, 2)
	var metrics node.Metrics
	var ready sync.WaitGroup
	ready.Add(1)
	mux := http.NewServeMux()
	mux.Handle("/", tr.Handler())
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		ready.Wait()
		if metrics == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		statusHandler(e.version, internalToken, al, metrics)(w, r)
	})
	internalSrv := serve(internalLn, mux, failed)
	defer internalSrv.Close()

	n, err := node.Start(ctx, node.Config{
		NodeName: *name, Version: e.version, Addr: *advertise, Token: token, InternalToken: internalToken,
		DefaultShards: *shards, MemoryBudget: *budget, MinReplicaNodes: *minNodes,
	}, node.Deps{Clock: e.clock, Rand: e.rand, Disks: disks, Catalogue: cat, Transport: tr, Alarms: al, Logger: log})
	if err != nil {
		ready.Done()
		return err
	}
	metrics = n.Metrics()
	ready.Done()
	publicSrv := serve(publicLn, n.Handler(), failed)
	defer publicSrv.Close()
	log.Info("node started", "name", *name, "id", int(self), "listen", publicLn.Addr().String(), "internal", *advertise, "version", e.version)

	err = waitForStop(ctx, e, cat, failed)
	log.Info("node stopping")
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stopTimeout)
	defer cancel()
	// Stop while still listening: the node hands its shards over first.
	if serr := n.Stop(sctx); serr != nil && err == nil {
		err = serr
	}
	_ = publicSrv.Shutdown(sctx)
	_ = internalSrv.Shutdown(sctx)
	return err
}

// waitForStop returns when a signal arrives (nil), a listener fails or the
// catalogue no longer accepts this binary.
func waitForStop(ctx context.Context, e *env, cat catalogue.Catalogue, failed <-chan error) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-failed:
			return fmt.Errorf("listener: %w", err)
		case <-e.clock.After(compatEvery):
		}
		if m, err := cat.Meta(ctx); err == nil {
			if err := node.CheckCompat(m); err != nil {
				return err
			}
		}
	}
}

func resolver(cat catalogue.Catalogue) func(context.Context, transport.NodeID) (string, error) {
	return func(ctx context.Context, id transport.NodeID) (string, error) {
		live, err := cat.LiveNodes(ctx)
		if err != nil {
			return "", err
		}
		for _, n := range live {
			if n.ID == id {
				return n.Addr, nil
			}
		}
		return "", fmt.Errorf("node %d is not live", id)
	}
}
