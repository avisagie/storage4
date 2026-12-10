package sim

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"storage4/disk"
	tmem "storage4/transport/mem"
)

type sha = [32]byte

// nameModel is the oracle's knowledge of one file name. latest is the
// newest acknowledged content (nil: none yet). unknown holds contents of
// PUTs that failed without an answer: each may or may not have been stored,
// but only after latest.
type nameModel struct {
	latest  *sha
	unknown map[sha]bool
	// Erasure (docs/tools.md §3, invariant 16). dying: contents that were
	// readable when an erasure was acknowledged; a GET may still return them
	// until every replica has applied it, never anything older. eraseUnknown:
	// a DELETE failed without an answer, so the latest may or may not be
	// erased. erasedClean: the last event on the name was an acknowledged
	// erasure (no PUT attempted since): at the settle no live record of it may
	// be left on any disk.
	dying        map[sha]bool
	eraseUnknown bool
	erasedClean  bool
}

func (m *nameModel) certain() bool { return m.latest != nil && len(m.unknown) == 0 && !m.eraseUnknown }

// A PUT that failed without an answer may have been stored, and may become
// visible later; the node makes no promise either way (docs/sim.md §4).

func (w *World) key(bucket, name string) string { return bucket + "/" + name }

func (w *World) nm(bucket, name string) *nameModel {
	k := w.key(bucket, name)
	m := w.model[k]
	if m == nil {
		m = &nameModel{unknown: map[sha]bool{}, dying: map[sha]bool{}}
		w.model[k] = m
	}
	return m
}

// content makes a deterministic payload of varying size.
func (w *World) content() []byte {
	w.counter++
	size := 100 + w.rng.IntN(6000)
	if w.rng.IntN(20) == 0 {
		size = 8000 + w.rng.IntN(10000)
	}
	seed := fmt.Sprintf("seed=%d ctr=%d;", w.cfg.Seed, w.counter)
	return []byte(strings.Repeat(seed, size/len(seed)+1)[:size])
}

func (w *World) pickName() (bucket, name string) {
	bucket = w.buckets[w.rng.IntN(len(w.buckets))]
	return bucket, fmt.Sprintf("dir/f%d", w.rng.IntN(w.cfg.Names))
}

// put sends a PUT and updates the oracle. It returns an error on a
// violation visible in the answer itself (invariant 3 and ack semantics).
func (w *World) put(bucket, name string, body []byte) error {
	return w.putVia(w.entry(), bucket, name, body)
}

// putVia is put entering at sn.
func (w *World) putVia(sn *simNode, bucket, name string, body []byte) error {
	m := w.nm(bucket, name)
	h := sha256.Sum256(body)
	w.bodies[h] = body
	certainBefore := m.certain()
	identicalToLatest := certainBefore && *m.latest == h
	m.erasedClean = false // an attempted PUT may leave a record behind
	r, rerr := w.routed(sn, http.MethodPut, bucket, name, body)
	w.note("PUT %s/%s node=%s len=%d -> %d", bucket, name, sn.name, len(body), r.code)
	if w.lastUncertain {
		w.note("  owner could not read the latest version: stored without dedup")
	}
	if rerr != nil {
		return rerr
	}
	if _, ok := w.deleted[bucket]; ok {
		return w.checkDeletedAnswer(http.MethodPut, bucket, r.code)
	}
	return w.applyPut(m, h, identicalToLatest, r.code)
}

func (w *World) applyPut(m *nameModel, h sha, identicalToLatest bool, code int) error {
	switch code {
	case http.StatusCreated:
		// Invariant 3 (amended 2026-12-03): an identical PUT stores nothing,
		// unless the owner could not read the latest version (degraded); then
		// it may store a duplicate. The exception is taken only when the owner
		// reports it, and is recorded in the trace.
		if identicalToLatest && !w.lastUncertain {
			return fmt.Errorf("invariant 3: PUT identical to the latest version answered 201 (stored a duplicate)")
		}
		m.latest, m.unknown = &h, map[sha]bool{}
		m.dying, m.eraseUnknown = map[sha]bool{}, false
	case http.StatusOK:
		if !(m.latest != nil && *m.latest == h) && !m.unknown[h] {
			return fmt.Errorf("invariant 3: PUT answered 200 (identical) but the content is not the latest version")
		}
		m.latest, m.unknown = &h, map[sha]bool{}
		m.dying, m.eraseUnknown = map[sha]bool{}, false
	default:
		m.unknown[h] = true
	}
	return nil
}

// get sends a GET and checks the answer against the oracle (invariants 1, 2).
func (w *World) get(bucket, name string) error {
	return w.getVia(w.entry(), bucket, name)
}

// getVia is get entering at sn.
func (w *World) getVia(sn *simNode, bucket, name string) error {
	m := w.nm(bucket, name)
	r, rerr := w.routed(sn, http.MethodGet, bucket, name, nil)
	w.note("GET %s/%s node=%s -> %d", bucket, name, sn.name, r.code)
	if rerr != nil {
		return rerr
	}
	if _, ok := w.deleted[bucket]; ok {
		return w.checkDeletedAnswer(http.MethodGet, bucket, r.code)
	}
	return w.applyGet(bucket, name, m, r)
}

func (w *World) applyGet(bucket, name string, m *nameModel, r response) error {
	switch {
	case r.code == http.StatusOK:
		h := sha256.Sum256(r.body)
		if !(m.latest != nil && *m.latest == h) && !m.unknown[h] && !m.dying[h] {
			want := -1
			if m.latest != nil {
				want = len(w.bodies[*m.latest])
			}
			return fmt.Errorf("invariants 1/2: GET %s/%s returned content (%d bytes) that is neither the latest acknowledged version (%d bytes) nor an unacknowledged newer one (%d candidates)", bucket, name, len(r.body), want, len(m.unknown))
		}
		// Observing an unacknowledged content makes it the latest we know of,
		// but a failed PUT may surface later, so the other unknowns stay
		// possible until a newer PUT is acknowledged.
		if m.dying[h] && !m.unknown[h] && (m.latest == nil || *m.latest != h) {
			break // content of an erasure still being applied: not a new latest
		}
		if m.latest == nil || *m.latest != h {
			m.latest = &h
			delete(m.unknown, h)
		}
	case r.code == http.StatusNotFound:
		if m.latest != nil && !m.eraseUnknown {
			return fmt.Errorf("invariant 1: acknowledged %s/%s is gone (404)", bucket, name)
		}
		if m.eraseUnknown && m.latest != nil {
			// The erasure was recorded after all: what was readable may still
			// show on a replica that has not applied it, nothing else.
			m.dying[*m.latest] = true
			m.latest, m.eraseUnknown = nil, false
		}
	}
	return nil
}

// sweep reads every acknowledged name back.
func (w *World) sweep() error {
	for _, b := range w.buckets {
		if _, gone := w.deleted[b]; gone {
			continue
		}
		for i := range w.cfg.Names {
			name := fmt.Sprintf("dir/f%d", i)
			if m := w.model[w.key(b, name)]; m != nil && m.latest != nil {
				if err := w.get(b, name); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// ---- faults ----

// subRng derives an independent seeded generator.
func (w *World) subRng(n uint64) *rand.Rand {
	return rand.New(rand.NewPCG(w.cfg.Seed^0x9e3779b97f4a7c15, n+uint64(w.stepNo)<<20))
}

var errSimFsync = errors.New("sim: fsync failed")

// armDisk makes one operation of kind k on one disk fail, once, the n-th
// time it happens.
func (w *World) armDisk(sn *simNode, d int, k disk.OpKind, n int) {
	count := 0
	sn.flts[d].SetInjector(func(op disk.Op) disk.Decision {
		if op.Kind != k {
			return disk.Decision{}
		}
		count++
		if count != n {
			return disk.Decision{}
		}
		switch k {
		case disk.OpSync:
			return disk.Decision{Err: errSimFsync, DropUnsynced: true}
		case disk.OpWrite:
			return disk.Decision{Err: disk.ErrNoSpace, Short: op.Len / 2}
		}
		return disk.Decision{Err: fmt.Errorf("sim: %v failed", k)}
	})
}

func (w *World) diskFault() {
	// Running nodes only: a fault armed on a node that is down would fire
	// during its next Start, a fault model not covered yet (docs/handover.md
	// §13, open item).
	sn := w.pickLive()
	d := w.rng.IntN(len(sn.flts))
	k := []disk.OpKind{disk.OpSync, disk.OpWrite, disk.OpRead}[w.rng.IntN(3)]
	n := 1 + w.rng.IntN(6)
	w.armDisk(sn, d, k, n)
	w.note("FAULT disk node=%s disk=%d kind=%v at=%d", sn.name, d, k, n)
}

// kill ends the node's process without Stop semantics: its catalogue and
// disks go dead first, so the zombie shutdown can touch neither; then every
// disk crashes (unsynced data is lost or torn).
func (w *World) kill(sn *simNode) {
	sn.cat.dead.Store(true)
	for _, f := range sn.flts {
		f.SetInjector(func(disk.Op) disk.Decision { return disk.Decision{Err: errors.New("sim: process is dead")} })
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	_ = sn.n.Stop(ctx) // errors expected
	cancel()
	sn.n = nil
	w.drainStale(sn)
	for i, m := range sn.mems {
		rg := w.subRng(uint64(sn.idx*100 + i))
		m.Crash(rg, disk.CrashAny)
		sn.flts[i].Restart()
		sn.flts[i].SetInjector(nil)
	}
}

// drainStale removes the clock waiter a stopped node's maintenance loop left
// behind, so that quiesce counts waiters exactly and the clock never fires it
// into nothing, then lets some time pass.
func (w *World) drainStale(sn *simNode) {
	sn.clk.cancelPending()
	w.advance(nodeTTL / 3)
}

// restart brings a killed or stopped node back. After a kill the old
// instance must first age out of the catalogue (NodeTTL).
func (w *World) restart(sn *simNode, afterKill bool) error {
	if afterKill {
		w.advance(nodeTTL + time.Second)
	}
	return w.startNode(sn)
}

// crashNode: arm a crash at a random disk operation of a random disk, drive
// writes at the node so the crash lands mid-append, kill, restart, and check
// the restart invariants (6).
func (w *World) crashNode() error {
	sn := w.pickLive()
	// Modes: 0 kill at rest; 1 crash mid-append while sn owns the writes; 2
	// crash mid-append while sn only hosts replicas of other owners' writes
	// (a replica host dying during an append, docs/replication.md §9).
	switch mode := w.rng.IntN(3); mode {
	case 1, 2:
		d := w.rng.IntN(len(sn.flts))
		sn.flts[d].SetInjector(disk.CrashAt(1+w.rng.IntN(25), w.rng.IntN(2) == 0, func(op disk.Op) bool { return op.Kind.Mutating() }))
		w.note("ARM crash node=%s disk=%d mode=%d", sn.name, d, mode)
		for range 1 + w.rng.IntN(4) {
			b, name := w.pickName()
			owner := w.ownerOf(b, name)
			if (mode == 1 && owner != sn.idx) || (mode == 2 && owner == sn.idx) {
				continue
			}
			if err := w.put(b, name, w.content()); err != nil {
				return err
			}
		}
	}
	open := map[uint64]bool{}
	for _, v := range sn.n.DebugState().OpenVolumes {
		open[v.ID] = true
	}
	w.note("KILL node=%s open=%d", sn.name, len(open))
	w.kill(sn)
	if err := w.restart(sn, true); err != nil {
		return err
	}
	w.quiesce()
	return w.checkRestarted(sn, open)
}

func (w *World) cleanRestart() error {
	sn := w.pickLive()
	open := map[uint64]bool{}
	for _, v := range sn.n.DebugState().OpenVolumes {
		open[v.ID] = true
	}
	w.note("RESTART node=%s open=%d", sn.name, len(open))
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	err := sn.n.Stop(ctx)
	cancel()
	if err != nil {
		w.note("  stop error: %v", err)
	}
	sn.n = nil
	w.drainStale(sn)
	for _, f := range sn.flts {
		f.SetInjector(nil)
	}
	if err := w.restart(sn, false); err != nil {
		return err
	}
	w.quiesce()
	return w.checkRestarted(sn, open)
}

func (w *World) outageWindow() error {
	w.outage.Store(true)
	w.note("OUTAGE on")
	for range 1 + w.rng.IntN(3) {
		b, name := w.pickName()
		if w.rng.IntN(2) == 0 {
			if err := w.put(b, name, w.content()); err != nil {
				return err
			}
		} else if err := w.get(b, name); err != nil {
			return err
		}
	}
	w.advance(time.Duration(10+w.rng.IntN(60)) * time.Second)
	w.outage.Store(false)
	w.note("OUTAGE off")
	w.advance(nodeTTL / 3)
	return nil
}

// netFault injects a network fault between two nodes: one lost request, one
// lost response, one duplicated request, or a partition for a few requests.
func (w *World) netFault() error {
	if len(w.nodes) < 2 {
		return nil
	}
	a := w.rng.IntN(len(w.nodes))
	b := (a + 1 + w.rng.IntN(len(w.nodes)-1)) % len(w.nodes)
	from, to := w.nodes[a].id, w.nodes[b].id
	switch k := w.rng.IntN(6); k {
	case 4:
		// Late delivery of replica traffic (docs/handover.md §9): the next
		// replica request on the link times out for the sender and reaches
		// the host later (deliverParked), after the sender moved on.
		w.net.Delay(from, to, replicaPrefix)
		w.note("NET delay-replica %s->%s", w.nodes[a].name, w.nodes[b].name)
	case 5:
		// Late delivery of a forwarded client request: it reaches the owner
		// after the forwarder's deadline and must be refused (§12 item 6).
		w.net.Delay(from, to, "/b/")
		w.note("NET delay-forward %s->%s", w.nodes[a].name, w.nodes[b].name)
	case 0, 1, 2:
		f := []tmem.Fault{tmem.DropRequest, tmem.DropResponse, tmem.Duplicate}[k]
		w.net.Inject(from, to, f)
		w.note("NET %v %s->%s", f, w.nodes[a].name, w.nodes[b].name)
	default:
		w.net.Cut(from, to)
		if w.rng.IntN(2) == 0 {
			w.net.Cut(to, from)
		}
		w.note("NET partition %s|%s", w.nodes[a].name, w.nodes[b].name)
		for range 1 + w.rng.IntN(4) {
			bk, name := w.pickName()
			var err error
			if w.rng.IntN(2) == 0 {
				err = w.put(bk, name, w.content())
			} else {
				err = w.get(bk, name)
			}
			if err != nil {
				return err
			}
		}
		w.net.Heal()
		w.note("NET healed")
	}
	return nil
}

// replicaPrefix is the path prefix of the replica service (node/replicasvc.go).
const replicaPrefix = "/internal/replica/"

// lateForward is how late a parked forwarded client request arrives: past
// the forwarder's deadline (ForwardTimeout, default 30 s) by more than the
// largest clock difference between two nodes. A request arriving within the
// skew window is not modelled: the deadline bound is approximate by design
// (docs/handover.md §12 item 6).
const lateForward = 30*time.Second + 2*maxClockOffset + time.Second

// deliverParked hands one parked (late) request to its peer.
func (w *World) deliverParked() {
	i := w.rng.IntN(w.net.Parked())
	if strings.HasPrefix(w.net.ParkedPath(i), "/b/") {
		w.advance(lateForward)
	}
	st, err := w.net.DeliverParked(i)
	w.note("NET late delivery #%d -> %d err=%v", i, st, err != nil)
}

// catalogueCut cuts one node off the catalogue while it still reaches its
// peers and clients still reach it: its leases run out without it being
// told (the zombie owner, docs/handover.md §5). Requests keep arriving,
// some at the cut node.
func (w *World) catalogueCut() error {
	sn := w.pickLive()
	sn.cat.cut.Store(true)
	w.note("CATCUT node=%s on", sn.name)
	for range 1 + w.rng.IntN(3) {
		w.advance(time.Duration(5+w.rng.IntN(20)) * time.Second)
		for range 1 + w.rng.IntN(3) {
			b, name := w.pickName()
			via := w.entry()
			if w.rng.IntN(2) == 0 {
				via = sn
			}
			var err error
			if w.rng.IntN(2) == 0 {
				err = w.putVia(via, b, name, w.content())
			} else {
				err = w.getVia(via, b, name)
			}
			if err != nil {
				return err
			}
			// The cut node is a zombie owner: a takeover must fence its
			// volume before writing. The overlap ends when the cut does (the
			// zombie learns the lease is lost), so check it now.
			if err := w.checkFenced(); err != nil {
				return err
			}
		}
	}
	sn.cat.cut.Store(false)
	w.note("CATCUT node=%s off", sn.name)
	w.advance(nodeTTL / 3)
	return nil
}

// killAfterServe: the owner executes a forwarded PUT, its answer is lost,
// and the owner dies before anything else happens (in a sequential world
// that is the same as dying between serving and answering).
func (w *World) killAfterServe() error {
	b, name := w.pickName()
	o := w.ownerOf(b, name)
	if o < 0 || w.nodes[o].n == nil || w.downNode() != nil {
		return w.put(b, name, w.content())
	}
	owner := w.nodes[o]
	entry := w.nodes[(o+1+w.rng.IntN(len(w.nodes)-1))%len(w.nodes)]
	w.net.Inject(entry.id, owner.id, tmem.DropResponse)
	w.note("KILL-AFTER-SERVE owner=%s entry=%s", owner.name, entry.name)
	if err := w.putVia(entry, b, name, w.content()); err != nil {
		return err
	}
	w.net.Heal()
	open := map[uint64]bool{}
	for _, v := range owner.n.DebugState().OpenVolumes {
		open[v.ID] = true
	}
	w.kill(owner)
	if err := w.restart(owner, true); err != nil {
		return err
	}
	w.quiesce()
	return w.checkRestarted(owner, open)
}

// raceStep sends two PUTs of one name with different contents at the same
// time, through two entry nodes (overlapping first writes when the shard is
// new: both may try to choose an owner). Ordering past the start is the Go
// scheduler's, so runs with race steps are not reproducible (docs/sim.md).
// Routing counters cannot be attributed to one of two concurrent requests,
// so invariants 10 and 11 are not checked for them; everything else is.
func (w *World) raceStep() error {
	b, name := w.pickName()
	if _, gone := w.deleted[b]; gone {
		w.note("RACE skipped: %s is deleted", b)
		return nil
	}
	m := w.nm(b, name)
	m.erasedClean = false // the racers may leave records behind
	type racer struct {
		sn   *simNode
		h    sha
		body []byte
		code int
	}
	rs := []*racer{{sn: w.entry(), body: w.content()}, {sn: w.entry(), body: w.content()}}
	for _, r := range rs {
		r.h = sha256.Sum256(r.body)
		w.bodies[r.h] = r.body
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, r := range rs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r.code = w.call(r.sn, http.MethodPut, b, name, r.body).code
		}()
	}
	close(start)
	wg.Wait()
	w.note("RACE PUT %s/%s via %s,%s -> %d,%d", b, name, rs[0].sn.name, rs[1].sn.name, rs[0].code, rs[1].code)
	var acked, failed []sha
	for _, r := range rs {
		switch r.code {
		case http.StatusCreated:
			acked = append(acked, r.h)
		case http.StatusOK:
			// Each racer's content is new: "identical to the latest" can
			// only mean the other racer's content, which differs.
			return fmt.Errorf("invariant 3: racing PUT of new content answered 200 (identical)")
		default:
			failed = append(failed, r.h)
		}
	}
	// Either acknowledged racer may be the latest; a failed one may have
	// been stored after either.
	if len(acked) > 0 {
		m.latest, m.unknown = &acked[0], map[sha]bool{}
		m.dying, m.eraseUnknown = map[sha]bool{}, false
		for _, h := range acked[1:] {
			m.unknown[h] = true
		}
	}
	for _, h := range failed {
		m.unknown[h] = true
	}
	return nil
}

// stayDown kills a node and leaves it down for later steps, so that its
// shards are taken over by other nodes (docs/handover.md §3). At most one
// node is down at a time.
func (w *World) stayDown() error {
	if w.downNode() != nil || w.live() < 2 {
		return nil
	}
	sn := w.pickLive()
	sn.downOpen = map[uint64]bool{}
	for _, v := range sn.n.DebugState().OpenVolumes {
		sn.downOpen[v.ID] = true
	}
	w.note("DOWN node=%s open=%d", sn.name, len(sn.downOpen))
	w.kill(sn)
	return nil
}

// comeBack restarts the node that stayed down and checks the restart
// invariants (6).
func (w *World) comeBack(sn *simNode) error {
	w.note("BACK node=%s", sn.name)
	if err := w.restart(sn, true); err != nil {
		return err
	}
	w.quiesce()
	open := sn.downOpen
	sn.downOpen = nil
	return w.checkRestarted(sn, open)
}

// Step runs one random step, then checks every invariant.
// failover is the catalogue part of the failover runbook (docs/failover.md):
// the catalogue may be away while a standby is promoted, nothing committed is
// lost, and it has a new incarnation. Nodes learn of the change at their next
// heartbeat. After an absence they get one maintenance period first, as after
// any outage, so a lease that ran out is noticed. A failover with no absence
// leaves requests to reach nodes that have not seen the change.
func (w *World) failover() {
	rng := w.subRng(0xfa2)
	var away time.Duration
	if rng.IntN(2) == 0 {
		away = time.Duration(5+rng.IntN(40)) * time.Second
	}
	w.note("FAILOVER away=%v", away)
	w.outage.Store(true)
	w.advance(away)
	w.incarnation++
	w.cat.SetIncarnation(w.incarnation)
	w.outage.Store(false)
	if away > 0 {
		w.advance(nodeTTL / 3)
	}
}

// incarnationsSeen is how often any node noticed a failover.
func (w *World) incarnationsSeen() (n int) {
	for _, sn := range w.nodes {
		sn.alarm.mu.Lock()
		n += sn.alarm.incarnations
		sn.alarm.mu.Unlock()
	}
	return n
}

func (w *World) Step() error {
	w.stepNo++
	if w.cfg.Races && w.rng.IntN(10) == 0 {
		if err := w.raceStep(); err != nil {
			return err
		}
		w.quiesce()
		return w.CheckAll()
	}
	var err error
	// Bucket deletion is decided on its own generator, so it does not move
	// the main stream of the other events.
	if w.stepNo > 10 && w.subRng(0xde1).IntN(90) == 0 {
		if err := w.deleteBucket(); err != nil {
			return err
		}
	}
	// Name erasure likewise has its own stream.
	if w.stepNo > 5 && w.subRng(0xe4a).IntN(14) == 0 {
		if err := w.eraseName(); err != nil {
			return err
		}
	}
	// Index damage likewise.
	if w.stepNo > 8 && w.subRng(0x1d7).IntN(25) == 0 {
		w.damageIndex()
	}
	// Replica loss and the operator's repair runs likewise.
	if w.stepNo > 8 && w.subRng(0x4df).IntN(30) == 0 {
		if err := w.loseReplica(); err != nil {
			return err
		}
	}
	if w.stepNo > 8 && w.subRng(0x4de).IntN(25) == 0 {
		if err := w.runRepair(); err != nil {
			return err
		}
	}
	if w.stepNo > 8 && w.subRng(0x4d0).IntN(40) == 0 {
		if err := w.unmountDisk(); err != nil {
			return err
		}
	}
	if w.stepNo > 8 && w.subRng(0x4d2).IntN(60) == 0 {
		if err := w.moveDisk(); err != nil {
			return err
		}
	}
	if w.cfg.Failovers && w.stepNo > 5 && w.subRng(0xfa1).IntN(30) == 0 {
		w.failover()
	}
	switch p := w.rng.IntN(100); {
	case p < 40:
		b, name := w.pickName()
		err = w.put(b, name, w.content())
	case p < 52:
		b, name := w.pickName()
		if m := w.nm(b, name); m.certain() {
			err = w.put(b, name, w.bodies[*m.latest])
			break
		}
		err = w.put(b, name, w.content())
	case p < 68:
		b, name := w.pickName()
		err = w.get(b, name)
	case p < 80:
		d := time.Duration(1+w.rng.IntN(45)) * time.Second
		if w.rng.IntN(6) == 0 {
			d = 4 * time.Minute
		}
		w.note("ADVANCE %v", d)
		w.advance(d)
	case p < 85:
		w.diskFault()
	case p < 91:
		err = w.netFault()
	case p < 93:
		err = w.outageWindow()
	case p < 95:
		err = w.cleanRestart()
	case p < 97:
		err = w.crashNode()
	case p < 98:
		err = w.killAfterServe()
	case p < 99:
		err = w.catalogueCut()
	default:
		err = w.stayDown()
	}
	if err == nil {
		if sn := w.downNode(); sn != nil && w.rng.IntN(8) == 0 {
			err = w.comeBack(sn)
		}
	}
	if err == nil && w.net.Parked() > 0 && w.rng.IntN(3) == 0 {
		w.deliverParked()
	}
	if err != nil {
		return err
	}
	w.quiesce()
	return w.CheckAll()
}

// Run executes cfg.Steps steps. The error names the seed, the step and the
// trace hash, which is all that is needed to replay.
func (w *World) Run() error {
	fail := func(err error) error {
		return fmt.Errorf("seed=%d step=%d trace=%016x: %w", w.cfg.Seed, w.stepNo, w.hash, err)
	}
	for range w.cfg.Steps {
		if err := w.Step(); err != nil {
			return fail(err)
		}
	}
	w.full = true
	defer func() { w.full = false }()
	if err := w.CheckAll(); err != nil {
		return fail(err)
	}
	// Liveness: once the network and the catalogue are healthy and time
	// passes, no volume stays unsealed unless its owner is writing it
	// (stuck leftovers kept a shard degraded forever, seed 5).
	w.net.Heal()
	w.outage.Store(false)
	for _, sn := range w.nodes {
		for _, f := range sn.flts {
			f.SetInjector(nil)
		}
	}
	for w.net.Parked() > 0 {
		w.deliverParked() // late messages arrive after everything else
	}
	w.note("SETTLE")
	if err := w.remountDisk(); err != nil {
		return fail(err)
	}
	w.advance(nodeTTL)
	// A node that is still down stays down. Nobody reads anything now: the
	// nodes' own sweep must take over its shards (invariant 13,
	// docs/reconcile.md §3 A), within a couple of sweep periods.
	if w.downNode() != nil {
		for range 3 {
			w.advance(nodeTTL)
		}
	}
	if err := w.checkSettled(); err != nil {
		return fail(err)
	}
	if err := w.settleRepair(); err != nil {
		return fail(err)
	}
	// GC liveness: after the retention and a few passes everything of a
	// deleted bucket is gone from the disks of live nodes (invariant 15).
	for range 4 {
		w.advance(simTrashRetention/4 + simGCEvery)
	}
	if err := w.checkGCSettled(); err != nil {
		return fail(err)
	}
	if err := w.checkErasedSettled(); err != nil {
		return fail(err)
	}
	if err := w.checkScan(); err != nil {
		return fail(err)
	}
	return nil
}

// Close stops all nodes.
func (w *World) Close() {
	for _, sn := range w.nodes {
		if sn.n != nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			_ = sn.n.Stop(ctx)
			cancel()
			sn.n = nil
		}
	}
}

// ---- bucket deletion ----

// deletion remembers when a bucket was deleted and how many volumes each of
// its shards had then.
type deletion struct {
	at      time.Time
	volumes map[int]int
}

// deleteBucket deletes one live bucket through a random node, keeping at
// least two buckets alive so the workload stays meaningful.
func (w *World) deleteBucket() error {
	var live []string
	for _, b := range w.buckets {
		if _, gone := w.deleted[b]; !gone {
			live = append(live, b)
		}
	}
	if len(live) <= 2 {
		return nil
	}
	b := live[w.subRng(0xde2).IntN(len(live))]
	sn := w.entry()
	r := w.call(sn, http.MethodDelete, b, "", nil)
	w.note("DELETE bucket %s node=%s -> %d", b, sn.name, r.code)
	if r.code != http.StatusAccepted {
		return nil // not recorded as deleted: the catalogue was not reached
	}
	ctx := context.Background()
	d := deletion{at: w.clk.Now(), volumes: map[int]int{}}
	if bk, err := w.cat.GetBucket(ctx, b); err == nil {
		for s := range bk.Shards {
			vols, err := w.cat.ListShardVolumes(ctx, b, s)
			if err != nil {
				return err
			}
			d.volumes[s] = len(vols)
		}
	}
	w.deleted[b] = d
	return nil
}

// checkDeletedAnswer is the oracle for requests on a deleted bucket. Other
// nodes may cache the bucket's state for bucketCacheTTL and the previous
// owner's lease is valid locally a little longer, so any answer is accepted
// within one lease TTL of the delete. After that only 410 (or a transient
// 5xx) is allowed: a 2xx or 404 means the node still serves the bucket
// (invariant 8).
func (w *World) checkDeletedAnswer(method, bucket string, code int) error {
	d := w.deleted[bucket]
	if w.inDeleteWindow(bucket) {
		return nil
	}
	if code == http.StatusGone || code >= 500 {
		return nil
	}
	return fmt.Errorf("invariant 8: %s on deleted bucket %s answered %d, %v after the delete", method, bucket, code, w.clk.Now().Sub(d.at))
}

// inDeleteWindow reports whether bucket was deleted less than one lease TTL
// ago.
func (w *World) inDeleteWindow(bucket string) bool {
	d, ok := w.deleted[bucket]
	return ok && w.clk.Now().Sub(d.at) < nodeTTL
}

// ---- name erasure ----

// eraseName sends DELETE for a name, preferring names with a known version,
// and updates the oracle (docs/tools.md §3.7).
func (w *World) eraseName() error {
	rng := w.subRng(0xe4b)
	bucket := w.buckets[rng.IntN(len(w.buckets))]
	name := fmt.Sprintf("dir/f%d", rng.IntN(w.cfg.Names))
	for range 8 {
		if m := w.model[w.key(bucket, name)]; m != nil && m.latest != nil {
			break
		}
		bucket = w.buckets[rng.IntN(len(w.buckets))]
		name = fmt.Sprintf("dir/f%d", rng.IntN(w.cfg.Names))
	}
	sn := w.entry()
	m := w.nm(bucket, name)
	r, rerr := w.routed(sn, http.MethodDelete, bucket, name, nil)
	w.note("ERASE %s/%s node=%s -> %d", bucket, name, sn.name, r.code)
	if rerr != nil {
		return rerr
	}
	if _, ok := w.deleted[bucket]; ok {
		return w.checkDeletedAnswer(http.MethodDelete, bucket, r.code)
	}
	switch {
	case r.code == http.StatusAccepted:
		w.markDying(m)
		m.latest, m.eraseUnknown, m.erasedClean = nil, false, true
	case r.code == http.StatusNotFound || r.code == http.StatusGone:
		// The bucket does not exist (yet) or is gone: nothing recorded.
	default:
		// No answer: the erasure may or may not have been recorded.
		if m.latest != nil {
			m.eraseUnknown = true
		}
	}
	return nil
}

// markDying remembers what was readable before an erasure: it may still be
// read until every replica has applied the erasure.
func (w *World) markDying(m *nameModel) {
	if m.latest != nil {
		m.dying[*m.latest] = true
	}
}
