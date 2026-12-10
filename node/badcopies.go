package node

import (
	"sort"
	"sync"

	"storage4/catalogue"
)

// badCopies remembers the replicas a GET of this node failed to read (bad CRC
// or read error), so that later reads try the other replicas first. Without
// it a client retrying a large file, whose damage shows only after streaming
// has started, would meet the same copy again every time.
//
// It only orders reads: nothing is written to the catalogue (a passing read
// error must not trigger a repair), a marked copy is still used when no other
// answers, and a restart forgets. Entries are per (disk, volume).
type badCopies struct {
	mu sync.Mutex
	m  map[exclKey]bool
}

// clear forgets a mark: the copy was replaced.
func (b *badCopies) clear(d catalogue.DiskID, v catalogue.VolumeID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.m, exclKey{d, v})
}

func (b *badCopies) mark(d catalogue.DiskID, v catalogue.VolumeID) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.m == nil {
		b.m = map[exclKey]bool{}
	}
	b.m[exclKey{d, v}] = true
}

func (b *badCopies) has(d catalogue.DiskID, v catalogue.VolumeID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.m[exclKey{d, v}]
}

// openOrder is the order in which the replicas of an open volume are read:
// as placed, copies that failed a read last.
func (n *Node) openOrder(ov *openVolume) []replica {
	reps := append([]replica(nil), ov.reps...)
	sort.SliceStable(reps, func(i, j int) bool {
		return !n.bad.has(reps[i].disk(), ov.vol.ID) && n.bad.has(reps[j].disk(), ov.vol.ID)
	})
	return reps
}

// readFailed records and reports a replica a GET could not read.
func (n *Node) readFailed(f *found) {
	n.bad.mark(f.disk, f.vol)
	n.d.Alarms.Raise(AlarmReplicaUnavailable, Warning, "a replica returned a corrupt or unreadable record")
}
