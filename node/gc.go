package node

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/names"
)

// GC of the files of deleted buckets (docs/reconcile.md §3 B). Pull-based:
// every pass is a pure function of the catalogue's bucket states, the
// directory contents of the local disks and the injected clock.
//
//	step 1  a directory named like a bucket the catalogue records as
//	        deleted is renamed, whole and at once, to
//	        .trash/{bucket}.{timestamp}. Nothing else is ever moved.
//	step 2  a trash entry older than TrashRetention is removed, but only if
//	        the catalogue still says deleted; one whose bucket was restored
//	        is left alone with an alarm.

const (
	trashDir    = ".trash"
	trashTSForm = "20060102T150405Z" // ISO 8601 basic, UTC, to the second
	// gcBudget bounds the files one tick removes, so a big purge never
	// delays the heartbeat and lease renewals that share the tick; the rest
	// continues on the next tick.
	gcBudget = 200
	// gcStuckPasses is how many passes in a row an entry may fail before
	// gc-stuck is raised.
	gcStuckPasses = 3
)

// gcState is the maintenance loop's own bookkeeping (tick only).
type gcState struct {
	last  time.Time
	more  bool           // the removal budget ran out: continue next tick
	stuck map[string]int // consecutive failed passes per disk/entry
}

// gcGauges are the last pass's counts, read by Metrics.
type gcGauges struct {
	unknownBuckets, trashEntries, trashBytes, restored, unknownVolumes, strayReplicas atomic.Int64
	underReplicated                                                                   atomic.Int64
}

func (n *Node) gcPass(ctx context.Context) {
	if n.leaving.Load() || ctx.Err() != nil {
		return
	}
	now := n.d.Clock.Now()
	if !n.gc.more && !n.gc.last.IsZero() && now.Sub(n.gc.last) < n.cfg.GCEvery {
		return
	}
	all, err := n.d.Catalogue.ListBuckets(ctx)
	if err != nil {
		return // tried again at the next tick
	}
	state := make(map[string]catalogue.BucketState, len(all))
	for _, b := range all {
		state[b.Name] = b.State
	}
	disks, err := n.d.Catalogue.Disks(ctx)
	if err != nil {
		return
	}
	short := &shortVolumes{gone: map[catalogue.DiskID]bool{}, found: map[catalogue.VolumeID]bool{}}
	for _, d := range disks {
		short.gone[d.ID] = d.State == catalogue.DiskGone
	}
	n.gc.last = now
	n.gc.more = false
	budget := gcBudget
	if n.gc.stuck == nil {
		n.gc.stuck = map[string]int{}
	}
	failed := map[string]bool{}
	var unknown, entries, bytes, restored, unknownVols, strays int64
	for _, d := range n.disks {
		d.mu.Lock()
		st := d.state
		d.mu.Unlock()
		if st != catalogue.DiskActive && st != catalogue.DiskReadOnly {
			continue // gone, or not yet known
		}
		if !n.cfg.GCDisabled {
			u := n.gcTrashDisk(d, state, now, failed)
			unknown += u
			e, b, r := n.gcPurgeDisk(d, state, now, &budget, failed)
			entries, bytes, restored = entries+e, bytes+b, restored+r
		}
		// The report is read-only, so it runs also with GC switched off.
		u, s := n.reportDisk(ctx, d, state, short)
		unknownVols, strays = unknownVols+u, strays+s
	}
	for k := range n.gc.stuck {
		if !failed[k] {
			delete(n.gc.stuck, k)
		}
	}
	stuck := false
	for k := range failed {
		n.gc.stuck[k]++
		if n.gc.stuck[k] >= gcStuckPasses {
			stuck = true
		}
	}
	n.gcStat.unknownBuckets.Store(unknown)
	n.gcStat.trashEntries.Store(entries)
	n.gcStat.trashBytes.Store(bytes)
	n.gcStat.restored.Store(restored)
	n.gcStat.unknownVolumes.Store(unknownVols)
	n.gcStat.strayReplicas.Store(strays)
	n.gcStat.underReplicated.Store(int64(len(short.found)))
	// A disk that could not be examined must not clear the alarm.
	if len(short.found) > 0 || !short.incomplete {
		n.gcAlarm(AlarmUnderReplicated, len(short.found) > 0,
			fmt.Sprintf("%d sealed volumes with a replica here have fewer than %d good ones: run repair", len(short.found), ReplicaCount))
	}
	n.gcAlarm(AlarmUnknownVolumes, unknown+unknownVols > 0, "directories or volume files on a disk that the catalogue does not know")
	n.gcAlarm(AlarmTrashRestored, restored > 0, "trash entries of buckets that are no longer deleted")
	n.gcAlarm(AlarmGCStuck, stuck, "files of a deleted bucket cannot be moved or purged")
	if budget <= 0 {
		n.gc.more = true
	}
}

func (n *Node) gcAlarm(id AlarmID, on bool, detail string) {
	if on {
		n.d.Alarms.Raise(id, Warning, detail)
	} else {
		n.d.Alarms.Clear(id)
	}
}

// gcTrashDisk is step 1 for one disk. It returns the number of directories
// whose name the catalogue does not know (never touched).
func (n *Node) gcTrashDisk(d *localDisk, state map[string]catalogue.BucketState, now time.Time, failed map[string]bool) (unknown int64) {
	ents, err := d.fs.ReadDir(".")
	if err != nil {
		n.d.Logger.Warn("gc: cannot list a disk", "err", err.Error())
		return 0
	}
	var owned map[string]bool // buckets this node writes as owner, made on first use
	moved := false
	for _, name := range ents {
		if name == disk.IdentityFile || name == counterFile || name == trashDir {
			continue
		}
		if info, err := d.fs.Stat(name); err != nil || !info.IsDir {
			continue // a stray file at the root: not ours to judge
		}
		if names.ValidateBucket(name) != nil {
			unknown++
			continue
		}
		st, known := state[name]
		switch {
		case !known:
			unknown++
			continue
		case st != catalogue.BucketDeleted:
			continue
		}
		// The catalogue says deleted, and cleared the leases: whatever this
		// node still holds open for the bucket (it may not have heard yet, as
		// its heartbeat keeps extending the lease it believes it has) is
		// abandoned now, as the node that handled the DELETE did.
		n.forgetBucket(name)
		n.abandonBucket(name)
		if owned == nil {
			owned = map[string]bool{}
			for _, ov := range n.openVolumes() {
				owned[ov.vol.Bucket] = true
			}
		}
		if owned[name] {
			continue // the lease loss abandons the volume shortly; the next pass takes it
		}
		n.hosted.closeBucket(d, name)
		d.store.Forget(name)
		target := trashDir + "/" + name + "." + now.UTC().Format(trashTSForm)
		key := d.id.String() + "/" + name
		if err := d.fs.MkdirAll(trashDir); err != nil {
			failed[key] = true
			continue
		}
		if err := d.fs.Rename(name, target); err != nil {
			n.d.Logger.Warn("gc: cannot move a deleted bucket to the trash", "err", err.Error())
			failed[key] = true
			continue
		}
		moved = true
		n.cnt.gcBucketsTrashed.Add(1)
	}
	if moved {
		for _, dir := range []string{".", trashDir} {
			if err := d.fs.SyncDir(dir); err != nil {
				n.d.Logger.Warn("gc: cannot sync after a move", "err", err.Error())
			}
		}
	}
	return unknown
}

// gcPurgeDisk is step 2 for one disk. It returns the entries still in the
// trash, their bytes and the entries whose bucket is no longer deleted.
func (n *Node) gcPurgeDisk(d *localDisk, state map[string]catalogue.BucketState, now time.Time, budget *int, failed map[string]bool) (entries, bytes, restored int64) {
	ents, err := d.fs.ReadDir(trashDir)
	if err != nil {
		if !errors.Is(err, disk.ErrNotExist) {
			n.d.Logger.Warn("gc: cannot list the trash", "err", err.Error())
		}
		return 0, 0, 0
	}
	sort.Strings(ents)
	purged := false
	for _, e := range ents {
		entries++
		dir := trashDir + "/" + e
		i := strings.LastIndexByte(e, '.')
		var at time.Time
		var perr error
		if i > 0 {
			at, perr = time.Parse(trashTSForm, e[i+1:])
		}
		if i <= 0 || perr != nil || names.ValidateBucket(e[:i]) != nil {
			continue // not an entry of ours: left alone
		}
		if state[e[:i]] != catalogue.BucketDeleted { // restored, or not known at all
			restored++
			continue
		}
		if age := now.Sub(at); n.cfg.TrashRetention > 0 && age < n.cfg.TrashRetention {
			bytes += dirBytes(d.fs, dir)
			continue
		}
		if *budget <= 0 {
			bytes += dirBytes(d.fs, dir)
			continue
		}
		freed, ok := n.gcRemoveEntry(d, dir, budget)
		n.cnt.gcBytesFreed.Add(uint64(freed))
		if !ok {
			failed[d.id.String()+"/"+e] = *budget > 0 // a budget stop is not a failure
			bytes += dirBytes(d.fs, dir)
			continue
		}
		purged = true
		entries--
		n.cnt.gcEntriesPurged.Add(1)
	}
	if purged {
		if err := d.fs.SyncDir(trashDir); err != nil {
			n.d.Logger.Warn("gc: cannot sync the trash", "err", err.Error())
		}
	}
	return entries, bytes, restored
}

// gcRemoveEntry removes the files of one trash entry, then the directory.
// It stops when the budget runs out (ok false, the rest is for the next
// tick). Removal is idempotent.
func (n *Node) gcRemoveEntry(d *localDisk, dir string, budget *int) (freed int64, ok bool) {
	files, err := d.fs.ReadDir(dir)
	if err != nil {
		return 0, false
	}
	for _, f := range files {
		if *budget <= 0 {
			return freed, false
		}
		p := dir + "/" + f
		if info, err := d.fs.Stat(p); err == nil {
			freed += info.Size
		}
		if err := d.fs.Remove(p); err != nil && !errors.Is(err, disk.ErrNotExist) {
			n.d.Logger.Warn("gc: cannot remove a trash file", "err", err.Error())
			return freed, false
		}
		*budget--
	}
	if err := d.fs.Remove(dir); err != nil && !errors.Is(err, disk.ErrNotExist) {
		n.d.Logger.Warn("gc: cannot remove a trash entry", "err", err.Error())
		return freed, false
	}
	return freed, true
}

// dirBytes is the best-effort size of the files directly in dir.
func dirBytes(fsys disk.FS, dir string) (total int64) {
	files, err := fsys.ReadDir(dir)
	if err != nil {
		return 0
	}
	for _, f := range files {
		if info, err := fsys.Stat(dir + "/" + f); err == nil {
			total += info.Size
		}
	}
	return total
}
