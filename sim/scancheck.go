package sim

import (
	"context"
	"fmt"
	"sort"
	"strings"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/scan"
)

// damageIndex deletes or garbles one index file (.idx or .nidx) of a sealed
// volume on a random disk, as bit rot or a lost file would. Index files are
// caches: reads must stay correct (the node rebuilds on demand) and the scan
// tool must find and repair what the node has not touched since.
func (w *World) damageIndex() {
	rg := w.subRng(0x1d8)
	ids := make([]catalogue.DiskID, 0, len(w.diskMem))
	for id := range w.diskMem {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return string(ids[i][:]) < string(ids[j][:]) })
	id := ids[rg.IntN(len(ids))]
	fsys := w.diskMem[id]
	// A replica whose erase was torn (format-v1 §7) can only be erased again
	// through its old .idx: a rebuilt one stops at the torn head. Losing the
	// .idx on top of a torn erase is a double fault that needs repair from
	// another replica (milestone 8c), so the sim does not combine them.
	pending := map[string]bool{}
	if ps, err := w.cat.PendingErasures(context.Background(), id, 1<<20); err == nil {
		for _, p := range ps {
			pending[fmt.Sprintf("%016x.idx", uint64(p.Volume))] = true
		}
	}
	var files []string
	root, _ := fsys.ReadDir(".")
	for _, b := range root {
		ents, err := fsys.ReadDir(b)
		if err != nil {
			continue
		}
		for _, e := range ents {
			if strings.HasSuffix(e, ".nidx") || strings.HasSuffix(e, ".idx") && !pending[e] {
				files = append(files, b+"/"+e)
			}
		}
	}
	if len(files) == 0 {
		return
	}
	p := files[rg.IntN(len(files))]
	if rg.IntN(2) == 0 {
		_ = fsys.Remove(p)
		w.note("INDEX DAMAGE remove disk=%x %s", id[:4], p[strings.LastIndex(p, "/")+1:])
		return
	}
	_ = disk.WriteFileAtomic(fsys, p, []byte("sim: garbled index"))
	w.note("INDEX DAMAGE garble disk=%x %s", id[:4], p[strings.LastIndex(p, "/")+1:])
}

// checkScan runs the scan tool over every disk after the settle: it must
// report no damage (index damage and unfinished erasures are not damage),
// its dry-run rebuild must write nothing, and after a real rebuild the
// repairable findings must be gone and the replicas still verify.
func (w *World) checkScan() error {
	ctx := context.Background()
	ids := make([]catalogue.DiskID, 0, len(w.diskMem))
	for id := range w.diskMem {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return string(ids[i][:]) < string(ids[j][:]) })
	disks := make([]scan.Disk, 0, len(ids))
	for _, id := range ids {
		disks = append(disks, scan.Disk{ID: id, FS: w.diskMem[id]})
	}
	rep, err := scan.Verify(ctx, w.cat, disks)
	if err != nil {
		return fmt.Errorf("scan: %w", err)
	}
	// A torn erase on a node that is down reads as not-sealed until the node
	// returns and finishes it (format-v1 §7: "an unfinished erasure, not
	// corruption"; the same exemption as checkVolume). checkErasedSettled has
	// already required that no live node has an erasure pending. Only
	// not-sealed, only on a replica with an erasure pending (approved
	// 2026-12-10, racy seed 951).
	unfinished := func(f scan.Finding) (bool, error) {
		if f.Kind != scan.KindNotSealed {
			return false, nil
		}
		v, err := w.cat.GetVolume(ctx, catalogue.VolumeID(f.Volume))
		if err != nil {
			return false, err
		}
		return erasePending(v, f.Disk), nil
	}
	for _, f := range rep.Damaged() {
		if ok, err := unfinished(f); err != nil {
			return err
		} else if !ok {
			return fmt.Errorf("scan: damaged replica after the settle: %v", f)
		}
	}
	dry, err := scan.Rebuild(rep, disks, false)
	if err != nil {
		return err
	}
	again, err := scan.Verify(ctx, w.cat, disks)
	if err != nil {
		return err
	}
	if len(again.Findings) != len(rep.Findings) {
		return fmt.Errorf("scan: a dry-run rebuild changed the findings (%d -> %d)", len(rep.Findings), len(again.Findings))
	}
	done, err := scan.Rebuild(rep, disks, true)
	if err != nil {
		return err
	}
	if len(done) != len(dry) {
		return fmt.Errorf("scan: rebuild did %d volumes, the dry run listed %d", len(done), len(dry))
	}
	after, err := scan.Verify(ctx, w.cat, disks)
	if err != nil {
		return err
	}
	for _, f := range after.Findings {
		ok, err := unfinished(f)
		if err != nil {
			return err
		}
		if f.Kind.Repairable() || !f.Kind.Info() && !ok {
			return fmt.Errorf("scan: after a rebuild: %v", f)
		}
	}
	w.note("SCAN volumes=%d findings=%d rebuilt=%d", rep.Volumes, len(rep.Findings), len(done))
	return nil
}
