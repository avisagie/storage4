package admin

import (
	"context"
	"fmt"
	"slices"
	"sort"

	"storage4/catalogue"
	"storage4/place"
	"storage4/scan"
)

// RepairOptions configures PlanRepair.
type RepairOptions struct {
	// Reports are scan.Verify results, one per host or any other split; use
	// fresh ones. Without them only what the catalogue knows is repaired.
	Reports []*scan.Report
	// Apply writes the plan to the catalogue; otherwise it is a dry run.
	Apply bool
	// PlaceCutoff keeps new replicas off disks filled to this ratio
	// (default 0.85).
	PlaceCutoff float64
	// Rand drives the choice of target disks. Required.
	Rand func() uint32
}

// VolumeRepair is what the plan does about one sealed volume.
type VolumeRepair struct {
	Volume catalogue.VolumeID
	Bucket string
	Fail   []catalogue.DiskID // ok replicas found damaged: marked failed
	Lose   []catalogue.DiskID // ok replicas whose file or disk is gone: marked lost
	Cancel []catalogue.DiskID // repair targets withdrawn
	Add    []catalogue.DiskID // new repair targets
	// Problem says why the volume needs a person, or stays short.
	Problem string
}

// RepairPlan lists the volumes that need something, in bucket and shard order.
type RepairPlan struct{ Volumes []VolumeRepair }

type load struct {
	targets int
	bytes   int64
}

type planner struct {
	cat   catalogue.Catalogue
	opts  RepairOptions
	disks []catalogue.Disk
	byID  map[catalogue.DiskID]catalogue.Disk
	live  []catalogue.NodeInfo
	alive map[catalogue.NodeID]catalogue.NodeInfo
	// damaged and gone: what the reports say about (disk, volume).
	damaged, gone, differ map[replicaOf]bool
	targets               map[catalogue.VolumeID][]catalogue.DiskID
	load                  map[catalogue.DiskID]load // pending and planned copies
}

type replicaOf struct {
	disk catalogue.DiskID
	vol  catalogue.VolumeID
}

// PlanRepair looks at every sealed volume of every live bucket and plans how
// to get it back to three good replicas: broken replicas are marked and
// replacement targets recorded for the nodes to fill. It never leaves a volume
// without an ok replica, and never touches open or sealing volumes (the owner
// seals those). A replica on a node that is merely down is left alone: mark
// the disk gone to have it replaced.
func PlanRepair(ctx context.Context, cat catalogue.Catalogue, opts RepairOptions) (*RepairPlan, error) {
	if opts.Rand == nil {
		return nil, fmt.Errorf("plan repair: %w: no random source", catalogue.ErrInvalidArgument)
	}
	if opts.PlaceCutoff == 0 {
		opts.PlaceCutoff = 0.85
	}
	p := &planner{cat: cat, opts: opts, byID: map[catalogue.DiskID]catalogue.Disk{}, alive: map[catalogue.NodeID]catalogue.NodeInfo{},
		damaged: map[replicaOf]bool{}, gone: map[replicaOf]bool{}, differ: map[replicaOf]bool{},
		targets: map[catalogue.VolumeID][]catalogue.DiskID{}, load: map[catalogue.DiskID]load{}}
	p.readReports()
	if err := p.readCluster(ctx); err != nil {
		return nil, fmt.Errorf("plan repair: %w", err)
	}
	buckets, err := cat.ListBuckets(ctx)
	if err != nil {
		return nil, fmt.Errorf("plan repair: %w", err)
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i].Name < buckets[j].Name })
	plan := &RepairPlan{}
	for _, b := range buckets {
		if b.State == catalogue.BucketDeleted {
			continue
		}
		for s := range b.Shards {
			vols, err := cat.ListShardVolumes(ctx, b.Name, s)
			if err != nil {
				return nil, fmt.Errorf("plan repair: %w", err)
			}
			for _, v := range vols {
				if v.State != catalogue.VolumeSealed {
					continue
				}
				r, ok := p.volume(v)
				if !ok {
					continue
				}
				plan.Volumes = append(plan.Volumes, r)
				if opts.Apply {
					if err := p.apply(ctx, r); err != nil {
						return plan, fmt.Errorf("plan repair: volume %s: %w", r.Volume, err)
					}
				}
			}
		}
	}
	return plan, nil
}

func (p *planner) readReports() {
	for _, rep := range p.opts.Reports {
		for _, f := range rep.Findings {
			k := replicaOf{f.Disk, catalogue.VolumeID(f.Volume)}
			switch f.Kind {
			case scan.KindMissingFile:
				p.gone[k] = true
			case scan.KindBadHeader, scan.KindNotSealed, scan.KindSealMismatch, scan.KindTail, scan.KindReadError:
				p.damaged[k] = true
			case scan.KindReplicaDiffer:
				p.differ[k] = true
			}
		}
	}
}

func (p *planner) readCluster(ctx context.Context) error {
	var err error
	// Nodes before disks (place.Served).
	if p.live, err = p.cat.LiveNodes(ctx); err != nil {
		return err
	}
	if p.disks, err = p.cat.Disks(ctx); err != nil {
		return err
	}
	for _, n := range p.live {
		p.alive[n.ID] = n
	}
	for _, d := range p.disks {
		p.byID[d.ID] = d
		vols, err := p.cat.PendingRepairs(ctx, d.ID)
		if err != nil {
			return err
		}
		for _, v := range vols {
			p.targets[v.ID] = append(p.targets[v.ID], d.ID)
			p.load[d.ID] = load{p.load[d.ID].targets + 1, p.load[d.ID].bytes + v.CommittedLength}
		}
	}
	return nil
}

// volume plans one sealed volume. ok is false if it needs nothing.
func (p *planner) volume(v catalogue.Volume) (r VolumeRepair, ok bool) {
	r = VolumeRepair{Volume: v.ID, Bucket: v.Bucket}
	var good []place.Disk
	differ := false
	for _, rep := range v.Replicas {
		if rep.State != catalogue.ReplicaOK {
			continue
		}
		k := replicaOf{rep.Disk, v.ID}
		switch {
		case p.byID[rep.Disk].State == catalogue.DiskGone || p.gone[k]:
			r.Lose = append(r.Lose, rep.Disk)
		case p.damaged[k]:
			r.Fail = append(r.Fail, rep.Disk)
		default:
			good = append(good, place.Disk{ID: rep.Disk, Node: p.byID[rep.Disk].Node})
			differ = differ || p.differ[k]
		}
	}
	if len(good) == 0 {
		// Marking the last ok replicas would only take away what is left.
		r.Fail, r.Lose = nil, nil
		r.Problem = "no good replica: restore from elsewhere or investigate"
		return r, true
	}
	// Pending targets that can still be filled count as replicas to come.
	used := slices.Clone(good)
	coming := 0
	for _, id := range p.targets[v.ID] {
		d := p.byID[id]
		n, up := p.alive[d.Node]
		if d.State != catalogue.DiskActive || !up || !place.Served(d, n) || len(good)+coming >= place.Replicas {
			r.Cancel = append(r.Cancel, id)
			continue
		}
		coming++
		used = append(used, place.Disk{ID: id, Node: d.Node})
	}
	for want := place.Replicas - len(good) - coming; want > 0; want-- {
		chosen, _, found := place.Choose(place.Request{
			Candidates: p.candidates(v), Existing: used, Want: 1, Volume: uint64(v.ID),
		}, p.opts.Rand)
		if !found {
			r.Problem = "no eligible disk for a replacement replica"
			break
		}
		d := chosen[0]
		r.Add = append(r.Add, d.ID)
		used = append(used, d)
		p.load[d.ID] = load{p.load[d.ID].targets + 1, p.load[d.ID].bytes + v.CommittedLength}
	}
	if differ {
		r.Problem = "scan says replicas differ but not which is wrong: investigate"
	}
	return r, len(r.Fail)+len(r.Lose)+len(r.Cancel)+len(r.Add) > 0 || r.Problem != ""
}

// candidates are the disks that may take a copy of v, with the copies already
// pending or planned counted into their load, so that the work of a lost disk
// spreads over many target nodes.
func (p *planner) candidates(v catalogue.Volume) []place.Disk {
	cands := place.Eligible(p.disks, p.live, p.opts.PlaceCutoff, nil)
	out := cands[:0]
	for _, c := range cands {
		l := p.load[c.ID]
		c.Open += l.targets
		if capacity := p.byID[c.ID].CapacityBytes; capacity > 0 {
			c.Fill += float64(l.bytes+v.CommittedLength) / float64(capacity)
		}
		if c.Fill < p.opts.PlaceCutoff {
			out = append(out, c)
		}
	}
	return out
}

func (p *planner) apply(ctx context.Context, r VolumeRepair) error {
	for _, d := range r.Lose {
		if err := p.cat.SetReplicaState(ctx, r.Volume, d, catalogue.ReplicaLost); err != nil {
			return err
		}
	}
	for _, d := range r.Fail {
		if err := p.cat.SetReplicaState(ctx, r.Volume, d, catalogue.ReplicaFailed); err != nil {
			return err
		}
	}
	for _, d := range r.Cancel {
		if err := p.cat.CancelRepairTarget(ctx, r.Volume, d); err != nil {
			return err
		}
	}
	for _, d := range r.Add {
		if err := p.cat.AddRepairTarget(ctx, r.Volume, d); err != nil {
			return err
		}
	}
	return nil
}
