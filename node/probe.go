package node

import (
	"storage4/catalogue"
	"storage4/disk"
)

// serves reports whether the disk is still this node's and its identity file
// can be read from the device now, naming this cluster and disk (false for an
// empty mount point).
func (n *Node) serves(d *localDisk) bool {
	if d.moved.Load() {
		return false
	}
	id, err := disk.ProbeIdentity(d.fs)
	return err == nil && id.ClusterID == n.meta.ClusterID && catalogue.DiskID(id.DiskID) == d.id
}

// probeDisks checks every disk and records the result for the next heartbeat
// and for placement (docs/tools.md §10). Called once per tick.
//
// Why a goroutine per disk: the probe reads from the device, and a sick device
// can block a read for minutes or forever. Done inside the heartbeat, one such
// disk would silence the whole node, which would then lose its shard leases.
// So nobody waits for a probe. A probe still running at the next tick counts
// as failed, and no second one is started on that disk, so a hung disk costs
// one blocked goroutine, not one per tick. Stop does not wait for them either:
// a blocked read cannot be cancelled, and all the goroutine touches afterwards
// is its own localDisk.
func (n *Node) probeDisks() {
	for _, d := range n.disks {
		d.mu.Lock()
		if d.probing {
			d.unserved = true
			d.mu.Unlock()
			continue
		}
		d.probing = true
		d.mu.Unlock()
		probe := func() {
			ok := n.serves(d)
			d.mu.Lock()
			d.probing, d.unserved = false, !ok
			d.mu.Unlock()
		}
		if n.cfg.InlineProbe {
			probe()
		} else {
			go probe()
		}
	}
}
