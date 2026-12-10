package node

import (
	"errors"
	"fmt"
	"time"

	"storage4/place"
)

// Limits shared with docs/api.md.
const (
	// MaxFileSize is the largest file a PUT may carry.
	MaxFileSize = 100 << 20
	// MaxMetadataSize is the largest metadata a PUT may carry.
	MaxMetadataSize = 16 << 10
	// ReplicaCount is the MVP replication factor: every volume lives on
	// exactly this many distinct disks.
	ReplicaCount = place.Replicas
)

// Config configures a Node. Zero values get the defaults noted per field.
type Config struct {
	// AllowSmallVolumes lets tests use a VolumeMaxSize below one maximal
	// record. Never set it in production.
	AllowSmallVolumes bool
	// Version is the informational binary version reported in heartbeats.
	Version string
	// NodeName is the operator-chosen name; the catalogue maps it to a node
	// ID with AssignNodeID. Required.
	NodeName string
	// ListenAddr, if set, makes the node serve HTTP itself; empty means the
	// host mounts Handler().
	ListenAddr string
	// Addr is the internal address advertised to peers in heartbeats (how
	// other nodes reach this one). Empty falls back to ListenAddr.
	Addr string
	// InternalToken authenticates forwarded requests between nodes. Empty
	// disables the check (tests). Separate from Token.
	InternalToken string
	// Token is the shared bearer token. Empty disables authentication.
	Token string
	// DefaultShards is S for implicitly created buckets (default 4).
	DefaultShards int
	// MemoryBudget bounds the bytes of buffered request bodies (default
	// 256 MiB; at least MaxFileSize + MaxMetadataSize).
	MemoryBudget int64
	// LeaseTTL is the shard lease TTL (default 10 s); renewed every TTL/3, and by every heartbeat (docs/handover.md §7).
	LeaseTTL time.Duration
	// SweepEvery is how often the background takeover sweep looks for the
	// unsealed volumes of dead nodes (default LeaseTTL); SweepMaxShards caps
	// the shards one node takes over per sweep (default 4); SweepDisabled
	// switches it off (docs/reconcile.md §3 A).
	SweepEvery     time.Duration
	SweepMaxShards int
	SweepDisabled  bool
	// SerialReplicaCalls makes an owner call its replicas one after the other
	// instead of in parallel. Slower (the fsyncs add up); the simulator uses
	// it so that the order of replica calls, and with it every injected fault
	// and every trace, is reproducible (docs/sim.md).
	SerialReplicaCalls bool
	// InlineRepair runs repair copies inside the maintenance tick instead of
	// their own goroutine. Only for the simulator, which needs one thing to
	// happen at a time; in production a long copy would cost the node its
	// shard leases.
	InlineRepair bool
	// InlineProbe runs the disk probes inside the tick, for the same reason
	// and with the same caveat: a hung disk would then stop the heartbeats.
	InlineProbe bool
	// GCEvery is the period of the GC pass over the local disks (default
	// 10 min); TrashRetention is how long the files of a deleted bucket stay
	// in the disk's .trash before they are purged (default 24 h; negative:
	// purge at the next pass); GCDisabled switches both GC steps off
	// (docs/reconcile.md §3 B).
	GCEvery        time.Duration
	TrashRetention time.Duration
	GCDisabled     bool
	// VolumeMaxSize seals an open volume at this size (default 1 GiB, at
	// most volume.MaxVolumeSize).
	VolumeMaxSize int64
	// VolumeIdle seals an open volume after this long without a write
	// (default 1 h).
	VolumeIdle time.Duration
	// MaxOpenVolumes caps open volumes; the least recently written is sealed
	// beyond it (default 64).
	MaxOpenVolumes int
	// MinReplicaNodes is the fewest distinct nodes a new volume's replicas
	// may span (1..3, default 3). Placement prefers three nodes and falls back
	// to fewer, with an alarm, down to this number (docs/replication.md §8).
	// A single node must set 1.
	MinReplicaNodes int
	// PlaceCutoff stops placing new replicas on a disk filled to this ratio
	// (0 < cutoff <= 1, default 0.85).
	PlaceCutoff float64
	// ForwardTimeout is how long a relaying node waits for the owner's
	// answer to a forwarded client request (default 30 s). The request
	// carries the deadline; the owner refuses it once the deadline passed
	// (docs/handover.md §12 item 6). The HTTP transport enforces the wait
	// (milestone 9).
	ForwardTimeout time.Duration
	// RemoteReadChunk is how much of a record the first request of a read
	// from another node's disk fetches, and so what such a read holds in
	// memory; a longer record's rest is streamed (default 64 KiB).
	RemoteReadChunk int64
	// NidxHandles bounds cached index/volume file handles per disk (default
	// 64); NidxIdle closes handles unused this long (default 1 min).
	NidxHandles int
	NidxIdle    time.Duration
}

// ErrConfig means the configuration or dependencies are unusable.
var ErrConfig = errors.New("node: invalid configuration")

// withDefaults returns c with defaults filled in, or ErrConfig.
func (c Config) withDefaults() (Config, error) {
	if c.NodeName == "" {
		return c, fmt.Errorf("%w: NodeName is required", ErrConfig)
	}
	if c.Version == "" {
		c.Version = "unknown" // the catalogue requires a non-empty binary version
	}
	if c.DefaultShards == 0 {
		c.DefaultShards = 4
	}
	if c.DefaultShards < 1 || c.DefaultShards > 1024 {
		return c, fmt.Errorf("%w: DefaultShards %d not in 1..1024", ErrConfig, c.DefaultShards)
	}
	if c.MemoryBudget == 0 {
		c.MemoryBudget = 256 << 20
	}
	if c.MemoryBudget < MaxFileSize+MaxMetadataSize {
		return c, fmt.Errorf("%w: MemoryBudget %d is below one maximal request", ErrConfig, c.MemoryBudget)
	}
	if c.LeaseTTL == 0 {
		c.LeaseTTL = 10 * time.Second
	}
	if c.LeaseTTL < 0 {
		return c, fmt.Errorf("%w: negative LeaseTTL", ErrConfig)
	}
	if c.SweepEvery == 0 {
		c.SweepEvery = c.LeaseTTL
	}
	if c.GCEvery == 0 {
		c.GCEvery = 10 * time.Minute
	}
	if c.GCEvery < 0 {
		return c, fmt.Errorf("%w: negative GCEvery", ErrConfig)
	}
	if c.TrashRetention == 0 {
		c.TrashRetention = 24 * time.Hour
	}
	if c.SweepMaxShards == 0 {
		c.SweepMaxShards = 4
	}
	if c.SweepEvery < 0 || c.SweepMaxShards < 0 {
		return c, fmt.Errorf("%w: negative sweep setting", ErrConfig)
	}
	if c.VolumeMaxSize == 0 {
		c.VolumeMaxSize = 1 << 30
	}
	if c.VolumeMaxSize < 0 || (!c.AllowSmallVolumes && c.VolumeMaxSize < MaxFileSize+MaxMetadataSize+(1<<20)) {
		return c, fmt.Errorf("%w: VolumeMaxSize %d cannot hold one maximal record", ErrConfig, c.VolumeMaxSize)
	}
	if c.VolumeIdle == 0 {
		c.VolumeIdle = time.Hour
	}
	if c.MaxOpenVolumes == 0 {
		c.MaxOpenVolumes = 64
	}
	if c.VolumeIdle < 0 || c.MaxOpenVolumes < 0 || c.NidxHandles < 0 || c.NidxIdle < 0 {
		return c, fmt.Errorf("%w: negative limit", ErrConfig)
	}
	if c.MinReplicaNodes == 0 {
		c.MinReplicaNodes = ReplicaCount
	}
	if c.MinReplicaNodes < 1 || c.MinReplicaNodes > ReplicaCount {
		return c, fmt.Errorf("%w: MinReplicaNodes %d not in 1..%d", ErrConfig, c.MinReplicaNodes, ReplicaCount)
	}
	if c.ForwardTimeout == 0 {
		c.ForwardTimeout = 30 * time.Second
	}
	if c.ForwardTimeout < 0 {
		return c, fmt.Errorf("%w: negative ForwardTimeout", ErrConfig)
	}
	if c.PlaceCutoff == 0 {
		c.PlaceCutoff = 0.85
	}
	if c.PlaceCutoff < 0 || c.PlaceCutoff > 1 {
		return c, fmt.Errorf("%w: PlaceCutoff %v not in (0, 1]", ErrConfig, c.PlaceCutoff)
	}
	if c.RemoteReadChunk == 0 {
		c.RemoteReadChunk = 64 << 10
	}
	if c.RemoteReadChunk < 0 {
		return c, fmt.Errorf("%w: negative RemoteReadChunk", ErrConfig)
	}
	if c.NidxHandles == 0 {
		c.NidxHandles = 64
	}
	if c.NidxIdle == 0 {
		c.NidxIdle = time.Minute
	}
	return c, nil
}
