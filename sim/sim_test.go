package sim

import (
	"os"
	"strconv"
	"testing"
)

func seedCount() int {
	if s := os.Getenv("SIM_SEEDS"); s != "" {
		if n, err := strconv.Atoi(s); err == nil {
			return n
		}
	}
	return 200
}

func seedStart() uint64 {
	if s := os.Getenv("SIM_START"); s != "" {
		if n, err := strconv.ParseUint(s, 10, 64); err == nil {
			return n
		}
	}
	return 1
}

func runSeed(t *testing.T, cfg Config) uint64 {
	t.Helper()
	return runWorld(t, cfg).Hash()
}

// runWorld runs one seed and returns the closed world for further checks.
func runWorld(t *testing.T, cfg Config) *World {
	t.Helper()
	w, err := New(cfg)
	if err != nil {
		t.Fatalf("seed %d: %v", cfg.Seed, err)
	}
	defer w.Close()
	if err := w.Run(); err != nil {
		tr := w.Trace()
		from := max(0, len(tr)-25)
		for _, l := range tr[from:] {
			t.Log(l)
		}
		t.Fatal(err)
	}
	return w
}

func TestSeeds(t *testing.T) {
	start := seedStart()
	for i := range seedCount() {
		seed := start + uint64(i)
		runSeed(t, Config{Seed: seed})
	}
}

// TestRacySeeds runs seeds with race steps (concurrent PUTs). They are not
// reproducible beyond the start barrier; a failure prints the seed and the
// trace, and is replayed to see whether it recurs (docs/sim.md).
func TestRacySeeds(t *testing.T) {
	n := seedCount() / 4
	start := seedStart()
	for i := range n {
		runSeed(t, Config{Seed: start + uint64(i), Races: true})
	}
}

// TestFailoverSeeds adds catalogue failovers to the other faults: every node
// drops its leases and the invariants must hold as before.
func TestFailoverSeeds(t *testing.T) {
	n := seedCount() / 4
	start := seedStart()
	noticed := 0
	for i := range n {
		w := runWorld(t, Config{Seed: start + uint64(i), Failovers: true})
		noticed += w.incarnationsSeen()
	}
	if noticed < n {
		t.Fatalf("nodes noticed a new incarnation only %d times in %d runs", noticed, n)
	}
}

// The simulator is deterministic: the same seed gives the same trace, byte
// for byte (race steps excepted: they run requests concurrently on purpose).
// Seeds 24 and 261 were the last to differ while the clock woke all nodes at
// once, replica calls ran in parallel and node code walked maps in random
// order (2026-12-09, docs/sim.md "Determinism"). Seeds 12 to 622 differed in
// the disks left behind: a seeded crash and the settle check walked maps.
func TestSameSeedSameTrace(t *testing.T) {
	for _, seed := range []uint64{42, 2, 24, 261, 937, 12, 84, 574, 579, 622} {
		a := runSeed(t, Config{Seed: seed})
		b := runSeed(t, Config{Seed: seed})
		if a != b {
			t.Fatalf("seed %d is not reproducible: %016x vs %016x", seed, a, b)
		}
	}
}

// Seed 5 (2026-12-03): a volume whose creation failed while a replica host was
// partitioned stayed unsealed under the owner's lease; every lookup in its
// shard was uncertain until the lease moved. Fixed by retrying leftover
// recovery under the lease from tick.
func TestRegressionSeed5StuckFailedCreate(t *testing.T) {
	runSeed(t, Config{Seed: 5})
}

// Seed 1591 (2026-12-10): a repair copy was interrupted after it got its file
// name, then its disk was unmounted and the planner withdrew the target. The
// file stayed unknown to the catalogue, out of reach of erasures. A withdrawn
// target now becomes a failed replica (docs/tools.md §10).
func TestSeed1591(t *testing.T) {
	runSeed(t, Config{Seed: 1591})
}
