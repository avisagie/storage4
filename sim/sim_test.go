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
	return w.Hash()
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

func TestSameSeedSameTrace(t *testing.T) {
	a := runSeed(t, Config{Seed: 42})
	b := runSeed(t, Config{Seed: 42})
	if a != b {
		t.Fatalf("seed 42 is not reproducible: %016x vs %016x", a, b)
	}
}

// Seed 5 (2026-12-03): a volume whose creation failed while a replica host was
// partitioned stayed unsealed under the owner's lease; every lookup in its
// shard was uncertain until the lease moved. Fixed by retrying leftover
// recovery under the lease from tick.
func TestRegressionSeed5StuckFailedCreate(t *testing.T) {
	runSeed(t, Config{Seed: 5})
}
