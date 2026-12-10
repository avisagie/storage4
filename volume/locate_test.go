package volume

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"storage4/disk"
	"storage4/format"
)

// unsealed writes an open volume with records a, b, c.
func unsealed(t *testing.T) (*disk.Mem, []Locator) {
	t.Helper()
	mem := disk.NewMem(disk.MemOptions{})
	w, err := Create(mem, hdr(), Options{Rand: counter()})
	if err != nil {
		t.Fatal(err)
	}
	locs, err := w.Append([]Entry{entry("a", 100), entry("bb", 3000), entry("ccc", 200)})
	if err != nil {
		t.Fatal(err)
	}
	w.Close()
	return mem, locs
}

func flip(t *testing.T, f disk.File, off int64) {
	t.Helper()
	b := []byte{0}
	if _, err := f.ReadAt(b, off); err != nil {
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b, off); err != nil {
		t.Fatal(err)
	}
}

func locate(t *testing.T, f disk.File, complete bool, want ...Locator) {
	t.Helper()
	got, err := Locate(f)
	if err != nil {
		t.Fatal(err)
	}
	if got.Complete != complete || len(got.Records) != len(want) {
		t.Fatalf("complete %v records %+v, want %v %+v", got.Complete, got.Records, complete, want)
	}
	for _, l := range want {
		if got.Records[RecordID{l.Seq, l.Check}] != l {
			t.Fatalf("record %d: %+v, want %+v", l.Seq, got.Records[RecordID{l.Seq, l.Check}], l)
		}
	}
}

// payloadGone: no run of the record's payload byte is left in the file.
func payloadGone(t *testing.T, f disk.File, name string) bool {
	t.Helper()
	size, err := f.Size()
	if err != nil {
		t.Fatal(err)
	}
	b := make([]byte, size)
	if err := readFull(f, b, 0); err != nil {
		t.Fatal(err)
	}
	return !bytes.Contains(b, bytes.Repeat([]byte{byte(len(name))}, 16))
}

func TestLocate(t *testing.T) {
	headLen := func(name string) int64 { return int64(format.RecordHeaderLen + len(name) + 32 + 7 + 4) }
	t.Run("clean", func(t *testing.T) {
		mem, l := unsealed(t)
		locate(t, open(t, mem), true, l...)
	})
	t.Run("damaged body and name", func(t *testing.T) {
		mem, l := unsealed(t)
		f := open(t, mem)
		flip(t, f, l[0].Off+headLen("a")+5)           // a's payload
		flip(t, f, l[1].Off+format.RecordHeaderLen+1) // bb's name
		locate(t, f, true, l...)
	})
	t.Run("damaged length is not trusted", func(t *testing.T) {
		mem, l := unsealed(t)
		f := open(t, mem)
		flip(t, f, l[0].Off+20) // payload_len: now ends inside bb
		locate(t, f, false, l[1], l[2])
		flip(t, f, l[0].Off+22) // now ends past the file
		locate(t, f, false, l[1], l[2])
	})
	t.Run("damaged magic", func(t *testing.T) {
		mem, l := unsealed(t)
		f := open(t, mem)
		flip(t, f, l[1].Off)
		locate(t, f, false, l[0], l[2])
		flip(t, f, l[2].Off) // nothing to resync to
		locate(t, f, false, l[0])
	})
	t.Run("zero tail", func(t *testing.T) {
		mem, l := unsealed(t)
		f := open(t, mem)
		size, _ := f.Size()
		if _, err := f.WriteAt(make([]byte, 500), size); err != nil {
			t.Fatal(err)
		}
		locate(t, f, true, l...)
	})
	// A cut record is erased as far as the file goes, wherever the cut is.
	t.Run("cut off", func(t *testing.T) {
		for _, keep := range []int64{10, format.RecordHeaderLen, format.RecordHeaderLen + 5, headLen("ccc") + 50} {
			mem, l := unsealed(t)
			f := open(t, mem)
			end := l[2].Off + keep
			if err := f.Truncate(end); err != nil {
				t.Fatal(err)
			}
			if keep < format.RecordHeaderLen {
				locate(t, f, true, l[0], l[1])
				continue
			}
			locate(t, f, true, l...)
			if err := Erase(f, []EraseItem{{Loc: l[2], SkipName: true}}); err != nil {
				t.Fatalf("keep %d: %v", keep, err)
			}
			if size, _ := f.Size(); size != end {
				t.Fatalf("keep %d: file extended to %d", keep, size)
			}
			if !payloadGone(t, f, "ccc") {
				t.Fatalf("keep %d: payload left", keep)
			}
		}
	})
}

// A crash at any point of an erasure in an unsealed volume without an .idx
// leaves a file where the record can still be found and erased.
func TestCrashSweepLocateAndErase(t *testing.T) {
	for _, mode := range []disk.CrashMode{disk.CrashDropAll, disk.CrashAny, disk.CrashKeepAll} {
		for seed := range uint64(20) {
			for n := 1; ; n++ {
				mem, l := unsealed(t)
				rng := rand.New(rand.NewPCG(uint64(n), seed))
				ff := disk.NewFaulty(mem, func() { mem.Crash(rng, mode) }, disk.CrashAt(n, false, nil))
				if f, err := ff.OpenFile(Path("events", hdr().VolumeID), disk.Write); err == nil {
					Erase(f, []EraseItem{{Loc: l[1], SkipName: true}})
				}
				if !ff.Down() {
					break
				}
				f := open(t, mem)
				locate(t, f, true, l...)
				if err := Erase(f, []EraseItem{{Loc: l[1], SkipName: true}}); err != nil {
					t.Fatalf("mode %v n %d seed %d: retry: %v", mode, n, seed, err)
				}
				if !payloadGone(t, f, "bb") {
					t.Fatalf("mode %v n %d seed %d: payload left", mode, n, seed)
				}
				locate(t, f, true, l...)
				f.Close()
			}
		}
	}
}
