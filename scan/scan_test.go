package scan_test

import (
	"bytes"
	"context"
	"errors"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"
	"time"

	"storage4/catalogue"
	"storage4/catalogue/mem"
	"storage4/clock"
	"storage4/disk"
	"storage4/format"
	"storage4/nameindex"
	"storage4/scan"
	"storage4/volume"
)

type env struct {
	t     *testing.T
	ctx   context.Context
	cat   *mem.Catalogue
	disks []scan.Disk
	mems  []*disk.Mem
	vol   catalogue.Volume
	rnd   *rand.Rand
}

func did(n byte) catalogue.DiskID { return catalogue.DiskID{0xD, n} }

// newEnv builds a cluster of one node with three disks and one sealed volume
// holding files a, b, a (two versions of a) replicated on all three.
func newEnv(t *testing.T) *env {
	t.Helper()
	ctx := context.Background()
	clk := clock.NewFake(time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC))
	cat := mem.New(clk, catalogue.Meta{ClusterID: [16]byte{1}, ClusterName: "t", SchemaVersion: 1, MinCompat: 1, Incarnation: 1}, catalogue.Options{})
	e := &env{t: t, ctx: ctx, cat: cat, rnd: rand.New(rand.NewPCG(1, 2))}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	node, err := cat.AssignNodeID(ctx, "n1")
	must(err)
	for i := byte(1); i <= 3; i++ {
		must(cat.RegisterDisk(ctx, did(i), node))
		m := disk.NewMem(disk.MemOptions{})
		must(disk.WriteIdentity(m, disk.Identity{ClusterID: [16]byte{1}, NodeID: uint16(node), DiskID: did(i)}))
		e.mems = append(e.mems, m)
		e.disks = append(e.disks, scan.Disk{ID: did(i), FS: m})
	}
	_, _, err = cat.CreateBucket(ctx, "bk", 1)
	must(err)
	l, err := cat.AcquireShard(ctx, "bk", 0, node, time.Minute)
	must(err)
	v, err := cat.OpenVolume(ctx, l, catalogue.OpenParams{ID: catalogue.VolumeID(uint64(node)<<48 | 1),
		Disks: []catalogue.DiskID{did(1), did(2), did(3)}, FormatMajor: 1})
	must(err)
	ep, err := cat.BeginSeal(ctx, l, v.ID)
	must(err)
	var seal format.Seal
	for _, m := range e.mems {
		h := format.VolumeHeader{VolumeID: uint64(v.ID), ShardCount: 1, VolumeNumber: uint64(v.VolumeNumber), Epoch: 1, Bucket: "bk"}
		w, err := volume.Create(m, h, volume.Options{Rand: func() uint32 { return 7 }})
		must(err)
		var ents []volume.Entry
		for _, n := range []string{"a", "b", "a"} {
			ents = append(ents, volume.Entry{Name: n, Payload: []byte("payload " + n)})
		}
		_, err = w.Append(ents)
		must(err)
		seal, err = w.Seal(ep)
		must(err)
		x, err := volume.RebuildIdx(m, "bk", uint64(v.ID))
		must(err)
		_ = x
		must(nidx(m, uint64(v.ID)))
	}
	must(cat.FinishSeal(ctx, l, v.ID, ep, int64(seal.CommittedLength), seal.RecordCount))
	e.vol, err = cat.GetVolume(ctx, v.ID)
	must(err)
	return e
}

func nidx(fsys disk.FS, id uint64) error {
	s := nameindex.NewStore(fsys, nameindex.Options{Clock: clock.NewFake(time.Time{})})
	return s.Rebuild("bk", id)
}

func (e *env) verify() *scan.Report {
	e.t.Helper()
	r, err := scan.Verify(e.ctx, e.cat, e.disks)
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

func (e *env) want(r *scan.Report, kinds ...scan.Kind) {
	e.t.Helper()
	got := map[scan.Kind]int{}
	for _, f := range r.Findings {
		got[f.Kind]++
	}
	if len(got) != len(kinds) {
		e.t.Fatalf("findings %v, want kinds %v", r.Findings, kinds)
	}
	for _, k := range kinds {
		if got[k] == 0 {
			e.t.Fatalf("findings %v, want kind %s", r.Findings, k)
		}
	}
}

func (e *env) path(kind string) string {
	id := uint64(e.vol.ID)
	switch kind {
	case "idx":
		return volume.IdxPath("bk", id)
	case "nidx":
		return volume.NidxPath("bk", id)
	}
	return volume.Path("bk", id)
}

func TestCleanClusterHasNoFindings(t *testing.T) {
	e := newEnv(t)
	r := e.verify()
	e.want(r)
	if r.Volumes != 3 {
		t.Fatalf("examined %d volume files, want 3", r.Volumes)
	}
}

func TestIndexDamageIsFoundAndRebuilt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		damage func(e *env)
		want   scan.Kind
	}{
		{"idx missing", func(e *env) { e.mems[0].Remove(e.path("idx")) }, scan.KindIdxStale},
		{"nidx missing", func(e *env) { e.mems[0].Remove(e.path("nidx")) }, scan.KindNidxStale},
		{"idx garbage", func(e *env) { disk.WriteFileAtomic(e.mems[0], e.path("idx"), []byte("junk")) }, scan.KindIdxStale},
		{"nidx garbage", func(e *env) { disk.WriteFileAtomic(e.mems[0], e.path("nidx"), []byte("junk")) }, scan.KindNidxStale},
		{"nidx without names", func(e *env) {
			b, _ := nameindex.NewBuilder().Encode(uint64(e.vol.ID))
			disk.WriteFileAtomic(e.mems[0], e.path("nidx"), b)
		}, scan.KindNidxStale},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			tc.damage(e)
			r := e.verify()
			e.want(r, tc.want)
			if len(r.Damaged()) != 0 {
				t.Fatalf("index damage reported as damage: %v", r.Damaged())
			}
			dry, err := scan.Rebuild(r, e.disks, false)
			if err != nil || len(dry) != 1 {
				t.Fatalf("dry run: %v %v", dry, err)
			}
			e.want(e.verify(), tc.want) // a dry run writes nothing
			done, err := scan.Rebuild(r, e.disks, true)
			if err != nil || len(done) != 1 {
				t.Fatalf("rebuild: %v %v", done, err)
			}
			e.want(e.verify())
		})
	}
}

func TestMissingAndStrayAndUnknownFiles(t *testing.T) {
	e := newEnv(t)
	e.mems[1].Remove(e.path("vol"))
	r := e.verify()
	e.want(r, scan.KindMissingFile)
	// A leftover volume file the catalogue does not list for this disk.
	e = newEnv(t)
	if err := e.cat.SetReplicaState(e.ctx, e.vol.ID, did(3), catalogue.ReplicaFailed); err != nil {
		t.Fatal(err)
	}
	e.want(e.verify(), scan.KindStray)
}

func TestMissingFileOfUnsealedVolumeIsInformational(t *testing.T) {
	e := newEnv(t)
	l, err := e.cat.AcquireShard(e.ctx, "bk", 0, 1, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := e.cat.OpenVolume(e.ctx, l, catalogue.OpenParams{ID: catalogue.VolumeID(1<<48 | 2),
		Disks: []catalogue.DiskID{did(1)}, FormatMajor: 1}); err != nil {
		t.Fatal(err)
	}
	r := e.verify()
	e.want(r, scan.KindUnsealedGone)
	if len(r.Damaged()) != 0 {
		t.Fatalf("damage: %v", r.Damaged())
	}
}

func TestSealDamage(t *testing.T) {
	e := newEnv(t)
	// Truncate one replica by a byte: it no longer ends in its seal.
	f, err := e.mems[2].OpenFile(e.path("vol"), disk.Write)
	if err != nil {
		t.Fatal(err)
	}
	size, _ := f.Size()
	if err := f.Truncate(size - 8); err != nil {
		t.Fatal(err)
	}
	f.Close()
	r := e.verify()
	if len(r.ByKind(scan.KindNotSealed)) != 1 {
		t.Fatalf("findings: %v", r.Findings)
	}
	if len(r.Damaged()) == 0 {
		t.Fatal("not reported as damage")
	}
}

func TestErasedOnOneReplicaIsNotDamage(t *testing.T) {
	e := newEnv(t)
	f, err := e.mems[0].OpenFile(e.path("vol"), disk.Write)
	if err != nil {
		t.Fatal(err)
	}
	err = volume.Erase(f, []volume.EraseItem{{Loc: locOf(t, f, 2), Name: "b"}})
	f.Close()
	if err != nil {
		t.Fatal(err)
	}
	r := e.verify()
	e.want(r, scan.KindErasePending)
	if len(r.Damaged()) != 0 {
		t.Fatalf("damage: %v", r.Damaged())
	}
}

func TestBitRotInOnePayloadIsReplicaDifference(t *testing.T) {
	e := newEnv(t)
	f, err := e.mems[1].OpenFile(e.path("vol"), disk.Write)
	if err != nil {
		t.Fatal(err)
	}
	loc := locOf(t, f, 2)
	if _, err := f.WriteAt([]byte{0xFF}, loc.Off+int64(loc.Len)-12); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if len(e.verify().Damaged()) == 0 {
		t.Fatal("a flipped payload byte was not reported")
	}
}

func locOf(t *testing.T, f disk.File, seq uint32) volume.Locator {
	t.Helper()
	var loc volume.Locator
	_, err := volume.Scan(f, func(r volume.Rec) error {
		if r.Seq == seq {
			loc = r.Locator
		}
		return nil
	})
	if err != nil || loc.Len == 0 {
		t.Fatalf("locate seq %d: %v", seq, err)
	}
	return loc
}

func TestReportFile(t *testing.T) {
	want := &scan.Report{Volumes: 3, Findings: []scan.Finding{
		{Kind: scan.KindMissingFile, Disk: catalogue.DiskID{1, 2}, Bucket: "a", Volume: 0x0001000000000007, Detail: "gone"},
		{Kind: scan.KindIdxStale, Disk: catalogue.DiskID{3}, Bucket: "b", Volume: 9},
	}}
	var buf bytes.Buffer
	if err := want.Encode(&buf); err != nil {
		t.Fatal(err)
	}
	got, err := scan.DecodeReport(&buf)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("%v: %+v", err, got)
	}
	for _, bad := range []string{"", "{}", `{"format":"storage4-scan-report","version":2}`,
		`{"format":"storage4-scan-report","version":1,"findings":[{"disk":"zz"}]}`} {
		if _, err := scan.DecodeReport(strings.NewReader(bad)); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
}

// A directory that is not the disk it was given as (an empty mount point,
// another disk, another cluster) is not examined: its files would all read as
// missing and the planner would replace them.
func TestWrongDirectoryIsNotExamined(t *testing.T) {
	for name, ident := range map[string]*disk.Identity{
		"empty":         nil,
		"other disk":    {ClusterID: [16]byte{1}, NodeID: 1, DiskID: did(2)},
		"other cluster": {ClusterID: [16]byte{9}, NodeID: 1, DiskID: did(1)},
	} {
		e := newEnv(t)
		m := disk.NewMem(disk.MemOptions{})
		if ident != nil {
			if err := disk.WriteIdentity(m, *ident); err != nil {
				t.Fatal(err)
			}
		}
		e.disks[0].FS = m
		r := e.verify()
		if len(r.Findings) != 1 || r.Findings[0].Kind != scan.KindBadDisk || r.Findings[0].Disk != did(1) || r.Volumes != 2 {
			t.Fatalf("%s: %v", name, r.Findings)
		}
	}
}

// A read error is a finding about that replica; the run goes on.
func TestReadErrorsAreFindings(t *testing.T) {
	for name, tc := range map[string]struct {
		match   func(disk.Op, string) bool
		want    scan.Kind
		volumes int
	}{
		"open":      {func(op disk.Op, vol string) bool { return op.Kind == disk.OpOpen && op.Path == vol }, scan.KindReadError, 3},
		"read":      {func(op disk.Op, vol string) bool { return op.Kind == disk.OpRead && op.Path == vol }, scan.KindReadError, 3},
		"list dir":  {func(op disk.Op, _ string) bool { return op.Kind == disk.OpReadDir && op.Path == "bk" }, scan.KindReadError, 2},
		"list root": {func(op disk.Op, _ string) bool { return op.Kind == disk.OpReadDir && op.Path == "." }, scan.KindBadDisk, 2},
	} {
		e := newEnv(t)
		vol := e.path("vol")
		e.disks[0].FS = disk.NewFaulty(e.mems[0], func() {}, func(op disk.Op) disk.Decision {
			if tc.match(op, vol) {
				return disk.Decision{Err: errors.New("input/output error")}
			}
			return disk.Decision{}
		})
		r := e.verify()
		if len(r.Findings) != 1 || r.Findings[0].Kind != tc.want || r.Findings[0].Disk != did(1) || r.Volumes != tc.volumes {
			t.Fatalf("%s: %d volumes, %v", name, r.Volumes, r.Findings)
		}
	}
}
