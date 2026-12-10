package admin_test

import (
	"bytes"
	"errors"
	"slices"
	"strings"
	"testing"

	"storage4/admin"
	"storage4/catalogue"
)

// answer is a Confirm that records the questions it was asked.
func answer(yes bool, asked *[]string) admin.Confirm {
	return func(q string) (bool, error) {
		*asked = append(*asked, q)
		return yes, nil
	}
}

func (e *env) diskState(id catalogue.DiskID) catalogue.DiskState {
	e.t.Helper()
	ds, err := e.cat.Disks(e.ctx)
	e.must(err)
	for _, d := range ds {
		if d.ID == id {
			return d.State
		}
	}
	return ""
}

func TestSetDiskState(t *testing.T) {
	e, ids := newEnv(t, 3, 2)
	var asked []string

	// Reversible states need no confirmation.
	use, err := admin.SetDiskState(e.ctx, e.cat, did(1, 1), catalogue.DiskReadOnly, nil)
	e.must(err)
	if use != (admin.DiskUse{Volumes: 2}) || e.diskState(did(1, 1)) != catalogue.DiskReadOnly {
		t.Fatalf("readonly: %+v %v", use, e.diskState(did(1, 1)))
	}
	_, err = admin.SetDiskState(e.ctx, e.cat, did(1, 1), catalogue.DiskActive, nil)
	e.must(err)

	for _, c := range []admin.Confirm{nil, answer(false, &asked)} {
		if _, err := admin.SetDiskState(e.ctx, e.cat, did(1, 1), catalogue.DiskGone, c); !errors.Is(err, admin.ErrNotConfirmed) {
			t.Fatalf("gone without yes: %v", err)
		}
		if e.diskState(did(1, 1)) != catalogue.DiskActive {
			t.Fatal("changed without confirmation")
		}
	}
	if len(asked) != 1 || strings.Contains(asked[0], "unreadable") {
		t.Fatalf("question: %q", asked)
	}
	_, err = admin.SetDiskState(e.ctx, e.cat, did(1, 1), catalogue.DiskGone, answer(true, &asked))
	e.must(err)
	_, err = admin.SetDiskState(e.ctx, e.cat, did(1, 1), catalogue.DiskGone, nil) // already: nothing to ask
	e.must(err)
	if _, err := admin.SetDiskState(e.ctx, e.cat, did(1, 1), catalogue.DiskActive, nil); !errors.Is(err, catalogue.ErrDiskGone) {
		t.Fatalf("gone is terminal: %v", err)
	}

	// The last good copy of one volume: the operator is told.
	e.must(e.cat.SetReplicaState(e.ctx, ids[0], did(3, 1), catalogue.ReplicaFailed))
	asked = nil
	use, err = admin.SetDiskState(e.ctx, e.cat, did(2, 1), catalogue.DiskGone, answer(false, &asked))
	if !errors.Is(err, admin.ErrNotConfirmed) || use != (admin.DiskUse{Volumes: 2, Alone: 1}) || !strings.Contains(asked[0], "for 1 of them the only good one") {
		t.Fatalf("%+v %q %v", use, asked, err)
	}

	if _, err := admin.SetDiskState(e.ctx, e.cat, did(9, 9), catalogue.DiskActive, nil); !errors.Is(err, catalogue.ErrUnknownDisk) {
		t.Fatal(err)
	}
	if _, err := admin.SetDiskState(e.ctx, e.cat, did(2, 1), "broken", nil); !errors.Is(err, catalogue.ErrInvalidArgument) {
		t.Fatal(err)
	}
}

func TestDeleteBucket(t *testing.T) {
	e, _ := newEnv(t, 3, 1)
	var asked []string
	if err := admin.DeleteBucket(e.ctx, e.cat, "b", answer(false, &asked)); !errors.Is(err, admin.ErrNotConfirmed) {
		t.Fatal(err)
	}
	b, err := e.cat.GetBucket(e.ctx, "b")
	e.must(err)
	if b.State != catalogue.BucketActive {
		t.Fatal("deleted without confirmation")
	}
	e.must(admin.DeleteBucket(e.ctx, e.cat, "b", answer(true, &asked)))
	e.must(admin.DeleteBucket(e.ctx, e.cat, "b", nil)) // already deleted
	b, err = e.cat.GetBucket(e.ctx, "b")
	e.must(err)
	if b.State != catalogue.BucketDeleted || len(asked) != 2 {
		t.Fatalf("%v %q", b.State, asked)
	}
	// A deleted bucket's volumes no longer count as depending on a disk.
	use, err := admin.SetDiskState(e.ctx, e.cat, did(1, 1), catalogue.DiskReadOnly, nil)
	e.must(err)
	if use != (admin.DiskUse{}) {
		t.Fatalf("%+v", use)
	}
	if err := admin.DeleteBucket(e.ctx, e.cat, "never", answer(true, &asked)); !errors.Is(err, catalogue.ErrBucketNotFound) {
		t.Fatal(err)
	}
}

func TestAssignNodeID(t *testing.T) {
	e, _ := newEnv(t, 1, 0)
	a, err := admin.AssignNodeID(e.ctx, e.cat, "new")
	e.must(err)
	b, err := admin.AssignNodeID(e.ctx, e.cat, "new")
	e.must(err)
	if a != b || a == 0 {
		t.Fatal(a, b)
	}
}

func TestExportLists(t *testing.T) {
	e, ids := newEnv(t, 3, 3)
	l, err := e.cat.AcquireShard(e.ctx, "b", 0, 1, 0x7fffffff)
	e.must(err)
	var locs []catalogue.Locator // more than one page
	for i := range 2500 {
		locs = append(locs, catalogue.Locator{Volume: ids[i%3], Seq: uint32(i + 1), Check: uint32(i) * 7})
	}
	e.must(e.cat.AddErasures(e.ctx, l, locs))
	_, _, err = e.cat.CreateBucket(e.ctx, "old", 4)
	e.must(err)
	e.must(e.cat.DeleteBucket(e.ctx, "old"))

	var buf bytes.Buffer
	nb, ne, err := admin.ExportLists(e.ctx, e.cat, &buf)
	e.must(err)
	got, err := admin.ReadLists(bytes.NewReader(buf.Bytes()))
	e.must(err)
	want, err := e.cat.ListErasures(e.ctx, catalogue.Locator{}, 10000)
	e.must(err)
	meta, err := e.cat.Meta(e.ctx)
	e.must(err)
	if nb != 1 || ne != 2500 || !slices.Equal(got.Erasures, want) || got.ClusterID != meta.ClusterID {
		t.Fatal(nb, ne, len(got.Erasures))
	}
	if len(got.Buckets) != 1 || got.Buckets[0].Name != "old" || got.Buckets[0].State != catalogue.BucketDeleted ||
		got.Buckets[0].Shards != 4 || got.Buckets[0].DeletedAt.IsZero() {
		t.Fatalf("%+v", got.Buckets)
	}

	lines := strings.SplitAfter(strings.TrimSuffix(buf.String(), "\n"), "\n")
	for what, bad := range map[string]string{
		"empty":     "",
		"cut off":   strings.Join(lines[:len(lines)-1], ""),
		"a line":    strings.Join(slices.Delete(slices.Clone(lines), 5, 6), ""),
		"torn":      buf.String()[:buf.Len()-40],
		"version":   strings.Replace(buf.String(), `"version":1`, `"version":2`, 1),
		"after end": buf.String() + "\n" + lines[2],
		"junk":      lines[0] + "{}\n",
	} {
		if _, err := admin.ReadLists(strings.NewReader(bad)); !errors.Is(err, admin.ErrBadExport) {
			t.Errorf("%s: %v", what, err)
		}
	}

	if _, _, err := admin.ExportLists(e.ctx, e.cat, failWriter{}); err == nil {
		t.Fatal("write error swallowed")
	}
}

type failWriter struct{}

func (failWriter) Write([]byte) (int, error) { return 0, errors.New("disk full") }
