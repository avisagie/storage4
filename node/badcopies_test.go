package node

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"

	"storage4/disk"
	"storage4/format"
	"storage4/volume"
)

// A large file's damage shows only after the response has started, so that
// GET is cut short. The next one must read another replica, whichever of the
// three is the intact one.
func TestLargeCorruptCopyIsAvoidedOnRetry(t *testing.T) {
	data := bytes.Repeat([]byte("payload "), 40_000) // several 64 KiB chunks
	for _, sealed := range []bool{false, true} {
		for intact := range 3 {
			t.Run(fmt.Sprintf("sealed=%v/intact=%d", sealed, intact), func(t *testing.T) {
				r := newRigWith(t, 3, Config{DefaultShards: 1}, nil)
				r.want(r.put("/b/c/a", data), 201)
				if sealed {
					r.restart()
				}
				for i := range 3 {
					if i != intact {
						corruptLastRecord(t, r, i)
					}
				}
				// get reports whether the whole file arrived. A cut-off body is
				// the allowed failure; wrong bytes are not.
				get := func() bool {
					res, err := http.Get(r.srv.URL + "/b/c/a")
					if err != nil {
						return false
					}
					defer res.Body.Close()
					b, err := io.ReadAll(res.Body)
					if err != nil || res.StatusCode != 200 {
						return false
					}
					if !bytes.Equal(b, data) {
						t.Fatal("wrong bytes served")
					}
					return true
				}
				ok := false
				for range 3 { // at most two bad copies to learn about
					if ok = get(); ok {
						break
					}
				}
				if !ok {
					t.Fatal("the intact replica was never read")
				}
				if !get() {
					t.Fatal("a later GET met a bad copy again")
				}
			})
		}
	}
}

// corruptLastRecord flips bytes at the end of the last file record's payload
// on one disk.
func corruptLastRecord(t *testing.T, r *rig, diskIdx int) {
	t.Helper()
	vs, err := r.cat.ListShardVolumes(context.Background(), "c", 0)
	if err != nil {
		t.Fatal(err)
	}
	f, err := r.fs[diskIdx].OpenFile(volume.Path("c", uint64(vs[0].ID)), disk.Write)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var off, ln int64
	if _, err := volume.Scan(f, func(rec volume.Rec) error {
		if rec.Type == format.TypeFile {
			off, ln = rec.Off, int64(rec.Len)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte{0xFF, 0xFF}, off+ln-24); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
}
