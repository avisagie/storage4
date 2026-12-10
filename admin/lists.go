package admin

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"storage4/catalogue"
)

// The export of the deletion and erasure lists (design-notes §11): what a
// restore from old disks must not bring back. It is kept apart from the
// catalogue's own backups. JSON lines, so it stays readable without this
// program:
//
//	{"format":"storage4-lists","version":1,"cluster_id":"..."}
//	{"bucket":{"name":"b","state":"deleted",...}}   one per bucket not active
//	{"erasure":{"volume":"...","seq":1,"check":2}}  one per erased record
//	{"end":{"buckets":1,"erasures":1}}              missing: the file is cut off
//
// It holds no names of files, only locators.
const (
	listsFormat  = "storage4-lists"
	listsVersion = 1
	listsPage    = 1000
)

// ListedBucket is a deleted (or restored) bucket in an export.
type ListedBucket struct {
	Name      string                `json:"name"`
	State     catalogue.BucketState `json:"state"`
	Shards    int                   `json:"shards"`
	CipherID  uint16                `json:"cipher_id"`
	CreatedAt time.Time             `json:"created_at"`
	DeletedAt time.Time             `json:"deleted_at"`
}

// Lists is the content of an export.
type Lists struct {
	ClusterID [16]byte
	Buckets   []ListedBucket
	Erasures  []catalogue.Locator
}

type listsLine struct {
	Format    string        `json:"format,omitempty"`
	Version   int           `json:"version,omitempty"`
	ClusterID string        `json:"cluster_id,omitempty"`
	Bucket    *ListedBucket `json:"bucket,omitempty"`
	Erasure   *listedRecord `json:"erasure,omitempty"`
	End       *listsEnd     `json:"end,omitempty"`
}

type listedRecord struct {
	Volume string `json:"volume"`
	Seq    uint32 `json:"seq"`
	Check  uint32 `json:"check"`
}

type listsEnd struct {
	Buckets  int `json:"buckets"`
	Erasures int `json:"erasures"`
}

// ExportLists writes the whole of both lists to w and returns how many entries
// of each it wrote. It is a full snapshot every time; both lists only grow.
func ExportLists(ctx context.Context, cat catalogue.Catalogue, w io.Writer) (buckets, erasures int, err error) {
	buckets, erasures, err = exportLists(ctx, cat, w)
	if err != nil {
		err = fmt.Errorf("export lists: %w", err)
	}
	return buckets, erasures, err
}

func exportLists(ctx context.Context, cat catalogue.Catalogue, w io.Writer) (int, int, error) {
	meta, err := cat.Meta(ctx)
	if err != nil {
		return 0, 0, err
	}
	all, err := cat.ListBuckets(ctx)
	if err != nil {
		return 0, 0, err
	}
	bw := bufio.NewWriter(w)
	enc := json.NewEncoder(bw) // one value per line; write errors stick in bw
	if err := enc.Encode(listsLine{Format: listsFormat, Version: listsVersion, ClusterID: hex.EncodeToString(meta.ClusterID[:])}); err != nil {
		return 0, 0, err
	}
	var end listsEnd
	for _, b := range all {
		if b.State == catalogue.BucketActive {
			continue
		}
		l := ListedBucket{Name: b.Name, State: b.State, Shards: b.Shards, CipherID: b.CipherID, CreatedAt: b.CreatedAt.UTC(), DeletedAt: b.DeletedAt.UTC()}
		if err := enc.Encode(listsLine{Bucket: &l}); err != nil {
			return 0, 0, err
		}
		end.Buckets++
	}
	var after catalogue.Locator
	for {
		page, err := cat.ListErasures(ctx, after, listsPage)
		if err != nil {
			return 0, 0, err
		}
		if len(page) == 0 {
			break
		}
		for _, l := range page {
			if err := enc.Encode(listsLine{Erasure: &listedRecord{Volume: l.Volume.String(), Seq: l.Seq, Check: l.Check}}); err != nil {
				return 0, 0, err
			}
		}
		end.Erasures += len(page)
		after = page[len(page)-1]
	}
	if err := enc.Encode(listsLine{End: &end}); err != nil {
		return 0, 0, err
	}
	return end.Buckets, end.Erasures, bw.Flush()
}

// ErrBadExport: not an export of this version, damaged, or cut off.
var ErrBadExport = errors.New("not a usable export of the deletion and erasure lists")

// ReadLists reads an export written by ExportLists. It refuses a file that is
// not complete.
func ReadLists(r io.Reader) (*Lists, error) {
	sc := bufio.NewScanner(r) // lines are far below its 64 KiB limit
	var out Lists
	var ended bool
	for n := 1; sc.Scan(); n++ {
		var l listsLine
		bad := func(why string) (*Lists, error) {
			return nil, fmt.Errorf("%w: line %d: %s", ErrBadExport, n, why)
		}
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
			return bad("not JSON")
		}
		switch {
		case n == 1:
			id, err := hex.DecodeString(l.ClusterID)
			if l.Format != listsFormat || l.Version != listsVersion || err != nil || len(id) != len(out.ClusterID) {
				return bad("unknown header")
			}
			copy(out.ClusterID[:], id)
		case ended:
			return bad("data after the end")
		case l.Bucket != nil:
			out.Buckets = append(out.Buckets, *l.Bucket)
		case l.Erasure != nil:
			v, err := catalogue.ParseVolumeID(l.Erasure.Volume)
			if err != nil {
				return bad("bad volume ID")
			}
			out.Erasures = append(out.Erasures, catalogue.Locator{Volume: v, Seq: l.Erasure.Seq, Check: l.Erasure.Check})
		case l.End != nil:
			if l.End.Buckets != len(out.Buckets) || l.End.Erasures != len(out.Erasures) {
				return bad("counts do not match")
			}
			ended = true
		default:
			return bad("unknown line")
		}
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrBadExport, err)
	}
	if !ended {
		return nil, fmt.Errorf("%w: cut off", ErrBadExport)
	}
	return &out, nil
}
