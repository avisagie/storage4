// Package scan checks volume files on disks against the catalogue and their
// index files, and rebuilds index files (docs/tools.md §4). It needs no node:
// it reads the disks directly. Verify is read-only; Rebuild writes index
// files only, never volume files and never the catalogue (decision D2:
// catalogue reconstruction is a separate, later tool).
//
// Index files are caches (CLAUDE.md): rebuilding one is always safe, also
// while a node runs, because readers verify every hit against the volume.
package scan

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"storage4/catalogue"
	"storage4/clock"
	"storage4/disk"
	"storage4/format"
	"storage4/nameindex"
	"storage4/names"
	"storage4/volume"
)

// Disk is one disk to examine: its catalogue ID and its file system.
type Disk struct {
	ID catalogue.DiskID
	FS disk.FS
}

// Kind classifies a finding.
type Kind string

const (
	// Errors: data or catalogue are inconsistent.
	KindMissingFile   Kind = "missing-file"   // the catalogue lists an ok replica of a sealed volume, the file is absent
	KindBadHeader     Kind = "bad-header"     // unreadable header, or header disagrees with path or catalogue
	KindNotSealed     Kind = "not-sealed"     // the catalogue says sealed, the file does not end in its seal
	KindSealMismatch  Kind = "seal-mismatch"  // seal length or record count differs from the catalogue
	KindTail          Kind = "tail"           // bytes after the valid prefix of a sealed replica
	KindReplicaDiffer Kind = "replica-differ" // two replicas of a sealed volume differ (beyond erasures)
	KindReadError     Kind = "read-error"     // a replica file or bucket directory cannot be read
	KindBadDisk       Kind = "bad-disk"       // the disk was not examined: no identity file, another disk's or cluster's, or its root cannot be read

	// Repairable by Rebuild.
	KindIdxStale  Kind = "idx-stale"  // .idx of a sealed volume missing, undecodable or stale
	KindNidxStale Kind = "nidx-stale" // .nidx of a sealed volume missing, damaged or lacking a name

	// Not errors.
	KindUnknownVolume Kind = "unknown-volume"   // a .vol the catalogue does not list for this disk
	KindStray         Kind = "stray"            // a .vol whose replica the catalogue calls failed or lost
	KindUnsealedGone  Kind = "unsealed-missing" // an ok replica of an open or sealing volume has no file: its creation failed or recovery has not run; nothing was acknowledged on it (an ack needs every replica)
	KindErasePending  Kind = "erase-pending"    // replicas differ only in erased records: an erasure not applied everywhere yet
)

// Repairable reports whether Rebuild fixes the finding.
func (k Kind) Repairable() bool { return k == KindIdxStale || k == KindNidxStale }

// Info reports whether the finding is informational (not damage).
func (k Kind) Info() bool {
	return k == KindUnknownVolume || k == KindStray || k == KindErasePending || k == KindUnsealedGone
}

// Finding is one result. It never carries file names or metadata.
type Finding struct {
	Kind   Kind
	Disk   catalogue.DiskID
	Bucket string
	Volume uint64
	Detail string
}

func (f Finding) String() string {
	return fmt.Sprintf("%s disk=%x bucket=%s volume=%016x: %s", f.Kind, f.Disk[:4], f.Bucket, f.Volume, f.Detail)
}

// Report is the result of Verify.
type Report struct {
	Findings []Finding
	Volumes  int // volume files examined
}

// Damaged returns the findings that are neither informational nor repairable
// by Rebuild.
func (r *Report) Damaged() []Finding {
	var out []Finding
	for _, f := range r.Findings {
		if !f.Kind.Info() && !f.Kind.Repairable() {
			out = append(out, f)
		}
	}
	return out
}

// ByKind returns the findings of one kind.
func (r *Report) ByKind(k Kind) []Finding {
	var out []Finding
	for _, f := range r.Findings {
		if f.Kind == k {
			out = append(out, f)
		}
	}
	return out
}

type volKey struct {
	bucket string
	id     uint64
}

// rec is what Verify remembers of one record, to compare replicas.
type rec struct {
	volume.Locator
	Type format.RecordType
}

// look is the outcome of scanning one replica file.
type look struct {
	disk catalogue.DiskID
	res  volume.ScanResult
	recs []rec
	// latest maps a name to its newest file record (seq, offset), for the
	// .nidx check. Only for sealed volumes.
	latest map[string]rec
}

// Verify examines every volume file on the given disks. Buckets recorded as
// deleted are skipped (GC's); directories that are not valid bucket names are
// ignored. It reads volume files completely (CRCs) and never writes.
func Verify(ctx context.Context, cat catalogue.Catalogue, disks []Disk) (*Report, error) {
	buckets, err := cat.ListBuckets(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan verify: %w", err)
	}
	state := make(map[string]catalogue.BucketState, len(buckets))
	for _, b := range buckets {
		state[b.Name] = b.State
	}
	meta, err := cat.Meta(ctx)
	if err != nil {
		return nil, fmt.Errorf("scan verify: %w", err)
	}
	rep := &Report{}
	looks := map[volKey][]*look{}
	cvol := map[volKey]catalogue.Volume{}
	for _, d := range disks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// An empty mount point or the wrong directory would otherwise read as
		// a disk that lost every file.
		root, why := openDisk(d, meta.ClusterID)
		if why != "" {
			rep.Findings = append(rep.Findings, Finding{Kind: KindBadDisk, Disk: d.ID, Detail: why})
			continue
		}
		if err := verifyDisk(ctx, cat, d, root, state, rep, looks, cvol); err != nil {
			return nil, err
		}
	}
	keys := make([]volKey, 0, len(looks))
	for k := range looks {
		keys = append(keys, k)
	}
	sortKeys(keys)
	for _, k := range keys {
		compare(rep, k, looks[k])
	}
	return rep, nil
}

func sortKeys(keys []volKey) {
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].bucket != keys[j].bucket {
			return keys[i].bucket < keys[j].bucket
		}
		return keys[i].id < keys[j].id
	})
}

// openDisk lists the disk's root after checking that it is the disk it was
// given as. A non-empty why means the disk cannot be examined.
func openDisk(d Disk, cluster [16]byte) (root []string, why string) {
	id, err := disk.ReadIdentity(d.FS)
	switch {
	case err != nil:
		return nil, fmt.Sprintf("identity file: %v", err)
	case id.ClusterID != cluster:
		return nil, "the disk belongs to another cluster"
	case catalogue.DiskID(id.DiskID) != d.ID:
		return nil, fmt.Sprintf("the disk's identity says it is disk %x", id.DiskID[:4])
	}
	root, err = d.FS.ReadDir(".")
	if err != nil {
		return nil, fmt.Sprintf("read disk root: %v", err)
	}
	return root, ""
}

func verifyDisk(ctx context.Context, cat catalogue.Catalogue, d Disk, root []string, state map[string]catalogue.BucketState,
	rep *Report, looks map[volKey][]*look, cvol map[volKey]catalogue.Volume) error {
	vols, err := cat.ListDiskVolumes(ctx, d.ID)
	if err != nil {
		return fmt.Errorf("scan verify: %w", err)
	}
	listed := map[volKey]catalogue.Volume{}
	replica := map[volKey]catalogue.Replica{}
	for _, v := range vols {
		if state[v.Bucket] == catalogue.BucketDeleted {
			continue
		}
		k := volKey{v.Bucket, uint64(v.ID)}
		listed[k] = v
		cvol[k] = v
		for _, r := range v.Replicas {
			if r.Disk == d.ID {
				replica[k] = r
			}
		}
	}
	seen := map[volKey]bool{}
	unread := map[string]error{} // bucket directories that cannot be listed
	for _, b := range root {
		if names.ValidateBucket(b) != nil || state[b] == catalogue.BucketDeleted {
			continue
		}
		ents, err := d.FS.ReadDir(b)
		if err != nil {
			if st, serr := d.FS.Stat(b); serr != nil || st.IsDir {
				unread[b] = err
			}
			continue // otherwise a file at the root, not a directory
		}
		for _, e := range ents {
			hex, ok := strings.CutSuffix(e, ".vol")
			if !ok || len(hex) != 16 {
				continue
			}
			id, err := strconv.ParseUint(hex, 16, 64)
			if err != nil {
				continue
			}
			k := volKey{b, id}
			seen[k] = true
			if err := ctx.Err(); err != nil {
				return err
			}
			rep.Volumes++
			v, known := listed[k]
			add := func(kind Kind, format string, a ...any) {
				rep.Findings = append(rep.Findings, Finding{kind, d.ID, b, id, fmt.Sprintf(format, a...)})
			}
			if !known {
				add(KindUnknownVolume, "the catalogue does not list this disk as a replica")
				continue
			}
			if st := replica[k].State; st != catalogue.ReplicaOK {
				add(KindStray, "replica is %s", st)
				continue
			}
			if l := examine(d, b, id, v, add); l != nil {
				looks[k] = append(looks[k], l)
			}
		}
	}
	keys := make([]volKey, 0, len(replica))
	for k := range replica {
		keys = append(keys, k)
	}
	sortKeys(keys)
	reported := map[string]bool{}
	for _, k := range keys {
		if replica[k].State != catalogue.ReplicaOK || seen[k] {
			continue
		}
		kind, detail := KindMissingFile, "the catalogue lists an ok replica; the file is absent"
		if cvol[k].State != catalogue.VolumeSealed {
			kind = KindUnsealedGone
		}
		if err := unread[k.bucket]; err != nil {
			kind, detail = KindReadError, fmt.Sprintf("bucket directory: %v", err)
			reported[k.bucket] = true
		}
		rep.Findings = append(rep.Findings, Finding{kind, d.ID, k.bucket, k.id, detail})
	}
	// An unreadable directory the catalogue lists nothing in is still reported.
	for _, b := range root {
		if err := unread[b]; err != nil && !reported[b] {
			rep.Findings = append(rep.Findings, Finding{Kind: KindReadError, Disk: d.ID, Bucket: b, Detail: fmt.Sprintf("bucket directory: %v", err)})
		}
	}
	return nil
}

// examine scans one replica file against the catalogue's record of the volume.
// A returned look is nil if the file could not be read as a volume.
func examine(d Disk, bucket string, id uint64, v catalogue.Volume, add func(Kind, string, ...any)) *look {
	f, err := d.FS.OpenFile(volume.Path(bucket, id), 0)
	if err != nil {
		add(KindReadError, "open volume: %v", err)
		return nil
	}
	defer f.Close()
	l := &look{disk: d.ID}
	sealed := v.State == catalogue.VolumeSealed
	if sealed {
		l.latest = map[string]rec{}
	}
	res, err := volume.Scan(f, func(r volume.Rec) error {
		l.recs = append(l.recs, rec{r.Locator, r.Type})
		if sealed && r.Type == format.TypeFile {
			l.latest[string(r.Name)] = rec{r.Locator, r.Type}
		}
		return nil
	})
	if err != nil {
		if isFormatErr(err) {
			add(KindBadHeader, "unreadable volume header: %v", err)
		} else {
			add(KindReadError, "%v", err)
		}
		return nil
	}
	l.res = res
	h := res.Header
	if h.VolumeID != id || h.Bucket != bucket {
		add(KindBadHeader, "header names volume %016x in %q", h.VolumeID, h.Bucket)
		return nil
	}
	if int(h.Shard) != v.Shard || int64(h.VolumeNumber) != v.VolumeNumber {
		add(KindBadHeader, "header says shard %d number %d, the catalogue says shard %d number %d",
			h.Shard, h.VolumeNumber, v.Shard, v.VolumeNumber)
	}
	if !sealed {
		return l // an open or sealing volume may have a torn tail; recovery owns it
	}
	switch {
	case !res.Sealed:
		add(KindNotSealed, "the catalogue says sealed; the valid prefix ends at %d of %d bytes without a seal", res.End, res.Size)
		return l
	case res.Seal.CommittedLength != uint64(v.CommittedLength) || res.Seal.RecordCount != v.RecordCount:
		add(KindSealMismatch, "seal says length %d count %d, the catalogue says length %d count %d",
			res.Seal.CommittedLength, res.Seal.RecordCount, v.CommittedLength, v.RecordCount)
	}
	if res.End != res.Size {
		add(KindTail, "%d bytes after the seal", res.Size-res.End)
	}
	checkIdx(d, bucket, id, l, add)
	return l
}

// isFormatErr reports whether err says the bytes are not a valid volume (as
// opposed to the disk failing to read them).
func isFormatErr(err error) bool {
	for _, e := range []error{format.ErrShort, format.ErrBadMagic, format.ErrCorrupt, format.ErrInvalid,
		format.ErrUnsupported, io.EOF, io.ErrUnexpectedEOF} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// checkIdx examines the two index files of a sealed replica.
func checkIdx(d Disk, bucket string, id uint64, l *look, add func(Kind, string, ...any)) {
	x, err := readIdx(d.FS, bucket, id)
	switch {
	case err != nil:
		add(KindIdxStale, "%v", err)
	default:
		for _, r := range l.recs {
			e, ok := x.Lookup(r.Seq)
			if !ok || e.Off != r.Off || e.Len != r.Len {
				add(KindIdxStale, "entry for seq %d disagrees with the volume", r.Seq)
				break
			}
		}
	}
	if err := checkNidx(d.FS, bucket, id, l); err != nil {
		add(KindNidxStale, "%v", err)
	}
}

func readIdx(fsys disk.FS, bucket string, id uint64) (*volume.Idx, error) {
	b, err := disk.ReadFile(fsys, volume.IdxPath(bucket, id))
	if err != nil {
		return nil, fmt.Errorf(".idx unreadable: %w", err)
	}
	x, err := volume.DecodeIdx(b, id)
	if err != nil {
		return nil, fmt.Errorf(".idx undecodable: %w", err)
	}
	return x, nil
}

// checkNidx requires a valid table in which the newest file record of every
// name is a candidate. Entries for erased names are allowed to remain: the
// lookup rule uses them to answer "erased".
func checkNidx(fsys disk.FS, bucket string, id uint64, l *look) error {
	f, err := fsys.OpenFile(volume.NidxPath(bucket, id), 0)
	if err != nil {
		return fmt.Errorf(".nidx unreadable: %w", err)
	}
	defer f.Close()
	r, err := nameindex.OpenReader(f, id)
	if err != nil {
		return fmt.Errorf(".nidx invalid: %w", err)
	}
	if err := r.Verify(); err != nil {
		return fmt.Errorf(".nidx damaged: %w", err)
	}
	for name, rc := range l.latest {
		cands, err := r.Candidates(nameindex.Fingerprint([]byte(name)))
		if err != nil {
			return fmt.Errorf(".nidx damaged: %w", err)
		}
		found := false
		for _, c := range cands {
			if c.Seq == rc.Seq && c.Off == rc.Off {
				found = true
				break
			}
		}
		if !found {
			return errors.New(".nidx lacks a name of the volume")
		}
	}
	return nil
}

// compare checks the replicas of one sealed volume against each other. A
// record that is erased on some replicas and a file record on others is an
// erasure not yet applied everywhere (informational); anything else that
// differs is damage.
func compare(rep *Report, k volKey, ls []*look) {
	if len(ls) < 2 || ls[0].res.Seal == nil && ls[1].res.Seal == nil {
		return
	}
	base := ls[0]
	for _, o := range ls[1:] {
		if base.res.Sealed != o.res.Sealed {
			continue // reported per replica as not-sealed
		}
		kind, detail := diff(base.recs, o.recs)
		if kind == "" && base.res.Seal != nil && o.res.Seal != nil {
			a, b := base.res.Seal, o.res.Seal
			if a.CommittedLength != b.CommittedLength || a.RecordCount != b.RecordCount || a.LastSeq != b.LastSeq {
				kind, detail = KindReplicaDiffer, "the seal records differ"
			}
		}
		if kind == "" {
			continue
		}
		rep.Findings = append(rep.Findings, Finding{kind, o.disk, k.bucket, k.id,
			fmt.Sprintf("differs from the replica on disk %x: %s", base.disk[:4], detail)})
	}
}

func diff(a, b []rec) (Kind, string) {
	if len(a) != len(b) {
		return KindReplicaDiffer, fmt.Sprintf("%d records against %d", len(a), len(b))
	}
	erased := false
	for i := range a {
		x, y := a[i], b[i]
		if x.Type == format.TypeSeal && y.Type == format.TypeSeal {
			// Each replica draws its own check value for the seal record;
			// the seal's content is compared by the caller.
			x.Check, y.Check = 0, 0
		}
		if x == y {
			continue
		}
		if x.Seq == y.Seq && x.Off == y.Off && x.Len == y.Len &&
			(x.Type == format.TypeErased || y.Type == format.TypeErased) &&
			(x.Type == format.TypeFile || y.Type == format.TypeFile) {
			erased = true // the header CRC and check change when a record is erased
			continue
		}
		return KindReplicaDiffer, fmt.Sprintf("record seq %d differs: %+v vs %+v", x.Seq, x, y)
	}
	if erased {
		return KindErasePending, "some records are erased on one replica only"
	}
	return "", ""
}

// Rebuilt lists what Rebuild did (or, in a dry run, would do).
type Rebuilt struct {
	Disk   catalogue.DiskID
	Bucket string
	Volume uint64
	Idx    bool
	Nidx   bool
}

// Rebuild fixes the repairable findings of rep: it rewrites the .idx and
// .nidx of the sealed volume replicas the report names. Without apply it
// only lists them. Volume files and the catalogue are never touched; an index
// is written only from a volume file that scans as sealed with matching ID
// and bucket. Replicas with damage Rebuild cannot fix are left alone.
func Rebuild(rep *Report, disks []Disk, apply bool) ([]Rebuilt, error) {
	fsOf := map[catalogue.DiskID]disk.FS{}
	for _, d := range disks {
		fsOf[d.ID] = d.FS
	}
	type key struct {
		disk   catalogue.DiskID
		bucket string
		id     uint64
	}
	todo := map[key]*Rebuilt{}
	var order []key
	for _, f := range rep.Findings {
		if !f.Kind.Repairable() {
			continue
		}
		k := key{f.Disk, f.Bucket, f.Volume}
		r := todo[k]
		if r == nil {
			r = &Rebuilt{Disk: f.Disk, Bucket: f.Bucket, Volume: f.Volume}
			todo[k] = r
			order = append(order, k)
		}
		if f.Kind == KindIdxStale {
			r.Idx = true
		} else {
			r.Nidx = true
		}
	}
	var out []Rebuilt
	for _, k := range order {
		r := todo[k]
		fsys, ok := fsOf[k.disk]
		if !ok {
			continue
		}
		if apply {
			if r.Idx {
				if _, err := volume.RebuildIdx(fsys, k.bucket, k.id); err != nil {
					return out, fmt.Errorf("scan rebuild: %w", err)
				}
			}
			if r.Nidx {
				if err := rebuildNidx(fsys, k.bucket, k.id); err != nil {
					return out, fmt.Errorf("scan rebuild: %w", err)
				}
			}
		}
		out = append(out, *r)
	}
	return out, nil
}

// rebuildNidx rewrites a .nidx without the node's handle pool: a throwaway
// Store over the same file system. Its clock is never used (no handles are
// kept past the call).
func rebuildNidx(fsys disk.FS, bucket string, id uint64) error {
	s := nameindex.NewStore(fsys, nameindex.Options{Clock: clock.NewFake(time.Time{})})
	return s.Rebuild(bucket, id)
}
