package main

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"storage4/admin"
	"storage4/catalogue"
	"storage4/disk"
	"storage4/scan"
)

func cmdAssignNodeID(ctx context.Context, e *env, c *call) error {
	args, err := c.parse(1, 1)
	if err != nil {
		return err
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	id, err := admin.AssignNodeID(ctx, cat, args[0])
	if err != nil {
		return err
	}
	fmt.Fprintf(e.stdout, "node %q has id %d\n", args[0], id)
	return nil
}

func cmdDiskAdd(ctx context.Context, e *env, c *call) error {
	args, err := c.parse(1, 1)
	if err != nil {
		return err
	}
	_, meta, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	fsys, err := disk.NewOS(args[0])
	if err != nil {
		return err
	}
	id, added, err := admin.AddDisk(fsys, meta.ClusterID, e.rand, e.clock.Now().UnixNano())
	if err != nil {
		return err
	}
	what := "already a disk of this cluster"
	if added {
		what = "added"
	}
	fmt.Fprintf(e.stdout, "%s: disk %s\n", what, id)
	return nil
}

func cmdDiskList(ctx context.Context, e *env, c *call) error {
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	disks, err := cat.Disks(ctx)
	if err != nil {
		return err
	}
	for _, d := range disks {
		seen := "never"
		if !d.LastSeen.IsZero() {
			seen = d.LastSeen.UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(e.stdout, "%s node %d %s used %d of %d bytes, last seen %s\n", d.ID, d.Node, d.State, d.UsedBytes, d.CapacityBytes, seen)
	}
	return nil
}

func cmdDiskSetState(ctx context.Context, e *env, c *call) error {
	yes := c.flags.Bool("yes", false, "")
	args, err := c.parse(2, 2)
	if err != nil {
		return err
	}
	id, err := catalogue.ParseDiskID(args[0])
	if err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	// "read-only" on the command line, whatever the catalogue calls it.
	state := catalogue.DiskState(args[1])
	if args[1] == "read-only" {
		state = catalogue.DiskReadOnly
	}
	use, err := admin.SetDiskState(ctx, cat, id, state, e.confirmer(*yes))
	if err != nil {
		return err
	}
	fmt.Fprintf(e.stdout, "disk %s is %s; %d volumes on it, %d of them only there\n", id, args[1], use.Volumes, use.Alone)
	return nil
}

func cmdBucketDelete(ctx context.Context, e *env, c *call) error {
	yes := c.flags.Bool("yes", false, "")
	args, err := c.parse(1, 1)
	if err != nil {
		return err
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	if err := admin.DeleteBucket(ctx, cat, args[0], e.confirmer(*yes)); err != nil {
		return err
	}
	fmt.Fprintf(e.stdout, "bucket %q is deleted\n", args[0])
	return nil
}

func cmdErase(ctx context.Context, e *env, c *call) error {
	yes := c.flags.Bool("yes", false, "")
	url := c.flags.String("node", "", "")
	tokenFile := c.flags.String("token-file", "", "")
	args, err := c.parse(2, 2)
	if err != nil {
		return err
	}
	if *url == "" {
		return fmt.Errorf("%w: --node is required", errUsage)
	}
	token, err := secretFile(*tokenFile)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: time.Minute}
	api := admin.API{BaseURL: strings.TrimSuffix(*url, "/"), Token: token, Do: client.Do}
	if err := admin.Erase(ctx, api, args[0], args[1], e.confirmer(*yes)); err != nil {
		return err
	}
	fmt.Fprintln(e.stdout, "erasure recorded; `store admin pending-erasures` shows when every disk has applied it")
	return nil
}

func cmdPendingErasures(ctx context.Context, e *env, c *call) error {
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	pending, err := admin.PendingErasures(ctx, cat)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		fmt.Fprintln(e.stdout, "every disk has applied every erasure")
		return nil
	}
	for _, p := range pending {
		more := ""
		if p.More {
			more = " or more"
		}
		fmt.Fprintf(e.stdout, "disk %s node %d %s: %d%s pending\n", p.Disk, p.Node, p.State, p.Pending, more)
	}
	return errFindings
}

// writeFile publishes what write produces at path, or leaves path alone.
func writeFile(path string, write func(io.Writer) error) (err error) {
	f, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
			_ = os.Remove(f.Name())
		}
	}()
	if err := write(f); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), path); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func cmdExportLists(ctx context.Context, e *env, c *call) error {
	args, err := c.parse(1, 1)
	if err != nil {
		return err
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	var buckets, erasures int
	err = writeFile(args[0], func(w io.Writer) error {
		var err error
		buckets, erasures, err = admin.ExportLists(ctx, cat, w)
		return err
	})
	if err != nil {
		return err
	}
	fmt.Fprintf(e.stdout, "wrote %d buckets and %d erasures to %s\n", buckets, erasures, args[0])
	return nil
}

type stringList []string

func (s *stringList) String() string     { return strings.Join(*s, ",") }
func (s *stringList) Set(v string) error { *s = append(*s, v); return nil }

func cmdRepair(ctx context.Context, e *env, c *call) error {
	var files stringList
	c.flags.Var(&files, "report", "")
	apply := c.flags.Bool("apply", false, "")
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	var reports []*scan.Report
	for _, path := range files {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		r, err := scan.DecodeReport(f)
		_ = f.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		reports = append(reports, r)
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return err
	}
	var seed [32]byte
	if _, err := io.ReadFull(e.rand, seed[:]); err != nil {
		return err
	}
	plan, err := admin.PlanRepair(ctx, cat, admin.RepairOptions{Reports: reports, Apply: *apply, Rand: rand.New(rand.NewChaCha8(seed)).Uint32})
	if plan != nil {
		printPlan(e, plan)
	}
	if err != nil {
		return err
	}
	switch {
	case len(plan.Volumes) == 0:
		fmt.Fprintln(e.stdout, "nothing to repair")
	case !*apply:
		fmt.Fprintln(e.stdout, "dry run; --apply carries this out")
	}
	return nil
}

func printPlan(e *env, plan *admin.RepairPlan) {
	list := func(what string, ids []catalogue.DiskID) {
		for _, id := range ids {
			fmt.Fprintf(e.stdout, "  %s %s\n", what, id)
		}
	}
	for _, v := range plan.Volumes {
		fmt.Fprintf(e.stdout, "volume %s bucket %s\n", v.Volume, v.Bucket)
		list("mark failed on disk", v.Fail)
		list("mark lost on disk", v.Lose)
		list("withdraw target disk", v.Cancel)
		list("copy to disk", v.Add)
		if v.Problem != "" {
			fmt.Fprintf(e.stdout, "  problem: %s\n", v.Problem)
		}
	}
}
