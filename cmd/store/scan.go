package main

import (
	"context"
	"fmt"
	"io"

	"storage4/catalogue"
	"storage4/disk"
	"storage4/scan"
)

// scanDisks opens the directories. A directory without a readable identity
// keeps the zero disk ID and is reported by Verify as a bad disk.
func scanDisks(dirs []string) ([]scan.Disk, error) {
	var out []scan.Disk
	for _, dir := range dirs {
		fsys, err := disk.NewOS(dir)
		if err != nil {
			return nil, err
		}
		d := scan.Disk{FS: fsys}
		if id, err := disk.ReadIdentity(fsys); err == nil {
			d.ID = catalogue.DiskID(id.DiskID)
		}
		out = append(out, d)
	}
	return out, nil
}

func verifyDisks(ctx context.Context, c *call, dirs []string) (*scan.Report, []scan.Disk, error) {
	disks, err := scanDisks(dirs)
	if err != nil {
		return nil, nil, err
	}
	cat, _, err := c.catalogue(ctx)
	if err != nil {
		return nil, nil, err
	}
	rep, err := scan.Verify(ctx, cat, disks)
	return rep, disks, err
}

func cmdScanVerify(ctx context.Context, e *env, c *call) error {
	out := c.flags.String("report", "", "")
	dirs, err := c.parse(1, -1)
	if err != nil {
		return err
	}
	rep, _, err := verifyDisks(ctx, c, dirs)
	if err != nil {
		return err
	}
	for _, f := range rep.Findings {
		fmt.Fprintln(e.stdout, f)
	}
	if *out != "" {
		if err := writeFile(*out, func(w io.Writer) error { return rep.Encode(w) }); err != nil {
			return err
		}
	}
	damaged := len(rep.Damaged())
	fmt.Fprintf(e.stdout, "%d volume files examined, %d findings, %d of them damage\n", rep.Volumes, len(rep.Findings), damaged)
	if damaged > 0 {
		return errFindings
	}
	return nil
}

func cmdScanRebuild(ctx context.Context, e *env, c *call) error {
	apply := c.flags.Bool("apply", false, "")
	dirs, err := c.parse(1, -1)
	if err != nil {
		return err
	}
	rep, disks, err := verifyDisks(ctx, c, dirs)
	if err != nil {
		return err
	}
	done, err := scan.Rebuild(rep, disks, *apply)
	verb := "would rebuild"
	if *apply {
		verb = "rebuilt"
	}
	for _, r := range done {
		fmt.Fprintf(e.stdout, "%s: disk %s bucket %s volume %016x (idx %v, nidx %v)\n", verb, r.Disk, r.Bucket, r.Volume, r.Idx, r.Nidx)
	}
	if err != nil {
		return err
	}
	fmt.Fprintf(e.stdout, "%d volume replicas with stale indexes\n", len(done))
	return nil
}
