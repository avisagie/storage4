package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"

	"storage4/db"
)

var sqlName = regexp.MustCompile(`^[a-z_][a-z0-9_]{0,62}$`)

func cmdBootstrapSQL(_ context.Context, e *env, c *call) error {
	database := c.flags.String("database", "storage4", "")
	role := c.flags.String("role", "storage4", "")
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	if !sqlName.MatchString(*database) || !sqlName.MatchString(*role) {
		return fmt.Errorf("%w: names are lower-case letters, digits and _", errUsage)
	}
	fmt.Fprintf(e.stdout, `-- Run once as a PostgreSQL superuser, e.g. with psql.
CREATE ROLE %[2]s LOGIN;
-- Set its password in psql with: \password %[2]s
CREATE DATABASE %[1]s OWNER %[2]s;
-- Production also needs synchronous replication (docs/design-notes.md §8).
-- Then: store db init --cluster-name NAME
`, *database, *role)
	return nil
}

func cmdInit(ctx context.Context, e *env, c *call) error {
	name := c.flags.String("cluster-name", "", "")
	id := c.flags.String("cluster-id", "", "")
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	o := db.InitOptions{ClusterName: *name}
	if *name == "" {
		return fmt.Errorf("%w: --cluster-name is required", errUsage)
	}
	if *id != "" {
		b, err := hex.DecodeString(*id)
		if err != nil || len(b) != 16 {
			return fmt.Errorf("%w: --cluster-id is 32 hex digits", errUsage)
		}
		o.ClusterID = (*[16]byte)(b)
	}
	t, err := c.tool()
	if err != nil {
		return err
	}
	res, err := t.Init(ctx, o)
	if err != nil {
		return err
	}
	what := "already initialised"
	if res.Created {
		what = "initialised"
	}
	fmt.Fprintf(e.stdout, "%s: cluster %q, id %x, schema %d\n", what, res.Meta.ClusterName, res.Meta.ClusterID, res.Meta.SchemaVersion)
	return nil
}

func printNodes(e *env, title string, nodes []db.LiveNode) {
	if len(nodes) == 0 {
		return
	}
	fmt.Fprintln(e.stdout, title)
	for _, n := range nodes {
		fmt.Fprintf(e.stdout, "  node %d %s version %s compat %d\n", n.ID, n.Name, n.Version, n.Compat)
	}
}

func cmdStatus(ctx context.Context, e *env, c *call) error {
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	t, err := c.tool()
	if err != nil {
		return err
	}
	st, err := t.Status(ctx)
	if err != nil {
		return err
	}
	if !st.Initialised {
		fmt.Fprintln(e.stdout, "not initialised")
		return nil
	}
	fmt.Fprintf(e.stdout, "cluster %q, id %x\nschema %d, min compat %d, incarnation %d\n",
		st.Meta.ClusterName, st.Meta.ClusterID, st.Meta.SchemaVersion, st.Meta.MinCompat, st.Meta.Incarnation)
	for _, m := range st.Pending {
		fmt.Fprintf(e.stdout, "pending migration %d %s (%s)\n", m.Version, m.Name, m.Kind)
	}
	printNodes(e, "live nodes:", st.LiveNodes)
	printNodes(e, "blocking the next contract migration:", st.Blockers)
	return nil
}

func cmdMigrate(ctx context.Context, e *env, c *call) error {
	dry := c.flags.Bool("dry-run", false, "")
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	t, err := c.tool()
	if err != nil {
		return err
	}
	res, err := t.Migrate(ctx, *dry)
	if err != nil {
		return err
	}
	verb := "applied"
	if res.DryRun {
		verb = "would apply"
	}
	for _, m := range res.Applied {
		fmt.Fprintf(e.stdout, "%s %d %s (%s)\n", verb, m.Version, m.Name, m.Kind)
	}
	if res.Blocked != nil {
		printNodes(e, fmt.Sprintf("migration %d %s waits for these nodes:", res.Blocked.Version, res.Blocked.Name), res.Blockers)
		return nil
	}
	if len(res.Applied) == 0 {
		fmt.Fprintln(e.stdout, "nothing to apply")
	}
	return nil
}

func cmdNewIncarnation(ctx context.Context, e *env, c *call) error {
	yes := c.flags.Bool("yes", false, "")
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	t, err := c.tool()
	if err != nil {
		return err
	}
	ok, err := e.confirmer(*yes)("This is a step of the failover runbook (docs/failover.md).\n" +
		"Every node drops its shard leases and seals its open volumes.\n" +
		"Check first that the old primary is stopped and cannot come back.")
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("not confirmed")
	}
	before, after, err := t.NewIncarnation(ctx)
	if err != nil {
		return err
	}
	fmt.Fprintf(e.stdout, "incarnation %d -> %d\n", before, after)
	return nil
}

func cmdVerify(ctx context.Context, e *env, c *call) error {
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	t, err := c.tool()
	if err != nil {
		return err
	}
	problems, err := t.Verify(ctx)
	if err != nil {
		return err
	}
	if len(problems) > 0 {
		for _, p := range problems {
			fmt.Fprintln(e.stdout, p)
		}
		return errFindings
	}
	fmt.Fprintln(e.stdout, "ok")
	return nil
}
