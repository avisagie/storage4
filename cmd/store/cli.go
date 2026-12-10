package main

import (
	"bufio"
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"storage4/admin"
	"storage4/catalogue"
	"storage4/catalogue/sqlcat"
	"storage4/clock"
	"storage4/db"
	"storage4/node"
)

// env is everything a command takes from the outside, so tests can run the
// commands in process.
type env struct {
	stdin          io.Reader
	stdout, stderr io.Writer
	getenv         func(string) string
	open           func(dsn string) (*sql.DB, db.Dialect, func() error, error)
	clock          clock.Clock
	rand           io.Reader
	version, host  string
}

// Exit codes.
const (
	exitOK     = 0
	exitFailed = 1
	exitUsage  = 2
)

type command struct {
	name  string // the words that select it, e.g. "admin disk add"
	args  string // for the usage text
	short string
	run   func(ctx context.Context, e *env, c *call) error
}

var commands = []command{
	{"version", "", "print the binary version", cmdVersion},
	{"node", "--name NAME --disk DIR... --token-file F --internal-token-file F [--listen ADDR] [--internal-listen ADDR] [--advertise HOST:PORT]", "run a storage node", cmdNode},
	{"db bootstrap-sql", "[--database NAME] [--role NAME]", "print the SQL a PostgreSQL superuser runs once", cmdBootstrapSQL},
	{"db init", "--cluster-name NAME [--cluster-id HEX]", "create the catalogue", cmdInit},
	{"db status", "", "schema version, pending migrations, live nodes", cmdStatus},
	{"db migrate", "[--dry-run]", "apply pending migrations", cmdMigrate},
	{"db verify", "", "check migrations and schema", cmdVerify},
	{"db new-incarnation", "[--yes]", "after a failover: make every node drop its leases (docs/failover.md)", cmdNewIncarnation},
	{"admin assign-node-id", "NODE-NAME", "give a node its ID", cmdAssignNodeID},
	{"admin disk add", "DIR", "make an empty directory a disk of the cluster", cmdDiskAdd},
	{"admin disk list", "", "disks the nodes have registered", cmdDiskList},
	{"admin disk set-state", "DISK-ID active|read-only|gone [--yes]", "change a disk's state", cmdDiskSetState},
	{"admin bucket delete", "BUCKET [--yes]", "delete a bucket", cmdBucketDelete},
	{"admin erase", "BUCKET NAME --node URL [--token-file F] [--yes]", "erase all versions of a name", cmdErase},
	{"admin pending-erasures", "", "disks that have not applied every erasure", cmdPendingErasures},
	{"admin export-lists", "FILE", "export the deletion and erasure lists", cmdExportLists},
	{"admin repair", "[--report FILE]... [--apply]", "plan repair of volumes short of replicas", cmdRepair},
	{"scan verify", "DIR... [--report FILE]", "check the volumes on local disks", cmdScanVerify},
	{"scan rebuild", "DIR... [--apply]", "rebuild damaged index files on local disks", cmdScanRebuild},
}

func (e *env) usage() {
	fmt.Fprintln(e.stderr, "usage: store COMMAND\n\ncommands:")
	for _, c := range commands {
		fmt.Fprintf(e.stderr, "  %s %s\n      %s\n", c.name, c.args, c.short)
	}
	fmt.Fprintln(e.stderr, "\nCommands that use the catalogue take --dsn, or the environment variable\nSTORAGE4_DSN (preferred: arguments are visible to other users of the host).")
}

// errUsage: the command line is wrong.
var errUsage = errors.New("wrong arguments")

// errFindings: the command worked and found something that needs attention.
var errFindings = errors.New("problems found")

func (e *env) run(ctx context.Context, argv []string) int {
	for _, cmd := range commands {
		words := strings.Fields(cmd.name)
		if len(argv) < len(words) || strings.Join(argv[:len(words)], " ") != cmd.name {
			continue
		}
		c := newCall(e, cmd, argv[len(words):])
		err := cmd.run(ctx, e, c)
		c.close()
		switch {
		case err == nil:
			return exitOK
		case errors.Is(err, errUsage):
			fmt.Fprintf(e.stderr, "store %s: %v\nusage: store %s %s\n", cmd.name, err, cmd.name, cmd.args)
			return exitUsage
		default:
			fmt.Fprintf(e.stderr, "store %s: %v\n", cmd.name, err)
			return exitFailed
		}
	}
	e.usage()
	return exitUsage
}

// call is one invocation of a command.
type call struct {
	e       *env
	flags   *flag.FlagSet
	argv    []string
	dsn     *string
	closers []func() error
}

func newCall(e *env, cmd command, argv []string) *call {
	fs := flag.NewFlagSet(cmd.name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	return &call{e: e, flags: fs, argv: argv, dsn: fs.String("dsn", "", "PostgreSQL connection string")}
}

// parse parses the flags, which may stand before, between or after the
// positional arguments ("--" ends them), and checks the number of the latter
// (max < 0: no limit).
func (c *call) parse(min, max int) ([]string, error) {
	var pos []string
	rest := c.argv
	for {
		if err := c.flags.Parse(rest); err != nil {
			return nil, fmt.Errorf("%w: %v", errUsage, err)
		}
		left := c.flags.Args()
		if len(left) == 0 {
			break
		}
		if n := len(rest) - len(left); n > 0 && rest[n-1] == "--" {
			pos = append(pos, left...)
			break
		}
		pos = append(pos, left[0])
		rest = left[1:]
	}
	if len(pos) < min || (max >= 0 && len(pos) > max) {
		return nil, errUsage
	}
	return pos, nil
}

func (c *call) close() {
	for _, f := range c.closers {
		_ = f()
	}
}

func (c *call) database() (*sql.DB, db.Dialect, error) {
	dsn := *c.dsn
	if dsn == "" {
		dsn = c.e.getenv("STORAGE4_DSN")
	}
	if dsn == "" {
		return nil, 0, fmt.Errorf("%w: no --dsn and STORAGE4_DSN is not set", errUsage)
	}
	sdb, d, closeDB, err := c.e.open(dsn)
	if err != nil {
		return nil, 0, fmt.Errorf("open database: %w", err)
	}
	c.closers = append(c.closers, closeDB)
	return sdb, d, nil
}

func (c *call) tool() (*db.Tool, error) {
	sdb, d, err := c.database()
	if err != nil {
		return nil, err
	}
	return &db.Tool{DB: sdb, Dialect: d, Clock: c.e.clock, Rand: c.e.rand, AppliedBy: c.e.version + "@" + c.e.host}, nil
}

// catalogue opens the catalogue and checks that this binary may use it.
func (c *call) catalogue(ctx context.Context) (catalogue.Catalogue, catalogue.Meta, error) {
	sdb, d, err := c.database()
	if err != nil {
		return nil, catalogue.Meta{}, err
	}
	cat := sqlcat.New(sdb, d, c.e.clock, catalogue.Options{})
	meta, err := cat.Meta(ctx)
	if err != nil {
		return nil, meta, fmt.Errorf("catalogue: %w", err)
	}
	if err := node.CheckCompat(meta); err != nil {
		return nil, meta, err
	}
	return cat, meta, nil
}

// confirmer asks on the terminal, or says yes if the operator passed --yes.
func (e *env) confirmer(yes bool) admin.Confirm {
	return func(question string) (bool, error) {
		if yes {
			return true, nil
		}
		fmt.Fprintf(e.stderr, "%s\nType yes to continue: ", question)
		line, err := bufio.NewReader(e.stdin).ReadString('\n')
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		return strings.TrimSpace(line) == "yes", nil
	}
}

// secretFile reads a token from a file; no path means no token.
func secretFile(path string) (string, error) {
	if path == "" {
		return "", nil
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read token: %w", err)
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("read token: %s is empty", path)
	}
	return s, nil
}

func cmdVersion(_ context.Context, e *env, c *call) error {
	if _, err := c.parse(0, 0); err != nil {
		return err
	}
	fmt.Fprintln(e.stdout, e.version)
	return nil
}
