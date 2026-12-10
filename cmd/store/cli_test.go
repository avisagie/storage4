package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"storage4/admin"
	"storage4/catalogue"
	"storage4/catalogue/sqlcat"
	"storage4/db"
	"storage4/db/dbtest"
	"storage4/disk"
	"storage4/node"
)

type cli struct {
	t   *testing.T
	sdb *sql.DB
}

// run runs one command against the test database with the given answer on
// stdin and returns the exit code and everything printed.
func (c cli) run(answer string, argv ...string) (int, string) {
	c.t.Helper()
	var out bytes.Buffer
	e := &env{
		stdin: strings.NewReader(answer), stdout: &out, stderr: &out,
		getenv: func(string) string { return "test" },
		open: func(string) (*sql.DB, db.Dialect, func() error, error) {
			return c.sdb, db.SQLite, func() error { return nil }, nil
		},
		clock: realClock{}, rand: rand.Reader, version: "1.2.3", host: "testhost",
	}
	code := e.run(context.Background(), argv)
	return code, out.String()
}

func (c cli) expect(code int, contains string, argv ...string) string {
	c.t.Helper()
	got, out := c.run("", argv...)
	if got != code || !strings.Contains(out, contains) {
		c.t.Fatalf("store %s: exit %d, want %d with %q; output:\n%s", strings.Join(argv, " "), got, code, contains, out)
	}
	return out
}

func (c cli) ok(contains string, argv ...string) string {
	c.t.Helper()
	return c.expect(exitOK, contains, argv...)
}

var diskID = regexp.MustCompile(`disk ([0-9a-f]{32})`)

// TestOperatorCommands walks the commands through the life of a one-node
// cluster, with the node run in process.
func TestOperatorCommands(t *testing.T) {
	c := cli{t, dbtest.OpenSQLite(t)}

	c.ok("CREATE DATABASE storage4 OWNER storage4", "db", "bootstrap-sql")
	c.ok("not initialised", "db", "status")
	c.expect(exitFailed, "not initialised", "admin", "assign-node-id", "n1")
	c.ok("initialised: cluster \"test\"", "db", "init", "--cluster-name", "test")
	c.ok("already initialised", "db", "init", "--cluster-name", "test")
	c.expect(exitFailed, "cluster", "db", "init", "--cluster-name", "other")
	c.ok("schema 1", "db", "status")
	c.ok("nothing to apply", "db", "migrate")
	c.ok("ok", "db", "verify")
	c.ok(`node "n1" has id 1`, "admin", "assign-node-id", "n1")

	var dirs, ids []string
	var disks []disk.FS
	for range 3 {
		dir := t.TempDir()
		dirs = append(dirs, dir)
		ids = append(ids, diskID.FindStringSubmatch(c.ok("added", "admin", "disk", "add", dir))[1])
		c.ok("already a disk", "admin", "disk", "add", dir)
		fsys, err := disk.NewOS(dir)
		if err != nil {
			t.Fatal(err)
		}
		disks = append(disks, fsys)
	}

	cat := sqlcat.New(c.sdb, db.SQLite, realClock{}, catalogue.Options{})
	n, err := node.Start(context.Background(), node.Config{NodeName: "n1", Token: "secret", MinReplicaNodes: 1},
		node.Deps{Clock: realClock{}, Rand: rand.Reader, Disks: disks, Catalogue: cat})
	if err != nil {
		t.Fatal(err)
	}
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			if err := n.Stop(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
	}
	defer stop()
	srv := httptest.NewServer(n.Handler())
	defer srv.Close()
	for _, name := range []string{"keep", "forget"} {
		req, err := http.NewRequest(http.MethodPut, srv.URL+"/b/photos/"+name, strings.NewReader("content of "+name))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer secret")
		resp, err := srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusCreated {
			t.Fatalf("put %s: %s", name, resp.Status)
		}
	}
	c.ok(ids[0], "admin", "disk", "list")

	token := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(token, []byte("secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Without "yes" nothing is erased.
	if code, out := c.run("no\n", "admin", "erase", "photos", "forget", "--node", srv.URL, "--token-file", token); code != exitFailed || !strings.Contains(out, "not confirmed") {
		t.Fatalf("erase without yes: %d %s", code, out)
	}
	c.ok("every disk has applied", "admin", "pending-erasures")
	if code, out := c.run("yes\n", "admin", "erase", "photos", "forget", "--node", srv.URL, "--token-file", token); code != exitOK {
		t.Fatalf("erase: %d %s", code, out)
	}

	stop() // seals the volumes, so there are indexes to check
	c.ok("0 of them damage", "scan", "verify", dirs[0], dirs[1], dirs[2])
	removed := ""
	err = filepath.WalkDir(dirs[0], func(path string, _ fs.DirEntry, err error) error {
		if err == nil && removed == "" && strings.HasSuffix(path, ".idx") {
			removed = path
			return os.Remove(path)
		}
		return err
	})
	if err != nil || removed == "" {
		t.Fatalf("no .idx removed: %v", err)
	}
	report := filepath.Join(t.TempDir(), "report.json")
	c.ok("idx-stale", "scan", "verify", "--report", report, dirs[0])
	c.ok("would rebuild", "scan", "rebuild", dirs[0])
	if _, err := os.Stat(removed); !os.IsNotExist(err) {
		t.Fatalf("a dry run wrote the index: %v", err)
	}
	c.ok("rebuilt", "scan", "rebuild", dirs[0], "--apply")
	if _, err := os.Stat(removed); err != nil {
		t.Fatal(err)
	}
	c.expect(exitFailed, "bad-disk", "scan", "verify", t.TempDir())
	c.ok("nothing to repair", "admin", "repair", "--report", report)

	lists := filepath.Join(t.TempDir(), "lists.jsonl")
	c.ok("0 buckets", "admin", "export-lists", lists)
	c.ok("is read-only", "admin", "disk", "set-state", ids[0], "read-only")
	c.expect(exitFailed, "not confirmed", "admin", "disk", "set-state", ids[0], "gone")
	c.ok("is gone", "admin", "disk", "set-state", ids[0], "gone", "--yes")
	c.ok("mark lost", "admin", "repair")
	c.ok("is deleted", "admin", "bucket", "delete", "photos", "--yes")
	c.ok("1 buckets", "admin", "export-lists", lists)
	f, err := os.Open(lists)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if l, err := admin.ReadLists(f); err != nil || len(l.Buckets) != 1 {
		t.Fatalf("exported lists: %+v, %v", l, err)
	}
}

func TestUsage(t *testing.T) {
	c := cli{t, dbtest.OpenSQLite(t)}
	c.expect(exitUsage, "usage: store COMMAND")
	c.expect(exitUsage, "usage: store COMMAND", "admin", "nonsense")
	c.expect(exitUsage, "usage: store db init", "db", "init")
	c.expect(exitUsage, "usage: store admin disk add", "admin", "disk", "add")
	c.expect(exitUsage, "--node is required", "admin", "erase", "b", "n")
	c.expect(exitUsage, "usage: store db status", "db", "status", "--bogus")
	c.ok("1.2.3", "version")
}

func TestParseFlagsAnywhere(t *testing.T) {
	c := newCall(&env{}, command{name: "x"}, []string{"a", "--yes", "b", "--", "--c", "-d"})
	yes := c.flags.Bool("yes", false, "")
	got, err := c.parse(0, -1)
	if err != nil || !*yes || strings.Join(got, " ") != "a b --c -d" {
		t.Fatalf("got %q yes=%v err=%v", got, *yes, err)
	}
}

func TestNewIncarnationAsksFirst(t *testing.T) {
	c := cli{t, dbtest.OpenSQLite(t)}
	c.ok("initialised", "db", "init", "--cluster-name", "x")
	before := c.ok("incarnation", "db", "status")
	c.expect(exitFailed, "not confirmed", "db", "new-incarnation")
	if after := c.ok("incarnation", "db", "status"); after != before {
		t.Fatalf("changed without a yes:\n%s%s", before, after)
	}
	c.ok("->", "db", "new-incarnation", "--yes")
	if after := c.ok("incarnation", "db", "status"); after == before {
		t.Fatalf("unchanged:\n%s", after)
	}
}
