//go:build e2e

// The L4 drills: real `store` processes against throwaway PostgreSQL clusters
// that the test creates itself in its temporary directories. Run with
// `make e2e`. Needs initdb, pg_ctl, pg_basebackup and psql on PATH, and (for
// the full-disk drill) unprivileged user namespaces.

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	clientToken = "client-secret"
	peerToken   = "peer-secret"
)

func shell(t *testing.T, name string, args ...string) string {
	t.Helper()
	out, err := exec.Command(name, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
	return string(out)
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// pgServer is one throwaway PostgreSQL server (trust auth, localhost only).
type pgServer struct {
	t    *testing.T
	name string
	dir  string
	port int
}

func (p *pgServer) start() {
	p.t.Helper()
	shell(p.t, "pg_ctl", "-D", p.dir, "-l", p.dir+".log", "-w", "-o",
		fmt.Sprintf("-c listen_addresses=127.0.0.1 -c port=%d -c unix_socket_directories='' -c fsync=off", p.port), "start")
	p.t.Cleanup(func() { _ = exec.Command("pg_ctl", "-D", p.dir, "-m", "immediate", "stop").Run() })
}

func (p *pgServer) stop() {
	p.t.Helper()
	shell(p.t, "pg_ctl", "-D", p.dir, "-m", "immediate", "-w", "stop")
}

func (p *pgServer) sql(q string) string {
	p.t.Helper()
	return strings.TrimSpace(shell(p.t, "psql", "-X", "-h", "127.0.0.1", "-p", strconv.Itoa(p.port), "-U", "postgres", "-d", "postgres", "-Atc", q))
}

func (p *pgServer) conf(lines ...string) {
	p.t.Helper()
	f, err := os.OpenFile(filepath.Join(p.dir, "postgresql.auto.conf"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		p.t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(strings.Join(lines, "\n") + "\n"); err != nil {
		p.t.Fatal(err)
	}
}

func newPrimary(t *testing.T, name string) *pgServer {
	t.Helper()
	p := &pgServer{t: t, name: name, dir: filepath.Join(t.TempDir(), name), port: freePort(t)}
	shell(t, "initdb", "-D", p.dir, "--auth=trust", "--encoding=UTF8", "--locale=C", "--username=postgres")
	return p
}

// follow is the primary_conninfo of a standby named name following p.
func (p *pgServer) follow(name string) string {
	return fmt.Sprintf("primary_conninfo = 'host=127.0.0.1 port=%d user=postgres application_name=%s'", p.port, name)
}

func newStandby(t *testing.T, name string, of *pgServer) *pgServer {
	t.Helper()
	p := &pgServer{t: t, name: name, dir: filepath.Join(t.TempDir(), name), port: freePort(t)}
	shell(t, "pg_basebackup", "-D", p.dir, "-R", "-h", "127.0.0.1", "-p", strconv.Itoa(of.port), "-U", "postgres")
	p.conf(of.follow(name))
	return p
}

func eventually(t *testing.T, within time.Duration, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for !ok() {
		if time.Now().After(deadline) {
			t.Fatalf("not within %v: %s", within, what)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// drill is a cluster of `store node` processes and the data it acknowledged.
type drill struct {
	t       *testing.T
	bin     string
	dsn     string
	secrets string
	nodes   []*proc
	acked   map[string]string // name -> content
}

type proc struct {
	name, dir        string
	tmpfs            string // size of the tmpfs mounted on dir, "" for none
	public, internal string
	cmd              *exec.Cmd
	log              *syncBuffer
	exited           chan error
}

func newDrill(t *testing.T, dsn string) *drill {
	t.Helper()
	d := &drill{t: t, dsn: dsn, secrets: t.TempDir(), acked: map[string]string{}}
	d.bin = filepath.Join(t.TempDir(), "store")
	shell(t, "go", "build", "-o", d.bin, ".")
	for name, v := range map[string]string{"token": clientToken, "internal": peerToken} {
		if err := os.WriteFile(filepath.Join(d.secrets, name), []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	d.store("db", "init", "--cluster-name", "drill")
	return d
}

// run runs a `store` command against the catalogue.
func (d *drill) run(args ...string) (string, int) {
	d.t.Helper()
	cmd := exec.Command(d.bin, args...)
	cmd.Env = append(os.Environ(), "STORAGE4_DSN="+d.dsn)
	out, err := cmd.CombinedOutput()
	if cmd.ProcessState == nil {
		d.t.Fatalf("store %s: %v", strings.Join(args, " "), err)
	}
	return string(out), cmd.ProcessState.ExitCode()
}

func (d *drill) store(args ...string) string {
	d.t.Helper()
	out, code := d.run(args...)
	if code != 0 {
		d.t.Fatalf("store %s: exit %d\n%s", strings.Join(args, " "), code, out)
	}
	return out
}

// add makes a node with one disk and starts it. With tmpfs != "" the disk is
// a file system of that size, which only the node's mount namespace sees.
func (d *drill) add(name, tmpfs string) *proc {
	d.t.Helper()
	p := &proc{name: name, dir: d.t.TempDir(), tmpfs: tmpfs}
	if tmpfs == "" {
		d.store("admin", "disk", "add", p.dir)
	}
	d.nodes = append(d.nodes, p)
	d.start(p)
	return p
}

func (d *drill) start(p *proc) {
	d.t.Helper()
	args := []string{"node", "--name", p.name, "--disk", p.dir, "--listen", "127.0.0.1:0", "--internal-listen", "127.0.0.1:0",
		"--token-file", filepath.Join(d.secrets, "token"), "--internal-token-file", filepath.Join(d.secrets, "internal")}
	cmd := exec.Command(d.bin, args...)
	if p.tmpfs != "" {
		script := `set -e; bin=$1; dir=$2; size=$3; shift 3
mount -t tmpfs -o size="$size" tmpfs "$dir"
"$bin" admin disk add "$dir" >&2
exec "$bin" "$@"`
		cmd = exec.Command("unshare", append([]string{"-Urm", "sh", "-c", script, "sh", d.bin, p.dir, p.tmpfs}, args...)...)
	}
	cmd.Env = append(os.Environ(), "STORAGE4_DSN="+d.dsn)
	p.log, p.exited, p.cmd = &syncBuffer{}, make(chan error, 1), cmd
	cmd.Stdout, cmd.Stderr = p.log, p.log
	if err := cmd.Start(); err != nil {
		d.t.Fatal(err)
	}
	exited := p.exited
	go func() { exited <- cmd.Wait() }()
	d.t.Cleanup(func() {
		_ = cmd.Process.Kill()
		if d.t.Failed() {
			d.t.Logf("last log of %s:\n%s", p.name, tail(p.log.String(), 30))
		}
	})
	eventually(d.t, 30*time.Second, p.name+" starts", func() bool {
		select {
		case err := <-p.exited:
			d.t.Fatalf("node %s exited: %v\n%s", p.name, err, p.log)
		default:
		}
		m := startedLine.FindStringSubmatch(p.log.String())
		if m != nil {
			p.public, p.internal = "http://"+m[1], "http://"+m[2]
		}
		return m != nil
	})
}

func tail(s string, n int) string {
	lines := strings.Split(strings.TrimRight(s, "\n"), "\n")
	return strings.Join(lines[max(0, len(lines)-n):], "\n")
}

// kill is `kill -9`.
func (d *drill) kill(p *proc) {
	d.t.Helper()
	if err := p.cmd.Process.Kill(); err != nil {
		d.t.Fatal(err)
	}
	<-p.exited
	p.cmd = nil
}

// stop is a clean stop: SIGTERM, exit code 0.
func (d *drill) stop(p *proc) {
	d.t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		d.t.Fatal(err)
	}
	select {
	case err := <-p.exited:
		if err != nil {
			d.t.Fatalf("node %s: %v\n%s", p.name, err, p.log)
		}
	case <-time.After(time.Minute):
		d.t.Fatalf("node %s did not stop\n%s", p.name, p.log)
	}
	p.cmd = nil
}

func (d *drill) running() []*proc {
	var out []*proc
	for _, p := range d.nodes {
		if p.cmd != nil {
			out = append(out, p)
		}
	}
	return out
}

// do is one request; a node that does not answer gives code 0.
func (d *drill) do(method, url, token string, body []byte) (int, []byte) {
	d.t.Helper()
	req, err := http.NewRequest(method, url, bytes.NewReader(body))
	if err != nil {
		d.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	client := http.Client{Timeout: time.Minute}
	resp, err := client.Do(req)
	if err != nil {
		return 0, []byte(err.Error())
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, []byte(err.Error())
	}
	return resp.StatusCode, b
}

// put stores a new name through some running node, retrying what a client
// would retry (503 and a node that does not answer), for at most `within`.
func (d *drill) put(name string, size int, within time.Duration) {
	d.t.Helper()
	var seed [32]byte
	copy(seed[:], name)
	b := make([]byte, size)
	_, _ = mrand.NewChaCha8(seed).Read(b)
	var code int
	var answer []byte
	i := len(d.acked)
	began := time.Now()
	for {
		live := d.running()
		i++
		code, answer = d.do(http.MethodPut, live[i%len(live)].public+"/b/drill/"+name, clientToken, b)
		if code != 0 && code != http.StatusCreated && code != http.StatusOK && code != http.StatusServiceUnavailable {
			d.t.Fatalf("put %s: %d %s", name, code, answer)
		}
		if code == http.StatusCreated || code == http.StatusOK {
			break
		}
		if time.Since(began) > within {
			d.t.Fatalf("put %s not acknowledged within %v; last answer %d %s", name, within, code, answer)
		}
		d.t.Logf("put %s after %v: %d %s", name, time.Since(began).Round(time.Millisecond), code, bytes.TrimSpace(answer))
		time.Sleep(200 * time.Millisecond)
	}
	d.acked[name] = string(b)
}

func (d *drill) puts(prefix string, n, size int, within time.Duration) {
	d.t.Helper()
	for i := range n {
		d.put(fmt.Sprintf("%s/%d", prefix, i), size, within)
	}
}

// readAll checks that every acknowledged write is read back, through every
// running node, within `within` in all.
func (d *drill) readAll(within time.Duration) {
	d.t.Helper()
	deadline := time.Now().Add(within)
	for _, p := range d.running() {
		for name, want := range d.acked {
			for {
				code, b := d.do(http.MethodGet, p.public+"/b/drill/"+name, clientToken, nil)
				if code == http.StatusOK {
					if string(b) != want {
						d.t.Fatalf("get %s through %s: wrong content", name, p.name)
					}
					break
				}
				if code == http.StatusNotFound || time.Now().After(deadline) {
					d.t.Fatalf("get %s through %s: %d %s\n%s", name, p.name, code, b, tail(p.log.String(), 20))
				}
				time.Sleep(200 * time.Millisecond)
			}
		}
	}
}

type nodeStatus struct {
	Alarms []alarm `json:"alarms"`
}

func (d *drill) alarmsOf(p *proc) map[string]string {
	d.t.Helper()
	code, b := d.do(http.MethodGet, p.internal+"/status", peerToken, nil)
	var s nodeStatus
	if code != http.StatusOK || json.Unmarshal(b, &s) != nil {
		d.t.Fatalf("status of %s: %d %s", p.name, code, b)
	}
	out := map[string]string{}
	for _, a := range s.Alarms {
		out[string(a.ID)] = a.Detail
	}
	return out
}

// singlePG starts one PostgreSQL server and returns its DSN.
func singlePG(t *testing.T) string {
	t.Helper()
	p := newPrimary(t, "pg")
	p.start()
	return fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", p.port)
}

// Four nodes, so that writes can continue with one down.
func fourNodes(t *testing.T) *drill {
	t.Helper()
	d := newDrill(t, singlePG(t))
	for _, name := range []string{"n1", "n2", "n3", "n4"} {
		d.add(name, "")
	}
	return d
}

func TestE2EKillAndHandover(t *testing.T) {
	d := fourNodes(t)
	d.puts("before", 40, 20_000, 30*time.Second)

	// A clean stop hands the shards over: no write waits for a lease to expire.
	d.stop(d.nodes[1])
	d.puts("stopped", 40, 20_000, 5*time.Second)
	d.readAll(time.Minute)
	d.start(d.nodes[1])
	d.readAll(time.Minute)

	// kill -9: writes continue on the other three once the leases expire.
	// (After the clean stop, not before: peers avoid the disks of a node that
	// was away for 10 minutes, mvp-plan.md "Open issues".)
	d.kill(d.nodes[0])
	d.puts("killed", 40, 20_000, time.Minute)
	d.readAll(time.Minute)

	d.start(d.nodes[0])
	t.Log(d.store("admin", "repair", "--apply"))
	eventually(t, 2*time.Minute, "repair has nothing left to do", func() bool {
		out, code := d.run("admin", "repair", "--apply")
		return code == 0 && strings.Contains(out, "nothing to repair")
	})
	d.readAll(time.Minute)
}

func TestE2EScanRebuild(t *testing.T) {
	d := fourNodes(t)
	d.puts("a", 60, 20_000, 30*time.Second)
	// A clean stop seals the volumes the node owns, which writes the indexes of
	// every replica it reaches. Two nodes in turn, not all four: a node whose
	// replica hosts have all restarted cannot seal at stop (mvp-plan.md "Open
	// issues").
	for _, n := range d.nodes[1:3] {
		d.stop(n)
		d.start(n)
	}
	p := d.nodes[0]
	d.stop(p)
	indexes, err := filepath.Glob(filepath.Join(p.dir, "*", "*idx"))
	if err != nil || len(indexes) == 0 {
		t.Fatalf("no index files: %v", err)
	}
	for i, path := range indexes {
		if i%2 == 0 {
			err = os.Remove(path)
		} else {
			err = os.WriteFile(path, []byte("garbage"), 0o600)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	out, _ := d.run("scan", "rebuild", p.dir)
	t.Log(out)
	d.store("scan", "rebuild", p.dir, "--apply")
	t.Log(d.store("scan", "verify", p.dir))
	d.start(p)
	d.readAll(time.Minute)
}

func TestE2EDiskFull(t *testing.T) {
	if out, err := exec.Command("unshare", "-Urm", "mount", "-t", "tmpfs", "tmpfs", t.TempDir()).CombinedOutput(); err != nil {
		t.Skipf("no unprivileged mount namespaces here: %v: %s", err, out)
	}
	d := newDrill(t, singlePG(t))
	for _, name := range []string{"n1", "n2", "n3"} {
		d.add(name, "")
	}
	small := d.add("small", "8m")
	// Far more than the small disk takes. Every write must still succeed:
	// the volume on the full disk is sealed and the next goes elsewhere.
	d.puts("fill", 200, 200_000, time.Minute)
	// The disk is only visible inside the node's mount namespace.
	vols, err := filepath.Glob(fmt.Sprintf("/proc/%d/root%s/drill/*.vol", small.cmd.Process.Pid, small.dir))
	if err != nil {
		t.Fatal(err)
	}
	var used int64
	for _, v := range vols {
		fi, err := os.Stat(v)
		if err != nil {
			t.Fatal(err)
		}
		used += fi.Size()
	}
	if used < 6<<20 {
		t.Fatalf("the 8 MiB disk was not filled: %d bytes in %d volumes", used, len(vols))
	}
	t.Logf("small disk: %d bytes in %d volumes", used, len(vols))
	d.readAll(time.Minute)
	t.Log(d.store("admin", "disk", "list"))
	t.Log("alarms of the node with the small disk:", d.alarmsOf(small))
}

func TestE2EPostgresFailover(t *testing.T) {
	// "Before you need it": a primary and two standbys, synchronous.
	pg1 := newPrimary(t, "pg1")
	const sync = "synchronous_standby_names = 'ANY 1 (pg1, pg2, pg3)'"
	pg1.start()
	pg2, pg3 := newStandby(t, "pg2", pg1), newStandby(t, "pg3", pg1)
	// The standbys copied the primary's configuration before this line.
	for _, p := range []*pgServer{pg2, pg3} {
		p.conf(sync)
		p.start()
	}
	pg1.conf(sync)
	pg1.sql("SELECT pg_reload_conf()")
	quorum := func(p *pgServer, n int) {
		t.Helper()
		eventually(t, 30*time.Second, fmt.Sprintf("%d synchronous standbys on %s", n, p.name), func() bool {
			return p.sql("SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming' AND sync_state = 'quorum'") == strconv.Itoa(n)
		})
	}
	quorum(pg1, 2)

	d := newDrill(t, fmt.Sprintf("postgres://postgres@127.0.0.1:%d,127.0.0.1:%d,127.0.0.1:%d/postgres?sslmode=disable&target_session_attrs=read-write&connect_timeout=5",
		pg1.port, pg2.port, pg3.port))
	for _, name := range []string{"n1", "n2", "n3"} {
		d.add(name, "")
	}
	d.puts("before", 30, 20_000, 30*time.Second)

	// Step 1: the old primary is gone.
	pg1.stop()
	d.readAll(time.Minute) // reads continue from the nodes' caches
	eventually(t, time.Minute, "nodes report the catalogue unavailable", func() bool {
		_, raised := d.alarmsOf(d.nodes[0])["catalogue-unavailable"]
		return raised
	})
	if code, b := d.do(http.MethodPut, d.nodes[0].public+"/b/unknown-bucket/x", clientToken, []byte("x")); code != http.StatusServiceUnavailable {
		t.Fatalf("put with no primary: %d %s", code, b)
	}

	// Step 2: the standby with the higher receive position.
	best, other := pg2, pg3
	if pg2.sql("SELECT pg_wal_lsn_diff(pg_last_wal_receive_lsn(), '"+pg3.sql("SELECT pg_last_wal_receive_lsn()")+"') < 0") == "t" {
		best, other = pg3, pg2
	}
	// Step 3.
	best.sql("SELECT pg_promote()")
	// Step 4.
	other.conf(best.follow(other.name))
	other.stop()
	other.start()
	quorum(best, 1)
	// Step 5.
	t.Log(d.store("db", "new-incarnation", "--yes"))
	// Step 6.
	eventually(t, time.Minute, "every node sees the new incarnation", func() bool {
		for _, p := range d.nodes {
			a := d.alarmsOf(p)
			if _, down := a["catalogue-unavailable"]; down || a["shard-lease-lost"] != "catalogue incarnation changed" {
				t.Log(p.name, a)
				return false
			}
		}
		return true
	})
	status := d.store("db", "status")
	t.Log(status)
	for _, p := range d.nodes {
		if !strings.Contains(status, " "+p.name+" ") {
			t.Fatalf("%s is not live:\n%s", p.name, status)
		}
	}
	d.store("db", "verify")
	d.puts("after", 30, 20_000, time.Minute)
	d.readAll(time.Minute)
	t.Log(d.store("admin", "repair"))
	for _, p := range d.nodes {
		if p.cmd == nil || len(p.exited) != 0 {
			t.Fatalf("%s did not survive the failover", p.name)
		}
	}
}
