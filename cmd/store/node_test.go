package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"storage4/db"
	"storage4/db/dbtest"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type runningNode struct {
	public, internal string
	log              *syncBuffer
	stop             func()
}

var startedLine = regexp.MustCompile(`msg="node started" .*listen=(\S+) internal=(\S+)`)

func startNode(t *testing.T, sdb *sql.DB, name, dir, token, internalToken string) *runningNode {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	out := &syncBuffer{}
	e := &env{
		stdin: strings.NewReader(""), stdout: out, stderr: out,
		getenv: func(string) string { return "test" },
		open: func(string) (*sql.DB, db.Dialect, func() error, error) {
			return sdb, db.SQLite, func() error { return nil }, nil
		},
		clock: realClock{}, rand: rand.Reader, version: "test", host: "localhost",
	}
	done := make(chan int, 1)
	go func() {
		done <- e.run(ctx, []string{"node", "--name", name, "--disk", dir, "--listen", "127.0.0.1:0",
			"--internal-listen", "127.0.0.1:0", "--token-file", token, "--internal-token-file", internalToken,
			"--min-replica-nodes", "3"})
	}()
	n := &runningNode{log: out}
	var once sync.Once
	n.stop = func() {
		once.Do(func() {
			cancel()
			select {
			case code := <-done:
				if code != exitOK {
					t.Errorf("node %s exited with %d:\n%s", name, code, out)
				}
			case <-time.After(time.Minute):
				t.Errorf("node %s did not stop:\n%s", name, out)
			}
		})
	}
	t.Cleanup(n.stop)
	for range 1000 {
		if m := startedLine.FindStringSubmatch(out.String()); m != nil {
			n.public, n.internal = "http://"+m[1], "http://"+m[2]
			return n
		}
		select {
		case code := <-done:
			t.Fatalf("node %s exited with %d:\n%s", name, code, out)
		case <-time.After(10 * time.Millisecond):
		}
	}
	t.Fatalf("node %s did not start:\n%s", name, out)
	return nil
}

func request(t *testing.T, method, url, token, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, string(b)
}

// TestThreeNodes runs three `store node` commands that talk to each other
// over real sockets, with one disk each, so every write needs all three.
func TestThreeNodes(t *testing.T) {
	c := cli{t, dbtest.OpenSQLite(t)}
	c.ok("initialised", "db", "init", "--cluster-name", "three")
	secrets := t.TempDir()
	token, internal := filepath.Join(secrets, "token"), filepath.Join(secrets, "internal")
	for path, v := range map[string]string{token: "client-secret", internal: "peer-secret"} {
		if err := os.WriteFile(path, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var nodes []*runningNode
	for _, name := range []string{"n1", "n2", "n3"} {
		dir := t.TempDir()
		c.ok("added", "admin", "disk", "add", dir)
		nodes = append(nodes, startNode(t, c.sdb, name, dir, token, internal))
	}
	disks := c.ok("node 3", "admin", "disk", "list")
	if strings.Contains(disks, "of 0 bytes") {
		t.Fatalf("a disk reports no capacity:\n%s", disks)
	}

	// Several names, so that several shards and owners take part.
	names := []string{"a", "b", "c", "d", "e", "f"}
	for _, name := range names {
		code, body := request(t, http.MethodPut, nodes[0].public+"/b/docs/"+name, "client-secret", "content "+name)
		if code != http.StatusCreated {
			t.Fatalf("put %s: %d %s\n%s", name, code, body, nodes[0].log)
		}
	}
	for _, name := range names {
		code, body := request(t, http.MethodGet, nodes[2].public+"/b/docs/"+name, "client-secret", "")
		if code != http.StatusOK || body != "content "+name {
			t.Fatalf("get %s: %d %q\n%s", name, code, body, nodes[2].log)
		}
	}

	if code, _ := request(t, http.MethodGet, nodes[0].internal+"/status", "client-secret", ""); code != http.StatusUnauthorized {
		t.Fatalf("status with the client token: %d", code)
	}
	if code, body := request(t, http.MethodGet, nodes[0].internal+"/status", "peer-secret", ""); code != http.StatusOK || !strings.Contains(body, "puts_stored") {
		t.Fatalf("status: %d %s", code, body)
	}

	// A clean stop hands the shards over: the others serve everything.
	nodes[0].stop()
	for _, name := range names {
		code, body := request(t, http.MethodGet, nodes[1].public+"/b/docs/"+name, "client-secret", "")
		if code != http.StatusOK || body != "content "+name {
			t.Fatalf("get %s after a node stopped: %d %q\n%s", name, code, body, nodes[1].log)
		}
	}
}

func TestNodeRefusesToStart(t *testing.T) {
	c := cli{t, dbtest.OpenSQLite(t)}
	dir := t.TempDir()
	c.expect(exitUsage, "--token-file", "node", "--name", "n1", "--disk", dir)
	c.expect(exitFailed, "not initialised", "node", "--name", "n1", "--disk", dir, "--insecure-no-auth")
	c.ok("initialised", "db", "init", "--cluster-name", "x")
	// A directory that was never added is not used.
	c.expect(exitFailed, "disks do not belong", "node", "--name", "n1", "--disk", dir, "--insecure-no-auth",
		"--listen", "127.0.0.1:0", "--internal-listen", "127.0.0.1:0")
}
