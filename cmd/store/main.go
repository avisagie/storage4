// Command store is the storage node binary. Wiring only.
package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"storage4/db"
)

// version is set by `make build` (scripts/version.sh).
var version = "dev"

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }

func openPostgres(dsn string) (*sql.DB, db.Dialect, func() error, error) {
	sdb, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, db.Postgres, nil, err
	}
	return sdb, db.Postgres, sdb.Close, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	host, err := os.Hostname()
	if err != nil {
		host = "unknown-host"
	}
	e := &env{
		stdin: os.Stdin, stdout: os.Stdout, stderr: os.Stderr,
		getenv: os.Getenv, open: openPostgres, clock: realClock{}, rand: rand.Reader,
		version: version, host: host,
	}
	os.Exit(e.run(ctx, os.Args[1:]))
}
