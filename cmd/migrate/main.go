package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sort"

	"github.com/jackc/pgx/v5"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("PG_DSN"), "Postgres DSN")
	dir := flag.String("dir", "migrations", "directory holding *.sql files (run from repo root)")
	flag.Parse()
	if *dsn == "" {
		log.Fatal("missing -dsn or PG_DSN")
	}

	ctx := context.Background()
	conn, err := pgx.Connect(ctx, *dsn)
	if err != nil {
		log.Fatalf("connect: %v", err)
	}
	defer conn.Close(ctx)

	if _, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			filename   TEXT PRIMARY KEY,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		log.Fatalf("create schema_migrations: %v", err)
	}

	matches, err := filepath.Glob(filepath.Join(*dir, "*.sql"))
	if err != nil {
		log.Fatalf("glob: %v", err)
	}
	if len(matches) == 0 {
		log.Fatalf("no .sql files in %q (run from repo root or pass -dir)", *dir)
	}
	sort.Strings(matches)

	for _, path := range matches {
		name := filepath.Base(path)
		var existing string
		err := conn.QueryRow(ctx, `SELECT filename FROM schema_migrations WHERE filename=$1`, name).Scan(&existing)
		if err == nil {
			fmt.Printf("skip  %s\n", name)
			continue
		}
		body, err := os.ReadFile(path)
		if err != nil {
			log.Fatalf("read %s: %v", path, err)
		}
		fmt.Printf("apply %s ... ", name)
		tx, err := conn.Begin(ctx)
		if err != nil {
			log.Fatal(err)
		}
		if _, err := tx.Exec(ctx, string(body)); err != nil {
			_ = tx.Rollback(ctx)
			log.Fatalf("\nfailed: %v", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations(filename) VALUES ($1)`, name); err != nil {
			_ = tx.Rollback(ctx)
			log.Fatalf("\nrecord: %v", err)
		}
		if err := tx.Commit(ctx); err != nil {
			log.Fatalf("\ncommit: %v", err)
		}
		fmt.Println("ok")
	}
}
