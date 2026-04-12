package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/jackc/pgx/v5"
)

type Invariant struct {
	Name  string
	Query string
}

var invariants = []Invariant{
	{
		Name: "I1: per-transfer per-asset legs sum to zero",
		Query: `
			SELECT count(*) FROM (
				SELECT transfer_id, asset_code, sum(amount) AS s
				FROM entries
				GROUP BY transfer_id, asset_code
				HAVING sum(amount) <> 0
			) bad`,
	},
	{
		Name: "I3: account.balance equals sum of posted entries",
		Query: `
			SELECT count(*) FROM (
				SELECT a.id
				FROM accounts a
				LEFT JOIN entries e
				  ON e.account_id = a.id AND e.posted_at IS NOT NULL
				GROUP BY a.id, a.balance
				HAVING a.balance <> COALESCE(sum(e.amount), 0)
			) drift`,
	},
	{
		Name: "I3b: total posted amount per asset sums to zero (closed system)",
		Query: `
			SELECT count(*) FROM (
				SELECT asset_code, sum(amount) AS s
				FROM entries
				WHERE posted_at IS NOT NULL
				GROUP BY asset_code
				HAVING sum(amount) <> 0
			) leak`,
	},
	{
		Name: "I4: no negative balance on accounts disallowing it",
		Query: `
			SELECT count(*) FROM accounts
			WHERE NOT allow_negative AND balance < 0`,
	},
	{
		Name: "I5: posted transfers have only posted entries (and vice versa)",
		Query: `
			SELECT count(*) FROM (
				SELECT t.id
				FROM transfers t
				JOIN entries e ON e.transfer_id = t.id
				WHERE (t.status = 'posted' AND e.posted_at IS NULL)
				   OR (t.status = 'pending' AND e.posted_at IS NOT NULL)
			) bad`,
	},
	{
		Name: "structural: every transfer has at least 2 entries",
		Query: `
			SELECT count(*) FROM (
				SELECT transfer_id FROM entries
				GROUP BY transfer_id HAVING count(*) < 2
			) thin`,
	},
}

func main() {
	dsn := flag.String("dsn", os.Getenv("PG_DSN"), "Postgres DSN")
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

	failures := 0
	for _, inv := range invariants {
		var n int64
		if err := conn.QueryRow(ctx, inv.Query).Scan(&n); err != nil {
			log.Fatalf("%s: query error: %v", inv.Name, err)
		}
		if n == 0 {
			fmt.Printf("PASS  %s\n", inv.Name)
		} else {
			fmt.Printf("FAIL  %s  (violations=%d)\n", inv.Name, n)
			failures++
		}
	}

	var (
		acctCount, transferCount, entryCount, outboxCount int64
	)
	_ = conn.QueryRow(ctx, `SELECT count(*) FROM accounts`).Scan(&acctCount)
	_ = conn.QueryRow(ctx, `SELECT count(*) FROM transfers`).Scan(&transferCount)
	_ = conn.QueryRow(ctx, `SELECT count(*) FROM entries`).Scan(&entryCount)
	_ = conn.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&outboxCount)
	fmt.Printf("\ncounts: accounts=%d transfers=%d entries=%d outbox=%d\n",
		acctCount, transferCount, entryCount, outboxCount)

	if failures > 0 {
		os.Exit(1)
	}
}
