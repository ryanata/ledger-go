package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanata/ledger-go/internal/ledger"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("PG_DSN"), "Postgres DSN")
	count := flag.Int("accounts", 10000, "number of user accounts to create")
	asset := flag.String("asset", "USD", "asset code")
	scale := flag.Int("scale", 2, "asset scale (decimal places)")
	seed := flag.Int64("seed-amount", 100_000_00, "minor units to credit each account from world")
	flag.Parse()
	if *dsn == "" {
		log.Fatal("missing -dsn or PG_DSN")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		log.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	if _, err := pool.Exec(ctx,
		`TRUNCATE entries RESTART IDENTITY CASCADE`,
	); err != nil {
		log.Fatalf("truncate entries: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`TRUNCATE outbox CASCADE`,
	); err != nil {
		log.Fatalf("truncate outbox: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`TRUNCATE idempotency_keys CASCADE`,
	); err != nil {
		log.Fatalf("truncate idempotency: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`TRUNCATE transfers CASCADE`,
	); err != nil {
		log.Fatalf("truncate transfers: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`TRUNCATE accounts CASCADE`,
	); err != nil {
		log.Fatalf("truncate accounts: %v", err)
	}

	world := ledger.NewUUID()
	if _, err := pool.Exec(ctx, `
		INSERT INTO accounts (id, name, asset_code, asset_scale, balance, allow_negative)
		VALUES ($1, 'world', $2, $3, 0, TRUE)`,
		ledger.UUIDString(world), *asset, *scale); err != nil {
		log.Fatalf("seed world: %v", err)
	}

	t0 := time.Now()
	batch := &pgx.Batch{}
	ids := make([][16]byte, *count)
	for i := 0; i < *count; i++ {
		ids[i] = ledger.NewUUID()
		batch.Queue(`
			INSERT INTO accounts (id, name, asset_code, asset_scale, balance, allow_negative)
			VALUES ($1, $2, $3, $4, 0, FALSE)`,
			ledger.UUIDString(ids[i]),
			fmt.Sprintf("user-%06d", i),
			*asset, *scale)
		if (i+1)%1000 == 0 || i == *count-1 {
			br := pool.SendBatch(ctx, batch)
			for j := 0; j < batch.Len(); j++ {
				if _, err := br.Exec(); err != nil {
					log.Fatalf("batch insert: %v", err)
				}
			}
			_ = br.Close()
			batch = &pgx.Batch{}
		}
	}
	log.Printf("created %d accounts in %s", *count, time.Since(t0))

	svc := ledger.NewService(pool)
	t0 = time.Now()
	for i, id := range ids {
		_, err := svc.Post(ctx, ledger.PostInput{
			TransferID: ledger.NewUUID(),
			AssetCode:  *asset,
			Legs: []ledger.Leg{
				{AccountID: world, Amount: -(*seed)},
				{AccountID: id, Amount: *seed},
			},
			Metadata: map[string]any{"kind": "seed", "i": i},
		})
		if err != nil {
			log.Fatalf("seed transfer %d: %v", i, err)
		}
		if (i+1)%1000 == 0 {
			log.Printf("seeded %d/%d", i+1, *count)
		}
	}
	log.Printf("posted %d seed transfers in %s", *count, time.Since(t0))
	log.Printf("world account: %s (balance should be %d)", ledger.UUIDString(world), -int64(*count)*(*seed))

	dumpAccountsList(ctx, pool, ids, world, *asset)
}

func dumpAccountsList(ctx context.Context, pool *pgxpool.Pool, ids [][16]byte, world [16]byte, asset string) {
	const path = "loadtest/accounts.txt"
	f, err := os.Create(path)
	if err != nil {
		log.Printf("warn: cannot write %s: %v", path, err)
		return
	}
	defer f.Close()
	fmt.Fprintf(f, "%s\n", asset)
	fmt.Fprintf(f, "%s\n", ledger.UUIDString(world))
	for _, id := range ids {
		fmt.Fprintf(f, "%s\n", ledger.UUIDString(id))
	}
	log.Printf("wrote %s", path)
}
