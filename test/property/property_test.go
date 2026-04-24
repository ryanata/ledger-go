package property_test

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/leanovate/gopter"
	"github.com/leanovate/gopter/prop"

	"github.com/ryanata/ledger-go/internal/ledger"
)

func dsn() string {
	d := os.Getenv("PG_DSN")
	if d == "" {
		d = "postgres://ledger:ledger@localhost:5433/ledger?sslmode=disable"
	}
	return d
}

func runs() int {
	if v := os.Getenv("LEDGER_PROP_RUNS"); v != "" {
		n, err := strconv.Atoi(v)
		if err == nil && n > 0 {
			return n
		}
	}
	return 200
}

type fixture struct {
	pool     *pgxpool.Pool
	svc      *ledger.Service
	asset    string
	world    [16]byte
	accounts [][16]byte
}

func newFixture(t *testing.T, n int) *fixture {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn())
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)
	asset := "TST"
	world := ledger.NewUUID()
	mustExec(t, pool, `TRUNCATE entries RESTART IDENTITY CASCADE`)
	mustExec(t, pool, `TRUNCATE outbox CASCADE`)
	mustExec(t, pool, `TRUNCATE idempotency_keys CASCADE`)
	mustExec(t, pool, `TRUNCATE transfers CASCADE`)
	mustExec(t, pool, `TRUNCATE accounts CASCADE`)
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO accounts (id, name, asset_code, asset_scale, balance, allow_negative)
		 VALUES ($1, 'world', $2, 2, 0, TRUE)`, ledger.UUIDString(world), asset); err != nil {
		t.Fatalf("seed world: %v", err)
	}
	accounts := make([][16]byte, n)
	for i := range accounts {
		accounts[i] = ledger.NewUUID()
		if _, err := pool.Exec(context.Background(),
			`INSERT INTO accounts (id, name, asset_code, asset_scale, balance, allow_negative)
			 VALUES ($1, $2, $3, 2, 0, FALSE)`,
			ledger.UUIDString(accounts[i]),
			fmt.Sprintf("a%d", i), asset); err != nil {
			t.Fatalf("seed acct %d: %v", i, err)
		}
	}
	svc := ledger.NewService(pool)
	for _, a := range accounts {
		_, err := svc.Post(context.Background(), ledger.PostInput{
			TransferID: ledger.NewUUID(),
			AssetCode:  asset,
			Legs: []ledger.Leg{
				{AccountID: world, Amount: -1_000_000},
				{AccountID: a, Amount: 1_000_000},
			},
			Metadata: map[string]any{"kind": "seed"},
		})
		if err != nil {
			t.Fatalf("seed transfer: %v", err)
		}
	}
	return &fixture{pool: pool, svc: svc, asset: asset, world: world, accounts: accounts}
}

func mustExec(t *testing.T, pool *pgxpool.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func (f *fixture) checkInvariants(t *testing.T) bool {
	t.Helper()
	queries := []struct {
		name string
		q    string
	}{
		{"I1 per-transfer per-asset zero",
			`SELECT count(*) FROM (
				SELECT transfer_id FROM entries GROUP BY transfer_id, asset_code
				HAVING sum(amount) <> 0) x`},
		{"I3 balance equals posted-entry sum",
			`SELECT count(*) FROM (
				SELECT a.id FROM accounts a
				LEFT JOIN entries e ON e.account_id=a.id AND e.posted_at IS NOT NULL
				GROUP BY a.id, a.balance HAVING a.balance <> COALESCE(sum(e.amount),0)) x`},
		{"I3b system sums to zero per asset",
			`SELECT count(*) FROM (
				SELECT asset_code FROM entries WHERE posted_at IS NOT NULL
				GROUP BY asset_code HAVING sum(amount) <> 0) x`},
		{"I4 no negative balance on disallowed accounts",
			`SELECT count(*) FROM accounts WHERE NOT allow_negative AND balance < 0`},
	}
	ok := true
	for _, c := range queries {
		var n int64
		if err := f.pool.QueryRow(context.Background(), c.q).Scan(&n); err != nil {
			t.Errorf("invariant query %s: %v", c.name, err)
			ok = false
			continue
		}
		if n != 0 {
			t.Errorf("INVARIANT VIOLATED: %s (count=%d)", c.name, n)
			ok = false
		}
	}
	return ok
}

func TestPropertyConservation(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping property test in -short")
	}
	parameters := gopter.DefaultTestParameters()
	parameters.MinSuccessfulTests = runs()
	parameters.MaxSize = 50

	f := newFixture(t, 8)
	startSnapshot := snapshotBalances(t, f)
	startSum := sumBalances(startSnapshot)

	props := gopter.NewProperties(parameters)
	props.Property("conservation: total system balance unchanged after any sequence of valid transfers", prop.ForAll(
		func(seq []op) string {
			startInner := snapshotBalances(t, f)
			for _, o := range seq {
				if o.from == o.to {
					continue
				}
				_, err := f.svc.Post(context.Background(), ledger.PostInput{
					TransferID: ledger.NewUUID(),
					AssetCode:  f.asset,
					Legs: []ledger.Leg{
						{AccountID: f.accounts[o.from], Amount: -o.amount},
						{AccountID: f.accounts[o.to], Amount: o.amount},
					},
				})
				if err != nil &&
					!isExpected(err, "insufficient funds", "do not sum to zero", "leg amount cannot be zero") {
					return fmt.Sprintf("unexpected post error: %v", err)
				}
			}
			endInner := snapshotBalances(t, f)
			if sumBalances(endInner) != sumBalances(startInner) {
				return fmt.Sprintf("conservation violated: start=%d end=%d",
					sumBalances(startInner), sumBalances(endInner))
			}
			if !f.checkInvariants(t) {
				return "invariant violation (see prior log)"
			}
			return ""
		},
		opSliceGen(len(f.accounts)),
	))
	props.TestingRun(t)

	endSnapshot := snapshotBalances(t, f)
	if sumBalances(endSnapshot) != startSum {
		t.Fatalf("global conservation violated: start=%d end=%d", startSum, sumBalances(endSnapshot))
	}
}

func TestPropertyConcurrentTransfers(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping property test in -short")
	}
	f := newFixture(t, 6)
	const workers = 8
	const opsPerWorker = 50
	startSum := sumBalances(snapshotBalances(t, f))

	var wg sync.WaitGroup
	errCh := make(chan error, workers*opsPerWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			rng := newRng(seed)
			for i := 0; i < opsPerWorker; i++ {
				from := rng.Intn(len(f.accounts))
				to := rng.Intn(len(f.accounts))
				if from == to {
					continue
				}
				amt := int64(rng.Intn(100) + 1)
				_, err := f.svc.Post(context.Background(), ledger.PostInput{
					TransferID: ledger.NewUUID(),
					AssetCode:  f.asset,
					Legs: []ledger.Leg{
						{AccountID: f.accounts[from], Amount: -amt},
						{AccountID: f.accounts[to], Amount: amt},
					},
				})
				if err != nil && !isExpected(err, "insufficient funds", "deadlock detected") {
					errCh <- err
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Errorf("concurrent worker error: %v", e)
	}
	if !f.checkInvariants(t) {
		t.Fatalf("invariant violated under concurrency")
	}
	if sumBalances(snapshotBalances(t, f)) != startSum {
		t.Fatalf("conservation broken under concurrency")
	}
}

func TestPropertyReversal(t *testing.T) {
	f := newFixture(t, 4)
	for i := 0; i < 50; i++ {
		from := i % len(f.accounts)
		to := (i + 1) % len(f.accounts)
		amt := int64((i % 100) + 1)
		tID := ledger.NewUUID()
		preSnap := snapshotBalances(t, f)
		_, err := f.svc.Post(context.Background(), ledger.PostInput{
			TransferID: tID, AssetCode: f.asset,
			Legs: []ledger.Leg{
				{AccountID: f.accounts[from], Amount: -amt},
				{AccountID: f.accounts[to], Amount: amt},
			},
		})
		if err != nil {
			if !isExpected(err, "insufficient funds") {
				t.Fatalf("post: %v", err)
			}
			continue
		}
		if _, err := f.svc.Reverse(context.Background(), tID, ledger.NewUUID()); err != nil {
			t.Fatalf("reverse: %v", err)
		}
		postSnap := snapshotBalances(t, f)
		for k, v := range preSnap {
			if postSnap[k] != v {
				t.Fatalf("reverse did not restore balance for %x: pre-post %d, post-reverse %d",
					k, v, postSnap[k])
			}
		}
	}
	if !f.checkInvariants(t) {
		t.Fatal("invariant after reversals")
	}
}

type op struct{ from, to int; amount int64 }

func opSliceGen(nAccounts int) gopter.Gen {
	return func(p *gopter.GenParameters) *gopter.GenResult {
		size := p.MaxSize
		if size > 50 {
			size = 50
		}
		if size < 5 {
			size = 5
		}
		ops := make([]op, size)
		for i := range ops {
			ops[i] = op{
				from:   int(p.Rng.Int63n(int64(nAccounts))),
				to:     int(p.Rng.Int63n(int64(nAccounts))),
				amount: p.Rng.Int63n(5_000) + 1,
			}
		}
		return gopter.NewGenResult(ops, gopter.NoShrinker)
	}
}

func snapshotBalances(t *testing.T, f *fixture) map[[16]byte]int64 {
	t.Helper()
	m := map[[16]byte]int64{}
	rows, err := f.pool.Query(context.Background(), `SELECT id::text, balance FROM accounts`)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var idStr string
		var bal int64
		if err := rows.Scan(&idStr, &bal); err != nil {
			t.Fatalf("scan: %v", err)
		}
		id, _ := ledger.ParseUUID(idStr)
		m[id] = bal
	}
	return m
}

func sumBalances(m map[[16]byte]int64) int64 {
	var s int64
	for _, v := range m {
		s += v
	}
	return s
}

func isExpected(err error, fragments ...string) bool {
	msg := err.Error()
	for _, f := range fragments {
		if strings.Contains(msg, f) {
			return true
		}
	}
	return false
}
