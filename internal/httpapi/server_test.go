package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanata/ledger-go/internal/httpapi"
	"github.com/ryanata/ledger-go/internal/ledger"
)

func dsn() string {
	d := os.Getenv("PG_DSN")
	if d == "" {
		d = "postgres://ledger:ledger@localhost:5433/ledger?sslmode=disable"
	}
	return d
}

type harness struct {
	pool   *pgxpool.Pool
	server *httptest.Server
	asset  string
	a, b   [16]byte
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	pool, err := pgxpool.New(context.Background(), dsn())
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)

	mustExec(t, pool, `TRUNCATE entries RESTART IDENTITY CASCADE`)
	mustExec(t, pool, `TRUNCATE outbox CASCADE`)
	mustExec(t, pool, `TRUNCATE idempotency_keys CASCADE`)
	mustExec(t, pool, `TRUNCATE transfers CASCADE`)
	mustExec(t, pool, `TRUNCATE accounts CASCADE`)

	asset := "USD"
	world := ledger.NewUUID()
	a := ledger.NewUUID()
	b := ledger.NewUUID()
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO accounts (id, name, asset_code, asset_scale, balance, allow_negative)
		 VALUES ($1, 'world', $2, 2, 0, TRUE)`,
		ledger.UUIDString(world), asset); err != nil {
		t.Fatalf("seed world: %v", err)
	}
	for _, acc := range []struct {
		id  [16]byte
		nm  string
		bal int64
	}{
		{a, "alice", 0},
		{b, "bob", 0},
	} {
		if _, err := pool.Exec(context.Background(),
			`INSERT INTO accounts (id, name, asset_code, asset_scale, balance, allow_negative)
			 VALUES ($1, $2, $3, 2, $4, FALSE)`,
			ledger.UUIDString(acc.id), acc.nm, asset, acc.bal); err != nil {
			t.Fatalf("seed %s: %v", acc.nm, err)
		}
	}
	svc := ledger.NewService(pool)
	if _, err := svc.Post(context.Background(), ledger.PostInput{
		TransferID: ledger.NewUUID(),
		AssetCode:  asset,
		Legs: []ledger.Leg{
			{AccountID: world, Amount: -10_000},
			{AccountID: a, Amount: 10_000},
		},
	}); err != nil {
		t.Fatalf("seed alice: %v", err)
	}

	srv := httpapi.NewServer(pool)
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return &harness{pool: pool, server: ts, asset: asset, a: a, b: b}
}

func mustExec(t *testing.T, pool *pgxpool.Pool, sql string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

func (h *harness) postTransfer(t *testing.T, idemKey string, body any) (*http.Response, []byte) {
	t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	req, _ := http.NewRequest(http.MethodPost, h.server.URL+"/transfers", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idemKey)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	out := readAll(t, resp)
	return resp, out
}

func readAll(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	buf := new(bytes.Buffer)
	if _, err := buf.ReadFrom(resp.Body); err != nil {
		t.Fatalf("read body: %v", err)
	}
	return buf.Bytes()
}

func (h *harness) goodTransferBody(amt int64) any {
	return map[string]any{
		"asset_code": h.asset,
		"legs": []map[string]any{
			{"account_id": ledger.UUIDString(h.a), "amount": -amt},
			{"account_id": ledger.UUIDString(h.b), "amount": amt},
		},
	}
}

func TestIdempotentReplayReturnsSameResponse(t *testing.T) {
	h := newHarness(t)
	body := h.goodTransferBody(123)
	r1, b1 := h.postTransfer(t, "k-1", body)
	if r1.StatusCode != http.StatusCreated {
		t.Fatalf("first post: status=%d body=%s", r1.StatusCode, b1)
	}

	r2, b2 := h.postTransfer(t, "k-1", body)
	if r2.StatusCode != http.StatusCreated {
		t.Fatalf("replay: status=%d body=%s", r2.StatusCode, b2)
	}
	if r2.Header.Get("Idempotent-Replay") != "true" {
		t.Fatalf("replay header missing")
	}
	if !bytes.Equal(b1, b2) {
		t.Fatalf("replay body diverged:\n  first=%s\n  second=%s", b1, b2)
	}

	var n int
	if err := h.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM transfers WHERE asset_code=$1`, h.asset).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 2 {
		t.Fatalf("expected exactly 1 user transfer + 1 seed transfer (total 2), got %d", n)
	}
}

func TestIdempotencyConflictOnDifferentBody(t *testing.T) {
	h := newHarness(t)
	if r, b := h.postTransfer(t, "k-2", h.goodTransferBody(10)); r.StatusCode != http.StatusCreated {
		t.Fatalf("first: %d %s", r.StatusCode, b)
	}
	r, b := h.postTransfer(t, "k-2", h.goodTransferBody(11))
	if r.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409 conflict, got %d body=%s", r.StatusCode, b)
	}
}

func TestRejectMissingIdempotencyKey(t *testing.T) {
	h := newHarness(t)
	raw, _ := json.Marshal(h.goodTransferBody(5))
	req, _ := http.NewRequest(http.MethodPost, h.server.URL+"/transfers", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 missing key, got %d", resp.StatusCode)
	}
}

func TestInsufficientFundsReturns422(t *testing.T) {
	h := newHarness(t)
	body := h.goodTransferBody(10_000_000)
	r, b := h.postTransfer(t, "k-3", body)
	if r.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 insufficient, got %d body=%s", r.StatusCode, b)
	}
}

func TestInsufficientFundsReplayedReturnsSameError(t *testing.T) {
	h := newHarness(t)
	body := h.goodTransferBody(10_000_000)
	r1, b1 := h.postTransfer(t, "k-4", body)
	if r1.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("first: %d %s", r1.StatusCode, b1)
	}
	r2, b2 := h.postTransfer(t, "k-4", body)
	if r2.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("replay: %d %s", r2.StatusCode, b2)
	}
	if !bytes.Equal(b1, b2) {
		t.Fatalf("replay body diverged:\n  first=%s\n  second=%s", b1, b2)
	}
}

func TestBalanceEndpoint(t *testing.T) {
	h := newHarness(t)
	resp, err := http.Get(fmt.Sprintf("%s/accounts/%s/balance", h.server.URL, ledger.UUIDString(h.a)))
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	var got struct {
		AccountID string `json:"account_id"`
		AssetCode string `json:"asset_code"`
		Balance   int64  `json:"balance"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got.Balance != 10_000 {
		t.Fatalf("expected balance 10000, got %d", got.Balance)
	}
	if got.AssetCode != "USD" {
		t.Fatalf("expected USD, got %q", got.AssetCode)
	}
}

// Safety contract: under concurrent retries with the same idempotency key,
// exactly one request creates a transfer; the rest see replay or in-flight 409.
func TestConcurrentRetriesProduceExactlyOneTransfer(t *testing.T) {
	h := newHarness(t)
	const concurrency = 16
	body := h.goodTransferBody(7)
	raw, _ := json.Marshal(body)

	var (
		created  atomic.Int32
		replayed atomic.Int32
		inflight atomic.Int32
		other    atomic.Int32
		responses [][]byte
		respMu    sync.Mutex
	)

	var wg sync.WaitGroup
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodPost, h.server.URL+"/transfers", bytes.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", "race-key")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				other.Add(1)
				return
			}
			defer resp.Body.Close()
			b := readAll(t, resp)
			switch resp.StatusCode {
			case http.StatusCreated:
				if resp.Header.Get("Idempotent-Replay") == "true" {
					replayed.Add(1)
				} else {
					created.Add(1)
				}
				respMu.Lock()
				responses = append(responses, b)
				respMu.Unlock()
			case http.StatusConflict:
				inflight.Add(1)
			default:
				other.Add(1)
			}
		}()
	}
	wg.Wait()

	if got := created.Load(); got != 1 {
		t.Fatalf("expected exactly 1 originating 201, got %d (replayed=%d in_flight=%d other=%d)",
			got, replayed.Load(), inflight.Load(), other.Load())
	}
	if other.Load() != 0 {
		t.Fatalf("unexpected other responses: %d", other.Load())
	}

	var n int
	if err := h.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM transfers`).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 2 {
		t.Fatalf("expected exactly 2 transfers (1 seed + 1 user), got %d", n)
	}

	respMu.Lock()
	defer respMu.Unlock()
	for i := 1; i < len(responses); i++ {
		if !bytes.Equal(responses[0], responses[i]) {
			t.Fatalf("retry response diverged at %d:\n  ref=%s\n  got=%s", i, responses[0], responses[i])
		}
	}
}
