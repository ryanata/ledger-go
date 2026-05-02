package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	mrand "math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HdrHistogram/hdrhistogram-go"
)

type scenario string

const (
	scenarioUniform scenario = "uniform"
	scenarioZipfian scenario = "zipfian"
	scenarioStorm   scenario = "storm"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("PG_DSN"), "(unused, kept for symmetry)")
	api := flag.String("api", "http://localhost:8080", "API base URL")
	scn := flag.String("scenario", "uniform", "uniform | zipfian | storm")
	rate := flag.Int("rate", 2000, "target requests/sec (fixed-rate arrival)")
	dur := flag.Duration("duration", 60*time.Second, "test duration")
	zipfS := flag.Float64("zipf-s", 1.2, "zipf parameter s (>1)")
	stormHot := flag.Int("storm-hot-accounts", 1, "number of hot accounts in storm")
	accFile := flag.String("accounts", "loadtest/accounts.txt", "accounts file from `seed`")
	out := flag.String("out", "loadtest/results", "output dir")
	clientTimeout := flag.Duration("client-timeout", 30*time.Second, "HTTP client timeout per request (deliberately high so saturation tail isn't truncated)")
	flag.Parse()
	_ = dsn

	asset, world, accounts := readAccounts(*accFile)
	_ = world
	if len(accounts) < 2 {
		fail("need at least 2 user accounts in %s", *accFile)
	}

	if err := os.MkdirAll(*out, 0o755); err != nil {
		fail("mkdir: %v", err)
	}

	src := mrand.NewSource(time.Now().UnixNano())
	rng := mrand.New(src)
	var pickFrom, pickTo func() int
	switch scenario(*scn) {
	case scenarioUniform:
		pickFrom = func() int { return rng.Intn(len(accounts)) }
		pickTo = func() int { return rng.Intn(len(accounts)) }
	case scenarioZipfian:
		z := mrand.NewZipf(rng, *zipfS, 1.0, uint64(len(accounts)-1))
		pickFrom = func() int { return rng.Intn(len(accounts)) }
		pickTo = func() int { return int(z.Uint64()) }
	case scenarioStorm:
		hot := *stormHot
		if hot < 1 {
			hot = 1
		}
		if hot > len(accounts) {
			hot = len(accounts)
		}
		pickFrom = func() int { return hot + rng.Intn(len(accounts)-hot) }
		pickTo = func() int { return rng.Intn(hot) }
	default:
		fail("unknown scenario %s", *scn)
	}

	hist := hdrhistogram.New(1, 60_000_000, 4)
	var (
		mu                              sync.Mutex
		ok, badRequest, conflict        atomic.Int64
		serverErr, idemReplay           atomic.Int64
		insufficient                    atomic.Int64
		totalSent                       atomic.Int64
	)

	ctx, cancel := context.WithTimeout(context.Background(), *dur)
	defer cancel()

	tickInterval := time.Second / time.Duration(*rate)
	if tickInterval < time.Microsecond {
		tickInterval = time.Microsecond
	}
	httpc := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        2048,
			MaxIdleConnsPerHost: 2048,
			MaxConnsPerHost:     2048,
			IdleConnTimeout:     30 * time.Second,
		},
		Timeout: *clientTimeout,
	}

	var wg sync.WaitGroup
	workerSem := make(chan struct{}, 1024)

	start := time.Now()
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			ticker.Stop()
			wg.Wait()
			report(*scn, *rate, *dur, start, hist, &ok, &badRequest, &conflict, &serverErr, &idemReplay, &insufficient, &totalSent, *out)
			return
		case <-ticker.C:
			workerSem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-workerSem }()
				totalSent.Add(1)
				body := buildBody(asset, accounts, pickFrom, pickTo, rng)
				idemKey := newIdempKey()
				t0 := time.Now()
				code, _ := postTransfer(httpc, *api, idemKey, body)
				lat := time.Since(t0).Microseconds()
				mu.Lock()
				_ = hist.RecordValue(lat)
				mu.Unlock()
				switch code {
				case 201:
					ok.Add(1)
				case 200:
					idemReplay.Add(1)
				case 400:
					badRequest.Add(1)
				case 409:
					conflict.Add(1)
				case 422:
					insufficient.Add(1)
				default:
					serverErr.Add(1)
				}
			}()
		}
	}
}

type leg struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
}

type body struct {
	AssetCode string         `json:"asset_code"`
	Legs      []leg          `json:"legs"`
	Metadata  map[string]any `json:"metadata,omitempty"`
}

func buildBody(asset string, accounts []string, pickFrom, pickTo func() int, rng *mrand.Rand) []byte {
	from := pickFrom()
	to := pickTo()
	for to == from {
		to = pickTo()
	}
	amt := int64(rng.Intn(500) + 1)
	b := body{
		AssetCode: asset,
		Legs: []leg{
			{AccountID: accounts[from], Amount: -amt},
			{AccountID: accounts[to], Amount: amt},
		},
		Metadata: map[string]any{"loadgen": true},
	}
	out, _ := json.Marshal(b)
	return out
}

func postTransfer(c *http.Client, base, idem string, body []byte) (int, []byte) {
	req, _ := http.NewRequest(http.MethodPost, base+"/transfers", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", idem)
	resp, err := c.Do(req)
	if err != nil {
		return 0, nil
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, respBody
}

func newIdempKey() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

func readAccounts(path string) (asset string, world string, accs []string) {
	f, err := os.Open(path)
	if err != nil {
		fail("open %s: %v (run `make seed` first)", path, err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	first := true
	second := true
	for sc.Scan() {
		line := sc.Text()
		if line == "" {
			continue
		}
		if first {
			asset = line
			first = false
			continue
		}
		if second {
			world = line
			second = false
			continue
		}
		accs = append(accs, line)
	}
	return
}

func report(scn string, rate int, dur time.Duration, start time.Time, h *hdrhistogram.Histogram,
	ok, bad, conf, srv, replay, insuf, sent *atomic.Int64, outDir string) {

	elapsed := time.Since(start)
	type row struct {
		Scenario       string  `json:"scenario"`
		TargetRate     int     `json:"target_rate_rps"`
		Duration       string  `json:"duration"`
		Sent           int64   `json:"sent"`
		Ok             int64   `json:"ok"`
		IdemReplay     int64   `json:"idem_replay"`
		Insufficient   int64   `json:"insufficient"`
		BadRequest     int64   `json:"bad_request"`
		Conflict       int64   `json:"conflict"`
		ServerError    int64   `json:"server_error"`
		AchievedRate   float64 `json:"achieved_rate_rps"`
		P50us          int64   `json:"p50_us"`
		P95us          int64   `json:"p95_us"`
		P99us          int64   `json:"p99_us"`
		P999us         int64   `json:"p999_us"`
		MaxUs          int64   `json:"max_us"`
	}
	r := row{
		Scenario:     scn,
		TargetRate:   rate,
		Duration:     dur.String(),
		Sent:         sent.Load(),
		Ok:           ok.Load(),
		IdemReplay:   replay.Load(),
		Insufficient: insuf.Load(),
		BadRequest:   bad.Load(),
		Conflict:     conf.Load(),
		ServerError:  srv.Load(),
		AchievedRate: float64(sent.Load()) / elapsed.Seconds(),
		P50us:        h.ValueAtQuantile(50),
		P95us:        h.ValueAtQuantile(95),
		P99us:        h.ValueAtQuantile(99),
		P999us:       h.ValueAtQuantile(99.9),
		MaxUs:        h.Max(),
	}
	js, _ := json.MarshalIndent(r, "", "  ")
	fmt.Println(string(js))
	stamp := time.Now().Format("20060102-150405")
	path := filepath.Join(outDir, fmt.Sprintf("%s-%s.json", scn, stamp))
	_ = os.WriteFile(path, js, 0o644)
	fmt.Fprintf(os.Stderr, "wrote %s\n", path)
}

func fail(msg string, args ...any) {
	fmt.Fprintf(os.Stderr, "loadgen: "+msg+"\n", args...)
	os.Exit(1)
}
