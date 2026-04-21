package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/ryanata/ledger-go/internal/idempotency"
	"github.com/ryanata/ledger-go/internal/ledger"
)

type Server struct {
	Pool   *pgxpool.Pool
	Ledger *ledger.Service
	Idem   *idempotency.Store
	mux    *http.ServeMux
	reg    *prometheus.Registry

	transferLatency  prometheus.Histogram
	transferTotal    *prometheus.CounterVec
	idempReplay      prometheus.Counter
	idempInFlight    prometheus.Counter
	idempConflict    prometheus.Counter
}

func NewServer(pool *pgxpool.Pool) *Server {
	reg := prometheus.NewRegistry()
	s := &Server{
		Pool:   pool,
		Ledger: ledger.NewService(pool),
		Idem:   idempotency.New(pool),
		reg:    reg,
		transferLatency: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "ledger_transfer_seconds",
			Help:    "End-to-end POST /transfers latency, server-measured.",
			Buckets: prometheus.ExponentialBucketsRange(0.0005, 2.0, 25),
		}),
		transferTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ledger_transfer_total",
			Help: "POST /transfers count by outcome.",
		}, []string{"outcome"}),
		idempReplay:   prometheus.NewCounter(prometheus.CounterOpts{Name: "ledger_idempotency_replay_total", Help: "Idempotent replays (cache hit)."}),
		idempInFlight: prometheus.NewCounter(prometheus.CounterOpts{Name: "ledger_idempotency_in_flight_total", Help: "Concurrent retries observed."}),
		idempConflict: prometheus.NewCounter(prometheus.CounterOpts{Name: "ledger_idempotency_conflict_total", Help: "Same key, different request body."}),
	}
	reg.MustRegister(s.transferLatency, s.transferTotal, s.idempReplay, s.idempInFlight, s.idempConflict)
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/transfers", s.handleTransfer)
	mux.HandleFunc("/accounts/", s.handleAccount)
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg}))
	s.mux = mux
	return s
}

func (s *Server) Handler() http.Handler { return s.mux }

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	defer cancel()
	if err := s.Pool.Ping(ctx); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

type transferRequest struct {
	AssetCode string                 `json:"asset_code"`
	Legs      []transferLeg          `json:"legs"`
	Metadata  map[string]any         `json:"metadata,omitempty"`
}

type transferLeg struct {
	AccountID string `json:"account_id"`
	Amount    int64  `json:"amount"`
}

type transferResponse struct {
	TransferID string `json:"transfer_id"`
	Status     string `json:"status"`
	AssetCode  string `json:"asset_code"`
}

func (s *Server) handleTransfer(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	start := time.Now()
	defer func() { s.transferLatency.Observe(time.Since(start).Seconds()) }()

	idemKey := r.Header.Get("Idempotency-Key")
	if idemKey == "" {
		s.transferTotal.WithLabelValues("missing_idem_key").Inc()
		http.Error(w, "missing Idempotency-Key header", http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		s.transferTotal.WithLabelValues("read_error").Inc()
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	hash := idempotency.HashRequest(r.Method, r.URL.Path, body)

	var req transferRequest
	if err := json.Unmarshal(body, &req); err != nil {
		s.transferTotal.WithLabelValues("bad_json").Inc()
		http.Error(w, "invalid json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if req.AssetCode == "" || len(req.Legs) < 2 {
		s.transferTotal.WithLabelValues("bad_request").Inc()
		http.Error(w, "asset_code required and at least 2 legs", http.StatusBadRequest)
		return
	}

	stored, err := s.reserveIdemKey(r.Context(), idemKey, hash)
	if err != nil {
		switch {
		case errors.Is(err, idempotency.ErrConflict):
			s.idempConflict.Inc()
			s.transferTotal.WithLabelValues("idem_conflict").Inc()
			http.Error(w, "idempotency-key reused with different body", http.StatusConflict)
			return
		case errors.Is(err, idempotency.ErrInFlight):
			s.idempInFlight.Inc()
			s.transferTotal.WithLabelValues("idem_in_flight").Inc()
			http.Error(w, "concurrent retry in flight", http.StatusConflict)
			return
		default:
			s.transferTotal.WithLabelValues("idem_error").Inc()
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}
	if stored != nil {
		s.idempReplay.Inc()
		s.transferTotal.WithLabelValues("idem_replay").Inc()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Idempotent-Replay", "true")
		w.WriteHeader(stored.Code)
		_, _ = w.Write(stored.Body)
		return
	}

	transferID := ledger.NewUUID()
	legs := make([]ledger.Leg, 0, len(req.Legs))
	for _, l := range req.Legs {
		acct, err := ledger.ParseUUID(l.AccountID)
		if err != nil {
			s.transferTotal.WithLabelValues("bad_account_id").Inc()
			http.Error(w, "leg account_id "+err.Error(), http.StatusBadRequest)
			return
		}
		legs = append(legs, ledger.Leg{AccountID: acct, Amount: l.Amount})
	}

	tx, err := s.Pool.BeginTx(r.Context(), pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		s.transferTotal.WithLabelValues("tx_begin").Inc()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer tx.Rollback(r.Context())

	postedID, err := s.postWithinTx(r.Context(), tx, ledger.PostInput{
		TransferID: transferID,
		AssetCode:  req.AssetCode,
		Legs:       legs,
		Metadata:   req.Metadata,
	})
	if err != nil {
		_ = tx.Rollback(r.Context())
		code, msg := classifyForHTTP(err)
		respBody, _ := json.Marshal(map[string]string{"error": msg})
		if cerr := s.completeInNewTx(r.Context(), idemKey, code, respBody, nil); cerr != nil {
			s.transferTotal.WithLabelValues("idem_complete_err").Inc()
			http.Error(w, cerr.Error(), http.StatusInternalServerError)
			return
		}
		s.transferTotal.WithLabelValues("rejected").Inc()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write(respBody)
		return
	}

	resp := transferResponse{TransferID: ledger.UUIDString(postedID), Status: "posted", AssetCode: req.AssetCode}
	respBody, _ := json.Marshal(resp)
	if err := s.Idem.Complete(r.Context(), tx, idemKey, http.StatusCreated, respBody, &postedID); err != nil {
		s.transferTotal.WithLabelValues("idem_complete_err").Inc()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err := tx.Commit(r.Context()); err != nil {
		s.transferTotal.WithLabelValues("commit_err").Inc()
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	s.transferTotal.WithLabelValues("ok").Inc()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_, _ = w.Write(respBody)
}

func (s *Server) completeInNewTx(ctx context.Context, key string, code int, body []byte, transferID *[16]byte) error {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := s.Idem.Complete(ctx, tx, key, code, body, transferID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// reserveIdemKey runs BeginOrLookup in its own committed transaction. We
// commit the in_flight reservation before starting ledger work because the
// alternative -- one big tx around reservation + post_transfer + complete --
// must rollback on any post_transfer failure (SQLSTATE 25P02 aborts the tx),
// which would also rollback the reservation, leaving retries to re-run the
// ledger logic non-deterministically.
func (s *Server) reserveIdemKey(ctx context.Context, key string, hash []byte) (*idempotency.StoredResponse, error) {
	tx, err := s.Pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	stored, _, err := s.Idem.BeginOrLookup(ctx, tx, key, hash)
	if err != nil {
		return nil, err
	}
	if cerr := tx.Commit(ctx); cerr != nil {
		return nil, cerr
	}
	return stored, nil
}

func (s *Server) postWithinTx(ctx context.Context, tx pgx.Tx, in ledger.PostInput) ([16]byte, error) {
	legsJSON, err := marshalLegsForSQL(in.Legs)
	if err != nil {
		return [16]byte{}, err
	}
	metaJSON, err := json.Marshal(orEmpty(in.Metadata))
	if err != nil {
		return [16]byte{}, err
	}
	var outStr string
	row := tx.QueryRow(ctx,
		`SELECT post_transfer($1::uuid, $2, $3::jsonb, $4::jsonb)::text`,
		ledger.UUIDString(in.TransferID), in.AssetCode, string(legsJSON), string(metaJSON))
	if err := row.Scan(&outStr); err != nil {
		return [16]byte{}, mapPgError(err)
	}
	return ledger.ParseUUID(outStr)
}

func mapPgError(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "insufficient funds"):
		return ledger.ErrInsufficient
	case strings.Contains(msg, "do not sum to zero"):
		return ledger.ErrLegSum
	case strings.Contains(msg, "asset_code mismatch"):
		return ledger.ErrAssetMismatch
	case strings.Contains(msg, "not found"):
		return ledger.ErrAccountUnknown
	}
	return err
}

func classifyForHTTP(err error) (int, string) {
	switch {
	case errors.Is(err, ledger.ErrInsufficient):
		return http.StatusUnprocessableEntity, "insufficient funds"
	case errors.Is(err, ledger.ErrLegSum):
		return http.StatusUnprocessableEntity, "legs do not sum to zero"
	case errors.Is(err, ledger.ErrAssetMismatch):
		return http.StatusUnprocessableEntity, "asset code mismatch"
	case errors.Is(err, ledger.ErrAccountUnknown):
		return http.StatusNotFound, "account not found"
	default:
		return http.StatusInternalServerError, fmt.Sprintf("internal: %v", err)
	}
}

func marshalLegsForSQL(legs []ledger.Leg) ([]byte, error) {
	type wire struct {
		AccountID string `json:"account_id"`
		Amount    int64  `json:"amount"`
	}
	out := make([]wire, len(legs))
	for i, l := range legs {
		out[i] = wire{AccountID: ledger.UUIDString(l.AccountID), Amount: l.Amount}
	}
	return json.Marshal(out)
}

func orEmpty(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}

func (s *Server) handleAccount(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	parts := strings.Split(strings.TrimPrefix(r.URL.Path, "/accounts/"), "/")
	if len(parts) != 2 || parts[1] != "balance" {
		http.Error(w, "expected /accounts/{id}/balance", http.StatusNotFound)
		return
	}
	id, err := ledger.ParseUUID(parts[0])
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	bal, asset, version, err := s.Ledger.Balance(r.Context(), id)
	if err != nil {
		if errors.Is(err, ledger.ErrAccountUnknown) {
			http.Error(w, "account not found", http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"account_id": parts[0],
		"asset_code": asset,
		"balance":    bal,
		"version":    version,
	})
}
