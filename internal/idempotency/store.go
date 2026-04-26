package idempotency

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrConflict   = errors.New("idempotency: request hash differs from prior request with same key")
	ErrInFlight   = errors.New("idempotency: prior request still in flight")
	ErrNoSuchKey  = errors.New("idempotency: no such key")
	ErrCompleted  = errors.New("idempotency: already completed")
)

type StoredResponse struct {
	Code int    `json:"code"`
	Body []byte `json:"body"`
}

type Store struct {
	Pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{Pool: pool} }

func HashRequest(method, path string, body []byte) []byte {
	h := sha256.New()
	h.Write([]byte(method))
	h.Write([]byte{0})
	h.Write([]byte(path))
	h.Write([]byte{0})
	h.Write(body)
	sum := h.Sum(nil)
	return sum
}

func (s *Store) BeginOrLookup(ctx context.Context, tx pgx.Tx, key string, hash []byte) (existing *StoredResponse, isNew bool, err error) {
	row := tx.QueryRow(ctx, `
		INSERT INTO idempotency_keys (key, request_hash, response_code, response_body, state)
		VALUES ($1, $2, 0, ''::bytea, 'in_flight')
		ON CONFLICT (key) DO NOTHING
		RETURNING key`, key, hash)
	var k string
	if err := row.Scan(&k); err == nil {
		return nil, true, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, err
	}

	var (
		state    string
		gotHash  []byte
		respCode int
		respBody []byte
	)
	err = tx.QueryRow(ctx, `
		SELECT state, request_hash, response_code, response_body
		FROM idempotency_keys WHERE key = $1 FOR UPDATE`, key).
		Scan(&state, &gotHash, &respCode, &respBody)
	if err != nil {
		return nil, false, err
	}
	if !bytesEqual(gotHash, hash) {
		return nil, false, ErrConflict
	}
	switch state {
	case "in_flight":
		return nil, false, ErrInFlight
	case "completed":
		return &StoredResponse{Code: respCode, Body: respBody}, false, nil
	default:
		return nil, false, fmt.Errorf("idempotency: unknown state %q", state)
	}
}

func (s *Store) Complete(ctx context.Context, tx pgx.Tx, key string, code int, body []byte, transferID *[16]byte) error {
	var transferArg any
	if transferID != nil {
		transferArg = uuidString(*transferID)
	}
	tag, err := tx.Exec(ctx, `
		UPDATE idempotency_keys
		SET state='completed', response_code=$2, response_body=$3::bytea, transfer_id=$4::uuid
		WHERE key=$1 AND state='in_flight'`,
		key, code, body, transferArg)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			return fmt.Errorf("idempotency complete: %s (sqlstate=%s)", pgErr.Message, pgErr.Code)
		}
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrCompleted
	}
	return nil
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func uuidString(b [16]byte) string {
	const hex = "0123456789abcdef"
	out := make([]byte, 36)
	j := 0
	for i := 0; i < 16; i++ {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out[j] = '-'
			j++
		}
		out[j] = hex[b[i]>>4]
		out[j+1] = hex[b[i]&0x0f]
		j += 2
	}
	return string(out)
}
