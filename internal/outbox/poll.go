package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Event struct {
	ID          int64           `json:"id"`
	AggregateID string          `json:"aggregate_id"`
	EventType   string          `json:"event_type"`
	Payload     json.RawMessage `json:"payload"`
	CreatedAt   time.Time       `json:"created_at"`
}

func RunPoll(ctx context.Context, dsn string, interval time.Duration, emit func(...any) (int, error)) error {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return fmt.Errorf("pool: %w", err)
	}
	defer pool.Close()

	emit("poll relay started, interval=", interval.String())

	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
			if err := drainOnce(ctx, pool, emit); err != nil {
				emit("poll relay error: ", err.Error())
			}
		}
	}
}

func drainOnce(ctx context.Context, pool *pgxpool.Pool, emit func(...any) (int, error)) error {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, aggregate_id, event_type, payload, created_at
		FROM outbox
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT 200
		FOR UPDATE SKIP LOCKED`)
	if err != nil {
		return err
	}
	var events []Event
	for rows.Next() {
		var ev Event
		var aggStr string
		if err := rows.Scan(&ev.ID, &aggStr, &ev.EventType, &ev.Payload, &ev.CreatedAt); err != nil {
			rows.Close()
			return err
		}
		ev.AggregateID = aggStr
		events = append(events, ev)
	}
	rows.Close()
	if len(events) == 0 {
		return nil
	}

	for _, ev := range events {
		emit(fmt.Sprintf("relay event id=%d type=%s aggregate=%s payload_bytes=%d",
			ev.ID, ev.EventType, ev.AggregateID, len(ev.Payload)))
	}

	ids := make([]int64, len(events))
	for i, ev := range events {
		ids[i] = ev.ID
	}
	if _, err := tx.Exec(ctx,
		`UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[]) AND published_at IS NULL`,
		ids); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
