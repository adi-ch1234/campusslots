package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

const (
	defaultOutboxBatchSize = 50
	maxOutboxErrorLen      = 1000
)

type OutboxRepository struct {
	pool *pgxpool.Pool
}

func NewOutboxRepository(pool *pgxpool.Pool) *OutboxRepository {
	return &OutboxRepository{pool: pool}
}

func (r *OutboxRepository) FetchPending(ctx context.Context, limit int) ([]domain.OutboxEvent, error) {
	if limit <= 0 {
		limit = defaultOutboxBatchSize
	}

	// This query directly uses our partial index idx_outbox_events_pending (id ASC WHERE status = 'PENDING').
	const query = `
		SELECT
			id,
			event_id::text,
			aggregate_type,
			aggregate_id,
			event_type,
			payload,
			status,
			attempts,
			last_error,
			created_at,
			published_at
		FROM outbox_events
		WHERE status = 'PENDING'
		ORDER BY id ASC
		LIMIT $1
	`

	rows, err := r.pool.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("fetch pending outbox events: %w", err)
	}
	defer rows.Close()

	events := make([]domain.OutboxEvent, 0, limit)
	for rows.Next() {
		var ev domain.OutboxEvent
		if err := rows.Scan(
			&ev.ID,
			&ev.EventID,
			&ev.AggregateType,
			&ev.AggregateID,
			&ev.EventType,
			&ev.Payload,
			&ev.Status,
			&ev.Attempts,
			&ev.LastError,
			&ev.CreatedAt,
			&ev.PublishedAt,
		); err != nil {
			return nil, fmt.Errorf("scan outbox event: %w", err)
		}
		events = append(events, ev)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox events: %w", err)
	}

	return events, nil
}
func (r *OutboxRepository) MarkPublished(ctx context.Context, id int64) error {
	const query = `
		UPDATE outbox_events
		SET status = 'PUBLISHED',
		    published_at = NOW(),
		    last_error = NULL
		WHERE id = $1
		  AND status = 'PENDING'
	`

	if _, err := r.pool.Exec(ctx, query, id); err != nil {
		return fmt.Errorf("mark outbox event %d published: %w", id, err)
	}
	return nil
}
func (r *OutboxRepository) RecordFailure(ctx context.Context, id int64, errMsg string) error {
	if len(errMsg) > maxOutboxErrorLen {
		errMsg = errMsg[:maxOutboxErrorLen]
	}

	const query = `
		UPDATE outbox_events
		SET attempts = attempts + 1,
		    last_error = $2
		WHERE id = $1
		  AND status = 'PENDING'
	`

	if _, err := r.pool.Exec(ctx, query, id, errMsg); err != nil {
		return fmt.Errorf("record failure for outbox event %d: %w", id, err)
	}
	return nil
}
func (r *OutboxRepository) CountPending(ctx context.Context) (int64, error) {
	var count int64
	if err := r.pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'`).Scan(&count); err != nil {
		return 0, fmt.Errorf("count pending outbox events: %w", err)
	}
	return count, nil
}
