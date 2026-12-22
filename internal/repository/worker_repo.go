package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

// WorkerRepository handles atomic event deduplication and downstream worker side effects.
type WorkerRepository struct {
	pool *pgxpool.Pool
}

func NewWorkerRepository(pool *pgxpool.Pool) *WorkerRepository {
	return &WorkerRepository{pool: pool}
}

// ProcessRegistrationEvent atomically records event_id in processed_events and writes
// the corresponding notification log entry inside one PostgreSQL transaction.
//
// Returns (true, nil) when the event was processed for the first time,
// and (false, nil) when the event was already processed (safe duplicate skip).
func (r *WorkerRepository) ProcessRegistrationEvent(
	ctx context.Context,
	consumerGroup string,
	eventID string,
	eventType string,
	payload domain.RegistrationEventPayload,
) (bool, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin worker tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Step 1: Claim this (consumer_group, event_id) pair atomically.
	// If two workers race on the exact same duplicate event simultaneously, PostgreSQL's
	// unique index blocks the second transaction until the first commits; the loser then
	// hits ON CONFLICT DO NOTHING and gets RowsAffected() == 0.
	const insertProcessedQuery = `
		INSERT INTO processed_events (consumer_group, event_id, event_type)
		VALUES ($1, $2::uuid, $3)
		ON CONFLICT (consumer_group, event_id) DO NOTHING
	`

	tag, err := tx.Exec(ctx, insertProcessedQuery, consumerGroup, eventID, eventType)
	if err != nil {
		return false, fmt.Errorf("insert processed event %s: %w", eventID, err)
	}
	if tag.RowsAffected() == 0 {
		// Duplicate delivery — skip side effect cleanly without error.
		return false, nil
	}

	// Step 2: Execute the downstream side effect inside the SAME transaction.
	message := buildNotificationMessage(eventType, payload)

	const insertNotificationQuery = `
		INSERT INTO notification_logs (
			event_id,
			registration_id,
			workshop_id,
			student_id,
			event_type,
			message
		)
		VALUES ($1::uuid, $2, $3, $4, $5, $6)
	`

	if _, err := tx.Exec(ctx, insertNotificationQuery,
		eventID,
		payload.RegistrationID,
		payload.WorkshopID,
		payload.StudentID,
		eventType,
		message,
	); err != nil {
		return false, fmt.Errorf("insert notification log for event %s: %w", eventID, err)
	}

	// Step 3: Commit deduplication record + notification atomically.
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit worker tx for event %s: %w", eventID, err)
	}

	return true, nil
}

func buildNotificationMessage(eventType string, payload domain.RegistrationEventPayload) string {
	switch eventType {
	case domain.EventTypeRegistrationCreated:
		return fmt.Sprintf(
			"Confirmed: student %d registered for workshop %d (registration #%d)",
			payload.StudentID, payload.WorkshopID, payload.RegistrationID,
		)
	case domain.EventTypeRegistrationCancelled:
		return fmt.Sprintf(
			"Cancelled: student %d cancelled registration #%d for workshop %d",
			payload.StudentID, payload.RegistrationID, payload.WorkshopID,
		)
	default:
		return fmt.Sprintf(
			"Event %s recorded for registration #%d (student %d, workshop %d)",
			eventType, payload.RegistrationID, payload.StudentID, payload.WorkshopID,
		)
	}
}
