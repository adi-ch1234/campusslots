package repository

import (
	"context"
	"testing"
	"time"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

func TestOutboxRepo_Lifecycle(t *testing.T) {
	pool := setupTestDB(t)
	repo := NewOutboxRepository(pool)
	ctx := context.Background()

	// Insert one isolated PENDING test row directly and register automatic cleanup.
	var rowID int64
	err := pool.QueryRow(ctx, `
		INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload)
		VALUES ('test_outbox', 999999, 'test.event', '{"hello":"world"}'::jsonb)
		RETURNING id
	`).Scan(&rowID)
	if err != nil {
		t.Fatalf("insert test outbox row: %v", err)
	}

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM outbox_events WHERE id = $1`, rowID); err != nil {
			t.Errorf("cleanup test outbox row %d: %v", rowID, err)
		}
	})

	// 1. FetchPending must return our new row with status=PENDING and a populated UUID event_id.
	pending, err := repo.FetchPending(ctx, 100)
	if err != nil {
		t.Fatalf("FetchPending failed: %v", err)
	}

	var found *domain.OutboxEvent
	for i := range pending {
		if pending[i].ID == rowID {
			found = &pending[i]
			break
		}
	}
	if found == nil {
		t.Fatalf("expected row %d in FetchPending results", rowID)
	}
	if found.EventID == "" {
		t.Errorf("expected non-empty UUID event_id")
	}
	if found.Status != domain.OutboxStatusPending || found.Attempts != 0 {
		t.Errorf("unexpected initial state: status=%q attempts=%d", found.Status, found.Attempts)
	}

	// 2. RecordFailure must increment attempts to 1, store last_error, and keep status=PENDING.
	if err := repo.RecordFailure(ctx, rowID, "kafka broker unreachable"); err != nil {
		t.Fatalf("RecordFailure failed: %v", err)
	}

	var status string
	var attempts int
	var lastErr *string
	if err := pool.QueryRow(ctx, `SELECT status, attempts, last_error FROM outbox_events WHERE id = $1`, rowID).
		Scan(&status, &attempts, &lastErr); err != nil {
		t.Fatalf("verify after RecordFailure: %v", err)
	}
	if status != domain.OutboxStatusPending || attempts != 1 || lastErr == nil || *lastErr != "kafka broker unreachable" {
		t.Fatalf("unexpected row after RecordFailure: status=%q attempts=%d lastErr=%v", status, attempts, lastErr)
	}

	// 3. CountPending must include at least our row.
	countBefore, err := repo.CountPending(ctx)
	if err != nil {
		t.Fatalf("CountPending failed: %v", err)
	}
	if countBefore < 1 {
		t.Fatalf("expected CountPending >= 1, got %d", countBefore)
	}

	// 4. MarkPublished must flip status to PUBLISHED, stamp published_at, and clear last_error.
	if err := repo.MarkPublished(ctx, rowID); err != nil {
		t.Fatalf("MarkPublished failed: %v", err)
	}

	var publishedAt *time.Time
	if err := pool.QueryRow(ctx, `SELECT status, last_error, published_at FROM outbox_events WHERE id = $1`, rowID).
		Scan(&status, &lastErr, &publishedAt); err != nil {
		t.Fatalf("verify after MarkPublished: %v", err)
	}
	if status != domain.OutboxStatusPublished || lastErr != nil || publishedAt == nil {
		t.Fatalf("unexpected row after MarkPublished: status=%q lastErr=%v publishedAt=%v", status, lastErr, publishedAt)
	}

	// 5. After publishing, CountPending must drop by 1.
	countAfter, err := repo.CountPending(ctx)
	if err != nil {
		t.Fatalf("CountPending after publish failed: %v", err)
	}
	if countAfter != countBefore-1 {
		t.Errorf("expected CountPending to drop from %d to %d, got %d", countBefore, countBefore-1, countAfter)
	}
}
