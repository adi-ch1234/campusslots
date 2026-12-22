package repository

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

func TestWorkerRepo_IdempotentProcessingAndConcurrency(t *testing.T) {
	pool := setupTestDB(t)
	repo := NewWorkerRepository(pool)
	ctx := context.Background()

	// Ask PostgreSQL for a fresh valid UUID for this isolated test run.
	var eventID string
	if err := pool.QueryRow(ctx, `SELECT gen_random_uuid()::text`).Scan(&eventID); err != nil {
		t.Fatalf("generate test event_id: %v", err)
	}

	const (
		groupA   = "test-notification-worker"
		groupB   = "test-analytics-worker"
		attempts = 10
	)

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM notification_logs WHERE event_id = $1::uuid`, eventID); err != nil {
			t.Errorf("cleanup notification_logs: %v", err)
		}
		if _, err := pool.Exec(cleanupCtx, `DELETE FROM processed_events WHERE event_id = $1::uuid`, eventID); err != nil {
			t.Errorf("cleanup processed_events: %v", err)
		}
	})

	payload := domain.RegistrationEventPayload{
		EventVersion:   1,
		RegistrationID: 4242,
		WorkshopID:     101,
		StudentID:      77,
		Status:         domain.RegistrationStatusActive,
		OccurredAt:     time.Now().UTC(),
	}

	// 1. Fire 10 simultaneous duplicate deliveries of the exact same event_id into groupA.
	type attemptResult struct {
		processed bool
		err       error
	}

	results := make([]attemptResult, attempts)
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(attempts)
	done.Add(attempts)

	for i := 0; i < attempts; i++ {
		go func(idx int) {
			defer done.Done()
			ready.Done()
			<-start

			processed, err := repo.ProcessRegistrationEvent(
				ctx,
				groupA,
				eventID,
				domain.EventTypeRegistrationCreated,
				payload,
			)
			results[idx] = attemptResult{processed: processed, err: err}
		}(i)
	}

	ready.Wait()
	close(start)
	done.Wait()

	var processedCount int
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("attempt %d returned unexpected error: %v", i, res.err)
		}
		if res.processed {
			processedCount++
		}
	}
	if processedCount != 1 {
		t.Fatalf("expected strictly 1 goroutine to process event_id %s, got %d", eventID, processedCount)
	}

	// 2. Sequential replay of the same event_id in groupA must also be skipped cleanly.
	processed, err := repo.ProcessRegistrationEvent(ctx, groupA, eventID, domain.EventTypeRegistrationCreated, payload)
	if err != nil {
		t.Fatalf("sequential duplicate returned error: %v", err)
	}
	if processed {
		t.Fatalf("expected sequential duplicate to return processed=false")
	}

	// Verify strictly 1 notification log exists for this event_id so far.
	var logCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM notification_logs WHERE event_id = $1::uuid`, eventID).Scan(&logCount); err != nil {
		t.Fatalf("count notification_logs: %v", err)
	}
	if logCount != 1 {
		t.Fatalf("expected strictly 1 notification_logs row after 11 deliveries to groupA, got %d", logCount)
	}

	// 3. A DIFFERENT consumer group (groupB) must still be able to process the same event_id independently.
	processedByB, err := repo.ProcessRegistrationEvent(ctx, groupB, eventID, domain.EventTypeRegistrationCreated, payload)
	if err != nil {
		t.Fatalf("groupB processing failed: %v", err)
	}
	if !processedByB {
		t.Fatalf("expected independent consumer group %q to process event_id %s", groupB, eventID)
	}
}
