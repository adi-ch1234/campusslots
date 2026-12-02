package repository

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/adi-ch1234/campusslots/internal/database"
	"github.com/adi-ch1234/campusslots/internal/domain"
)

// setupTestDB connects to PostgreSQL using TEST_DATABASE_URL.
// If the variable is unset, the test is skipped cleanly so `go test ./...`
// remains fast and works without Docker running.
func setupTestDB(t *testing.T) *pgxpool.Pool {
	t.Helper()

	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("skipping integration test: set TEST_DATABASE_URL to run against PostgreSQL")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := database.NewPostgresPool(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to test postgres: %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	return pool
}

// createTestWorkshop inserts an isolated workshop for a single test and registers
// automatic cleanup of its registrations and the workshop row when the test finishes.
func createTestWorkshop(t *testing.T, pool *pgxpool.Pool, title string, capacity int) domain.Workshop {
	t.Helper()

	repo := NewWorkshopRepository(pool)
	w, err := repo.Create(context.Background(), domain.CreateWorkshopInput{
		Title:    title,
		Location: "Integration Test Lab",
		StartsAt: time.Now().UTC().Add(24 * time.Hour),
		Capacity: capacity,
		Status:   domain.WorkshopStatusOpen,
	})
	if err != nil {
		t.Fatalf("create test workshop: %v", err)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Delete outbox rows BEFORE deleting registrations, since we match via registrations.id.
		_, _ = pool.Exec(ctx, `
			DELETE FROM outbox_events
			WHERE aggregate_type = $1
			  AND aggregate_id IN (SELECT id FROM registrations WHERE workshop_id = $2)
		`, domain.AggregateTypeRegistration, w.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM registrations WHERE workshop_id = $1`, w.ID)
		_, _ = pool.Exec(ctx, `DELETE FROM workshops WHERE id = $1`, w.ID)
	})

	return w
}

// createTestStudents inserts count distinct students into the students table
// (using the display_name column) and registers automatic cleanup when the test finishes.
func createTestStudents(t *testing.T, pool *pgxpool.Pool, count int) []int64 {
	t.Helper()

	ids := make([]int64, 0, count)
	runTag := time.Now().UnixNano()

	for i := 0; i < count; i++ {
		var id int64
		displayName := fmt.Sprintf("Test Student %d (%d)", i+1, runTag)

		err := pool.QueryRow(
			context.Background(),
			`INSERT INTO students (display_name) VALUES ($1) RETURNING id`,
			displayName,
		).Scan(&id)
		if err != nil {
			t.Fatalf("insert test student %d: %v", i+1, err)
		}
		ids = append(ids, id)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		// Delete outbox rows BEFORE deleting registrations, since we match via registrations.id.
		if _, err := pool.Exec(ctx, `
			DELETE FROM outbox_events
			WHERE aggregate_type = $1
			  AND aggregate_id IN (SELECT id FROM registrations WHERE student_id = ANY($2))
		`, domain.AggregateTypeRegistration, ids); err != nil {
			t.Errorf("cleanup outbox_events for test students: %v", err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM registrations WHERE student_id = ANY($1)`, ids); err != nil {
			t.Errorf("cleanup registrations for test students: %v", err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM students WHERE id = ANY($1)`, ids); err != nil {
			t.Errorf("cleanup test students: %v", err)
		}
	})
	return ids
}

// cleanupIdempotencyKey deletes a test idempotency key after the test completes.
func cleanupIdempotencyKey(t *testing.T, pool *pgxpool.Pool, key string) {
	t.Helper()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = pool.Exec(ctx, `DELETE FROM idempotency_keys WHERE key = $1`, key)
	})
}

// assertWorkshopInvariant queries PostgreSQL directly to verify:
// 1. available_seats equals expectedAvailable
// 2. count of ACTIVE registrations equals expectedActive
// 3. available_seats + active_count == capacity
func assertWorkshopInvariant(t *testing.T, pool *pgxpool.Pool, workshopID int64, expectedCapacity, expectedAvailable, expectedActive int) {
	t.Helper()

	var capacity, available, activeCount int
	const query = `
		SELECT
			w.capacity,
			w.available_seats,
			COUNT(r.id) FILTER (WHERE r.status = 'ACTIVE')
		FROM workshops w
		LEFT JOIN registrations r ON r.workshop_id = w.id
		WHERE w.id = $1
		GROUP BY w.id
	`

	if err := pool.QueryRow(context.Background(), query, workshopID).Scan(&capacity, &available, &activeCount); err != nil {
		t.Fatalf("query workshop %d invariant: %v", workshopID, err)
	}

	if capacity != expectedCapacity {
		t.Errorf("capacity: want %d, got %d", expectedCapacity, capacity)
	}
	if available != expectedAvailable {
		t.Errorf("available_seats: want %d, got %d", expectedAvailable, available)
	}
	if activeCount != expectedActive {
		t.Errorf("active registrations: want %d, got %d", expectedActive, activeCount)
	}
	if available+activeCount != capacity {
		t.Errorf("INVARIANT BROKEN: available(%d) + active(%d) != capacity(%d)", available, activeCount, capacity)
	}
}

func TestRegistrationRepo_ConcurrentSeatContention(t *testing.T) {
	pool := setupTestDB(t)
	regRepo := NewRegistrationRepository(pool)

	const (
		seatCapacity  = 10
		totalStudents = 50
	)

	workshop := createTestWorkshop(t, pool, "Concurrency Rush Workshop", seatCapacity)
	studentIDs := createTestStudents(t, pool, totalStudents)

	type attemptResult struct {
		reg     domain.Registration
		created bool
		err     error
	}

	results := make([]attemptResult, totalStudents)
	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup

	ready.Add(totalStudents)
	done.Add(totalStudents)

	for i, studentID := range studentIDs {
		go func(idx int, sID int64) {
			defer done.Done()
			ready.Done() // Signal this goroutine is spawned and at the starting line.
			<-start      // Wait until ALL 50 goroutines are released simultaneously.

			reg, created, err := regRepo.Register(context.Background(), domain.RegisterInput{
				StudentID:  sID,
				WorkshopID: workshop.ID,
			})
			results[idx] = attemptResult{reg: reg, created: created, err: err}
		}(i, studentID)
	}

	ready.Wait() // Guarantee all 50 goroutines are queued at <-start.
	close(start) // Fire the starting gun!
	done.Wait()  // Wait for all 50 transactions to finish.

	var succeeded, fullCount int
	for i, res := range results {
		switch {
		case res.err == nil:
			if !res.created {
				t.Errorf("attempt %d: expected created=true for fresh registration", i)
			}
			succeeded++
		case errors.Is(res.err, domain.ErrWorkshopFull):
			fullCount++
		default:
			t.Errorf("attempt %d: unexpected error: %v", i, res.err)
		}
	}

	if succeeded != seatCapacity {
		t.Fatalf("expected exactly %d registrations to succeed, got %d", seatCapacity, succeeded)
	}
	if fullCount != totalStudents-seatCapacity {
		t.Fatalf("expected exactly %d WORKSHOP_FULL errors, got %d", totalStudents-seatCapacity, fullCount)
	}

	assertWorkshopInvariant(t, pool, workshop.ID, seatCapacity, 0, seatCapacity)
}

func TestRegistrationRepo_ConcurrentDuplicateRegistration(t *testing.T) {
	pool := setupTestDB(t)
	regRepo := NewRegistrationRepository(pool)

	const (
		seatCapacity = 5
		attempts     = 10
	)

	workshop := createTestWorkshop(t, pool, "Duplicate Click Workshop", seatCapacity)
	studentID := createTestStudents(t, pool, 1)[0]

	type attemptResult struct {
		created bool
		err     error
	}

	results := make([]attemptResult, attempts)
	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup

	ready.Add(attempts)
	done.Add(attempts)

	for i := 0; i < attempts; i++ {
		go func(idx int) {
			defer done.Done()
			ready.Done()
			<-start

			_, created, err := regRepo.Register(context.Background(), domain.RegisterInput{
				StudentID:  studentID,
				WorkshopID: workshop.ID,
			})
			results[idx] = attemptResult{created: created, err: err}
		}(i)
	}

	ready.Wait()
	close(start)
	done.Wait()

	var succeeded, alreadyRegCount int
	for i, res := range results {
		switch {
		case res.err == nil:
			if !res.created {
				t.Errorf("attempt %d: expected created=true", i)
			}
			succeeded++
		case errors.Is(res.err, domain.ErrAlreadyRegistered):
			alreadyRegCount++
		default:
			t.Errorf("attempt %d: unexpected error: %v", i, res.err)
		}
	}

	if succeeded != 1 {
		t.Fatalf("expected strictly 1 registration to succeed, got %d", succeeded)
	}
	if alreadyRegCount != attempts-1 {
		t.Fatalf("expected %d ALREADY_REGISTERED errors, got %d", attempts-1, alreadyRegCount)
	}

	// Proves the 9 rolled-back transactions did NOT leak a single seat.
	assertWorkshopInvariant(t, pool, workshop.ID, seatCapacity, seatCapacity-1, 1)
}

func TestRegistrationRepo_ConcurrentIdempotencyReplayAndConflict(t *testing.T) {
	pool := setupTestDB(t)
	regRepo := NewRegistrationRepository(pool)

	const (
		seatCapacity = 5
		attempts     = 10
	)

	workshop := createTestWorkshop(t, pool, "Idempotency Race Workshop", seatCapacity)
	students := createTestStudents(t, pool, 2)
	studentA, studentB := students[0], students[1]

	idemKey := fmt.Sprintf("test-idem-%d", time.Now().UnixNano())
	cleanupIdempotencyKey(t, pool, idemKey)

	type attemptResult struct {
		reg     domain.Registration
		created bool
		err     error
	}

	results := make([]attemptResult, attempts)
	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup

	ready.Add(attempts)
	done.Add(attempts)

	for i := 0; i < attempts; i++ {
		go func(idx int) {
			defer done.Done()
			ready.Done()
			<-start

			reg, created, err := regRepo.Register(context.Background(), domain.RegisterInput{
				StudentID:      studentA,
				WorkshopID:     workshop.ID,
				IdempotencyKey: idemKey,
			})
			results[idx] = attemptResult{reg: reg, created: created, err: err}
		}(i)
	}

	ready.Wait()
	close(start)
	done.Wait()

	var createdCount int
	var expectedRegID int64

	for i, res := range results {
		if res.err != nil {
			t.Fatalf("attempt %d: unexpected error on idempotent retry: %v", i, res.err)
		}
		if res.reg.ID <= 0 {
			t.Fatalf("attempt %d: expected valid registration_id, got %d", i, res.reg.ID)
		}
		if expectedRegID == 0 {
			expectedRegID = res.reg.ID
		} else if res.reg.ID != expectedRegID {
			t.Fatalf("attempt %d: got different registration_id %d (expected %d)", i, res.reg.ID, expectedRegID)
		}
		if res.created {
			createdCount++
		}
	}

	if createdCount != 1 {
		t.Fatalf("expected strictly 1 attempt to report created=true, got %d", createdCount)
	}

	// Reusing the SAME key with a DIFFERENT student must return ErrIdempotencyConflict.
	_, _, err := regRepo.Register(context.Background(), domain.RegisterInput{
		StudentID:      studentB,
		WorkshopID:     workshop.ID,
		IdempotencyKey: idemKey,
	})
	if !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict when reusing key for different student, got %v", err)
	}

	assertWorkshopInvariant(t, pool, workshop.ID, seatCapacity, seatCapacity-1, 1)
}

func TestRegistrationRepo_ConcurrentCancellation(t *testing.T) {
	pool := setupTestDB(t)
	regRepo := NewRegistrationRepository(pool)

	// Capacity=1 intentionally tests the exact boundary where a buggy double-increment
	// would violate PostgreSQL's CHECK (available_seats <= capacity) constraint!
	const (
		seatCapacity = 1
		attempts     = 20
	)

	workshop := createTestWorkshop(t, pool, "Concurrent Cancel Workshop", seatCapacity)
	studentID := createTestStudents(t, pool, 1)[0]

	reg, created, err := regRepo.Register(context.Background(), domain.RegisterInput{
		StudentID:  studentID,
		WorkshopID: workshop.ID,
	})
	if err != nil || !created {
		t.Fatalf("setup registration failed: created=%v err=%v", created, err)
	}
	assertWorkshopInvariant(t, pool, workshop.ID, seatCapacity, 0, 1)

	type cancelResult struct {
		reg     domain.Registration
		changed bool
		err     error
	}

	results := make([]cancelResult, attempts)
	start := make(chan struct{})
	var ready sync.WaitGroup
	var done sync.WaitGroup

	ready.Add(attempts)
	done.Add(attempts)

	for i := 0; i < attempts; i++ {
		go func(idx int) {
			defer done.Done()
			ready.Done()
			<-start

			cancelled, changed, err := regRepo.Cancel(context.Background(), reg.ID)
			results[idx] = cancelResult{reg: cancelled, changed: changed, err: err}
		}(i)
	}

	ready.Wait()
	close(start)
	done.Wait()

	var changedCount int
	for i, res := range results {
		if res.err != nil {
			t.Fatalf("cancel attempt %d failed unexpectedly: %v", i, res.err)
		}
		if res.reg.Status != domain.RegistrationStatusCancelled {
			t.Errorf("cancel attempt %d: expected CANCELLED status, got %q", i, res.reg.Status)
		}
		if res.reg.CancelledAt == nil {
			t.Errorf("cancel attempt %d: expected non-nil CancelledAt", i)
		}
		if res.changed {
			changedCount++
		}
	}

	if changedCount != 1 {
		t.Fatalf("expected strictly 1 cancel call to perform the transition (changed=true), got %d", changedCount)
	}

	// Proves available_seats returned to 1 and was NEVER inflated to 2 or rejected by CHECK.
	assertWorkshopInvariant(t, pool, workshop.ID, seatCapacity, seatCapacity, 0)
}
func TestRegistrationRepo_OutboxAtomicity(t *testing.T) {
	pool := setupTestDB(t)
	regRepo := NewRegistrationRepository(pool)

	workshop := createTestWorkshop(t, pool, "Outbox Atomicity Workshop", 1)
	students := createTestStudents(t, pool, 2)
	studentA, studentB := students[0], students[1]

	idemKey := fmt.Sprintf("test-outbox-idem-%d", time.Now().UnixNano())
	cleanupIdempotencyKey(t, pool, idemKey)

	// 1. Fresh registration -> must write strictly 1 PENDING registration.created event.
	reg, created, err := regRepo.Register(context.Background(), domain.RegisterInput{
		StudentID:      studentA,
		WorkshopID:     workshop.ID,
		IdempotencyKey: idemKey,
	})
	if err != nil || !created {
		t.Fatalf("expected fresh registration to succeed: created=%v err=%v", created, err)
	}

	// 2. Idempotent replay -> must NOT write a second outbox event.
	replay, created, err := regRepo.Register(context.Background(), domain.RegisterInput{
		StudentID:      studentA,
		WorkshopID:     workshop.ID,
		IdempotencyKey: idemKey,
	})
	if err != nil || created || replay.ID != reg.ID {
		t.Fatalf("expected idempotent replay of reg %d: got id=%d created=%v err=%v", reg.ID, replay.ID, created, err)
	}

	// 3. Failed registration (workshop is now FULL) -> must NOT write any outbox event.
	_, _, err = regRepo.Register(context.Background(), domain.RegisterInput{
		StudentID:  studentB,
		WorkshopID: workshop.ID,
	})
	if !errors.Is(err, domain.ErrWorkshopFull) {
		t.Fatalf("expected ErrWorkshopFull for studentB, got %v", err)
	}

	// 4. First cancellation -> must write strictly 1 PENDING registration.cancelled event.
	_, changed, err := regRepo.Cancel(context.Background(), reg.ID)
	if err != nil || !changed {
		t.Fatalf("expected first cancel to succeed: changed=%v err=%v", changed, err)
	}

	// 5. Repeated cancellation (no-op) -> must NOT write a second cancel event.
	_, changed, err = regRepo.Cancel(context.Background(), reg.ID)
	if err != nil || changed {
		t.Fatalf("expected repeated cancel to be no-op: changed=%v err=%v", changed, err)
	}

	// Verify exact outbox rows stored for this registration in chronological order.
	rows, err := pool.Query(context.Background(), `
		SELECT event_type, status, aggregate_type, aggregate_id
		FROM outbox_events
		WHERE aggregate_type = $1 AND aggregate_id = $2
		ORDER BY id ASC
	`, domain.AggregateTypeRegistration, reg.ID)
	if err != nil {
		t.Fatalf("query outbox_events: %v", err)
	}
	defer rows.Close()

	type outboxRow struct {
		eventType     string
		status        string
		aggregateType string
		aggregateID   int64
	}
	var got []outboxRow
	for rows.Next() {
		var row outboxRow
		if err := rows.Scan(&row.eventType, &row.status, &row.aggregateType, &row.aggregateID); err != nil {
			t.Fatalf("scan outbox row: %v", err)
		}
		got = append(got, row)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate outbox rows: %v", err)
	}

	if len(got) != 2 {
		t.Fatalf("expected strictly 2 outbox events (created + cancelled), got %d: %+v", len(got), got)
	}
	if got[0].eventType != domain.EventTypeRegistrationCreated || got[0].status != domain.OutboxStatusPending {
		t.Errorf("first event mismatch: %+v", got[0])
	}
	if got[1].eventType != domain.EventTypeRegistrationCancelled || got[1].status != domain.OutboxStatusPending {
		t.Errorf("second event mismatch: %+v", got[1])
	}
}
