package repository

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"time"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

const (
	pgErrUniqueViolation     = "23505"
	pgErrForeignKeyViolation = "23503"
)

// RegistrationRepository handles transactional seat allocation, idempotency records,
// and registration lifecycle queries.
type RegistrationRepository struct {
	pool *pgxpool.Pool
}

func NewRegistrationRepository(pool *pgxpool.Pool) *RegistrationRepository {
	return &RegistrationRepository{pool: pool}
}

// Register atomically claims one seat, inserts an ACTIVE registration, and stores
// the idempotency record (if IdempotencyKey is provided) inside one PostgreSQL transaction.
// The boolean return value is true when a new registration was created, and false on replay.
func (r *RegistrationRepository) Register(ctx context.Context, input domain.RegisterInput) (domain.Registration, bool, error) {
	var reqHash string
	if input.IdempotencyKey != "" {
		reqHash = hashRegisterRequest(input.StudentID, input.WorkshopID)

		// Fast path: check if this idempotency key already completed previously.
		existing, found, err := r.lookupIdempotencyKey(ctx, input.IdempotencyKey, reqHash)
		if err != nil {
			return domain.Registration{}, false, err
		}
		if found {
			return existing, false, nil
		}
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.Registration{}, false, fmt.Errorf("begin registration tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Step 1: Lock the workshop row and claim 1 seat atomically.
	const claimSeatQuery = `
		UPDATE workshops
		SET available_seats = available_seats - 1
		WHERE id = $1
		  AND status = 'OPEN'
		  AND available_seats > 0
		RETURNING available_seats
	`

	var remainingSeats int
	err = tx.QueryRow(ctx, claimSeatQuery, input.WorkshopID).Scan(&remainingSeats)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			_ = tx.Rollback(ctx)
			if input.IdempotencyKey != "" {
				if existing, found, lookupErr := r.lookupIdempotencyKey(ctx, input.IdempotencyKey, reqHash); lookupErr != nil || found {
					return existing, false, lookupErr
				}
			}
			return domain.Registration{}, false, r.classifyClaimFailure(ctx, input.WorkshopID)
		}
		return domain.Registration{}, false, fmt.Errorf("claim seat for workshop %d: %w", input.WorkshopID, err)
	}

	// Step 2: Insert the active registration.
	const insertRegQuery = `
		INSERT INTO registrations (workshop_id, student_id, status)
		VALUES ($1, $2, 'ACTIVE')
		RETURNING id, workshop_id, student_id, status, created_at, cancelled_at
	`

	var reg domain.Registration
	err = tx.QueryRow(ctx, insertRegQuery, input.WorkshopID, input.StudentID).Scan(
		&reg.ID,
		&reg.WorkshopID,
		&reg.StudentID,
		&reg.Status,
		&reg.CreatedAt,
		&reg.CancelledAt,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) {
			if pgErr.Code == pgErrUniqueViolation && pgErr.ConstraintName == "uq_registrations_active_student_workshop" {
				// If an Idempotency-Key was supplied and another identical request just committed
				// milliseconds ago, return that stored idempotent response instead of ALREADY_REGISTERED.
				if input.IdempotencyKey != "" {
					_ = tx.Rollback(ctx)
					if existing, found, lookupErr := r.lookupIdempotencyKey(ctx, input.IdempotencyKey, reqHash); lookupErr != nil || found {
						return existing, false, lookupErr
					}
				}
				return domain.Registration{}, false, domain.ErrAlreadyRegistered
			}
			if pgErr.Code == pgErrForeignKeyViolation {
				return domain.Registration{}, false, domain.ErrStudentNotFound
			}
		}
		return domain.Registration{}, false, fmt.Errorf("insert registration: %w", err)
	}

	// Step 3: Persist the idempotency record inside the SAME transaction.
	if input.IdempotencyKey != "" {
		respBytes, err := json.Marshal(reg)
		if err != nil {
			return domain.Registration{}, false, fmt.Errorf("marshal registration for idempotency: %w", err)
		}

		const insertIdemQuery = `
			INSERT INTO idempotency_keys (key, request_hash, response_status, response_body)
			VALUES ($1, $2, 201, $3)
		`
		if _, err := tx.Exec(ctx, insertIdemQuery, input.IdempotencyKey, reqHash, respBytes); err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == pgErrUniqueViolation {
				// Another request raced with the exact same Idempotency-Key; roll back our duplicate
				// seat claim and resolve against the winner's committed record.
				_ = tx.Rollback(ctx)
				existing, found, lookupErr := r.lookupIdempotencyKey(ctx, input.IdempotencyKey, reqHash)
				if lookupErr != nil {
					return domain.Registration{}, false, lookupErr
				}
				if found {
					return existing, false, nil
				}
			}
			return domain.Registration{}, false, fmt.Errorf("insert idempotency key: %w", err)
		}
	}

	// Step 4: Record the registration.created event inside the SAME transaction.
	if err := insertRegistrationOutboxEvent(ctx, tx, domain.EventTypeRegistrationCreated, reg); err != nil {
		return domain.Registration{}, false, err
	}

	// Step 5: Commit seat decrement, registration, idempotency key, and outbox event atomically.
	if err := tx.Commit(ctx); err != nil {
		return domain.Registration{}, false, fmt.Errorf("commit registration tx: %w", err)
	}
	return reg, true, nil
}

// Cancel transitions an ACTIVE registration to CANCELLED and releases 1 seat.
// Repeated cancellations on an already-CANCELLED registration are safe no-ops.
// Returns (registration, changed, error).
func (r *RegistrationRepository) Cancel(ctx context.Context, registrationID int64) (domain.Registration, bool, error) {
	// Step 1: Non-locking read to verify existence and skip locking if already CANCELLED.
	current, err := r.GetByID(ctx, registrationID)
	if err != nil {
		return domain.Registration{}, false, err
	}
	if current.Status == domain.RegistrationStatusCancelled {
		return current, false, nil
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.Registration{}, false, fmt.Errorf("begin cancel tx: %w", err)
	}
	defer tx.Rollback(ctx)

	// Step 2: Lock workshops FIRST (same lock order as Register) using FOR UPDATE.
	// This prevents deadlocks without modifying available_seats prematurely.
	var lockedWorkshopID int64
	if err := tx.QueryRow(ctx, `SELECT id FROM workshops WHERE id = $1 FOR UPDATE`, current.WorkshopID).Scan(&lockedWorkshopID); err != nil {
		return domain.Registration{}, false, fmt.Errorf("lock workshop %d for cancel: %w", current.WorkshopID, err)
	}

	// Step 3: Atomically transition ACTIVE -> CANCELLED. Concurrent losers match 0 rows
	// (pgx.ErrNoRows) and roll back cleanly without ever touching available_seats.
	const cancelRegQuery = `
		UPDATE registrations
		SET status = 'CANCELLED',
		    cancelled_at = NOW()
		WHERE id = $1
		  AND status = 'ACTIVE'
		RETURNING id, workshop_id, student_id, status, created_at, cancelled_at
	`

	var updated domain.Registration
	err = tx.QueryRow(ctx, cancelRegQuery, registrationID).Scan(
		&updated.ID,
		&updated.WorkshopID,
		&updated.StudentID,
		&updated.Status,
		&updated.CreatedAt,
		&updated.CancelledAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			_ = tx.Rollback(ctx)
			latest, fetchErr := r.GetByID(ctx, registrationID)
			if fetchErr != nil {
				return domain.Registration{}, false, fetchErr
			}
			return latest, false, nil
		}
		return domain.Registration{}, false, fmt.Errorf("cancel registration %d: %w", registrationID, err)
	}

	// Step 4: Increment available_seats ONLY AFTER Step 3 confirmed we won the transition.
	const releaseSeatQuery = `
		UPDATE workshops
		SET available_seats = available_seats + 1
		WHERE id = $1
	`
	if _, err := tx.Exec(ctx, releaseSeatQuery, current.WorkshopID); err != nil {
		return domain.Registration{}, false, fmt.Errorf("release seat for workshop %d: %w", current.WorkshopID, err)
	}

	// Step 5: Record the registration.cancelled event inside the SAME transaction.
	if err := insertRegistrationOutboxEvent(ctx, tx, domain.EventTypeRegistrationCancelled, updated); err != nil {
		return domain.Registration{}, false, err
	}

	// Step 6: Commit registration cancellation, seat release, and outbox event atomically.
	if err := tx.Commit(ctx); err != nil {
		return domain.Registration{}, false, fmt.Errorf("commit cancel tx: %w", err)
	}

	return updated, true, nil
}

// GetByID fetches a single registration by primary key.
func (r *RegistrationRepository) GetByID(ctx context.Context, id int64) (domain.Registration, error) {
	const query = `
		SELECT id, workshop_id, student_id, status, created_at, cancelled_at
		FROM registrations
		WHERE id = $1
	`

	var reg domain.Registration
	err := r.pool.QueryRow(ctx, query, id).Scan(
		&reg.ID,
		&reg.WorkshopID,
		&reg.StudentID,
		&reg.Status,
		&reg.CreatedAt,
		&reg.CancelledAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Registration{}, domain.ErrRegistrationNotFound
		}
		return domain.Registration{}, fmt.Errorf("query registration %d: %w", id, err)
	}

	return reg, nil
}

// ListByStudentID returns all registrations (active and cancelled) for a student.
func (r *RegistrationRepository) ListByStudentID(ctx context.Context, studentID int64) ([]domain.Registration, error) {
	var studentExists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM students WHERE id = $1)`, studentID).Scan(&studentExists); err != nil {
		return nil, fmt.Errorf("check student %d exists: %w", studentID, err)
	}
	if !studentExists {
		return nil, domain.ErrStudentNotFound
	}

	const query = `
		SELECT id, workshop_id, student_id, status, created_at, cancelled_at
		FROM registrations
		WHERE student_id = $1
		ORDER BY created_at DESC, id DESC
	`

	rows, err := r.pool.Query(ctx, query, studentID)
	if err != nil {
		return nil, fmt.Errorf("query registrations for student %d: %w", studentID, err)
	}
	defer rows.Close()

	regs := make([]domain.Registration, 0)
	for rows.Next() {
		var reg domain.Registration
		if err := rows.Scan(
			&reg.ID,
			&reg.WorkshopID,
			&reg.StudentID,
			&reg.Status,
			&reg.CreatedAt,
			&reg.CancelledAt,
		); err != nil {
			return nil, fmt.Errorf("scan registration row: %w", err)
		}
		regs = append(regs, reg)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate registration rows: %w", err)
	}

	return regs, nil
}

func (r *RegistrationRepository) lookupIdempotencyKey(ctx context.Context, key, expectedHash string) (domain.Registration, bool, error) {
	const query = `
		SELECT request_hash, response_body
		FROM idempotency_keys
		WHERE key = $1
	`

	var storedHash string
	var respBody []byte
	err := r.pool.QueryRow(ctx, query, key).Scan(&storedHash, &respBody)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Registration{}, false, nil
		}
		return domain.Registration{}, false, fmt.Errorf("lookup idempotency key: %w", err)
	}

	if storedHash != expectedHash {
		return domain.Registration{}, false, domain.ErrIdempotencyConflict
	}

	var reg domain.Registration
	if err := json.Unmarshal(respBody, &reg); err != nil {
		return domain.Registration{}, false, fmt.Errorf("unmarshal stored idempotent response: %w", err)
	}

	return reg, true, nil
}

func (r *RegistrationRepository) classifyClaimFailure(ctx context.Context, workshopID int64) error {
	const checkQuery = `
		SELECT status, available_seats
		FROM workshops
		WHERE id = $1
	`

	var status string
	var available int
	err := r.pool.QueryRow(ctx, checkQuery, workshopID).Scan(&status, &available)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ErrWorkshopNotFound
		}
		return fmt.Errorf("check workshop %d after failed claim: %w", workshopID, err)
	}

	if status != domain.WorkshopStatusOpen {
		return domain.ErrWorkshopClosed
	}

	return domain.ErrWorkshopFull
}

func hashRegisterRequest(studentID, workshopID int64) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("student:%d|workshop:%d", studentID, workshopID)))
	return hex.EncodeToString(sum[:])
}
func insertRegistrationOutboxEvent(ctx context.Context, tx pgx.Tx, eventType string, reg domain.Registration) error {
	occurredAt := reg.CreatedAt
	if eventType == domain.EventTypeRegistrationCancelled && reg.CancelledAt != nil {
		occurredAt = *reg.CancelledAt
	} else if occurredAt.IsZero() {
		occurredAt = time.Now().UTC()
	}

	payload := domain.RegistrationEventPayload{
		EventVersion:   1,
		RegistrationID: reg.ID,
		WorkshopID:     reg.WorkshopID,
		StudentID:      reg.StudentID,
		Status:         reg.Status,
		OccurredAt:     occurredAt,
		CancelledAt:    reg.CancelledAt,
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal %s outbox payload: %w", eventType, err)
	}

	const insertOutboxQuery = `
		INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, $2, $3, $4)
	`
	if _, err := tx.Exec(ctx, insertOutboxQuery,
		domain.AggregateTypeRegistration,
		reg.ID,
		eventType,
		payloadBytes,
	); err != nil {
		return fmt.Errorf("insert %s outbox event: %w", eventType, err)
	}

	return nil
}
