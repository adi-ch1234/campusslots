package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

const (
	pgErrUniqueViolation     = "23505"
	pgErrForeignKeyViolation = "23503"
)

type RegistrationRepository struct {
	pool *pgxpool.Pool
}

func NewRegistrationRepository(pool *pgxpool.Pool) *RegistrationRepository {
	return &RegistrationRepository{pool: pool}
}
func (r *RegistrationRepository) Register(ctx context.Context, input domain.RegisterInput) (domain.Registration, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return domain.Registration{}, fmt.Errorf("begin registration tx: %w", err)
	}
	defer tx.Rollback(ctx)
	const claimSeatQuery = `
	UPDATE workshops
	SET available_seats = available_seats -1
	WHERE id = $1
	AND status = 'OPEN'
	AND available_seats >0
	RETURNING available_seats
	`
	var remainingSeats int
	err = tx.QueryRow(ctx, claimSeatQuery, input.WorkshopID).Scan(&remainingSeats)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Registration{}, r.classifyClaimFailure(ctx, tx, input.WorkshopID)
		}
		return domain.Registration{}, fmt.Errorf("claim seat for workshop %d: %w", input.WorkshopID, err)
	}
	//Recording the active registration
	const insertRegQuery = `
	INSERT INTO registrations (workshop_id,student_id,status)
	VALUES ($1,$2,'ACTIVE')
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
				return domain.Registration{}, domain.ErrAlreadyRegistered
			}
			if pgErr.Code == pgErrForeignKeyViolation {
				return domain.Registration{}, domain.ErrStudentNotFound
			}
		}
		return domain.Registration{}, fmt.Errorf("insert registration: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return domain.Registration{}, fmt.Errorf("commit registration tx: %w", err)
	}

	return reg, nil
}
func (r *RegistrationRepository) classifyClaimFailure(ctx context.Context, tx pgx.Tx, workshopID int64) error {
	const checkQuery = `
		SELECT status, available_seats
		FROM workshops
		WHERE id = $1
	`
	var status string
	var available int
	if err := tx.QueryRow(ctx, checkQuery, workshopID).Scan(&status, &available); err != nil {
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
