package service

import (
	"context"
	"strings"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

type RegistrationRepository interface {
	Register(ctx context.Context, input domain.RegisterInput) (domain.Registration, bool, error)
	Cancel(ctx context.Context, registrationID int64) (domain.Registration, bool, error)
	ListByStudentID(ctx context.Context, studentID int64) ([]domain.Registration, error)
}

type WorkshopCacheInvalidator interface {
	InvalidateWorkshop(ctx context.Context, workshopID int64)
}

type RegistrationService struct {
	repo        RegistrationRepository
	invalidator WorkshopCacheInvalidator
}

func NewRegistrationService(repo RegistrationRepository, invalidator WorkshopCacheInvalidator) *RegistrationService {
	return &RegistrationService{
		repo:        repo,
		invalidator: invalidator,
	}
}

func (s *RegistrationService) Register(ctx context.Context, input domain.RegisterInput) (domain.Registration, error) {
	if input.StudentID <= 0 {
		return domain.Registration{}, domain.ValidationError{Message: "student_id must be a positive integer"}
	}
	if input.WorkshopID <= 0 {
		return domain.Registration{}, domain.ValidationError{Message: "workshop_id must be a positive integer"}
	}

	input.IdempotencyKey = strings.TrimSpace(input.IdempotencyKey)
	if len(input.IdempotencyKey) > 128 {
		return domain.Registration{}, domain.ValidationError{Message: "Idempotency-Key must not exceed 128 characters"}
	}

	reg, created, err := s.repo.Register(ctx, input)
	if err != nil {
		return domain.Registration{}, err
	}

	// Only evict cached workshop seat counts if a brand-new registration was committed.
	if created && s.invalidator != nil {
		s.invalidator.InvalidateWorkshop(ctx, input.WorkshopID)
	}

	return reg, nil
}

func (s *RegistrationService) Cancel(ctx context.Context, registrationID int64) (domain.Registration, error) {
	if registrationID <= 0 {
		return domain.Registration{}, domain.ValidationError{Message: "registration id must be a positive integer"}
	}

	reg, changed, err := s.repo.Cancel(ctx, registrationID)
	if err != nil {
		return domain.Registration{}, err
	}

	// Only evict cached workshop seat counts if a seat was actually released.
	if changed && s.invalidator != nil {
		s.invalidator.InvalidateWorkshop(ctx, reg.WorkshopID)
	}

	return reg, nil
}

func (s *RegistrationService) ListByStudentID(ctx context.Context, studentID int64) ([]domain.Registration, error) {
	if studentID <= 0 {
		return nil, domain.ValidationError{Message: "student id must be a positive integer"}
	}
	return s.repo.ListByStudentID(ctx, studentID)
}
