package service

import (
	"context"

	"github.com/adi-ch1234/campusslots/internal/domain"
)

type WorkshopCacheInvalidator interface {
	InvalidateWorkshop(ctx context.Context, workshopID int64)
}
type RegistrationRepository interface {
	Register(ctx context.Context, input domain.RegisterInput) (domain.Registration, error)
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
	reg, err := s.repo.Register(ctx, input)
	if err != nil {
		return domain.Registration{}, err
	}
	if s.invalidator != nil {
		s.invalidator.InvalidateWorkshop(ctx, input.WorkshopID)
	}
	return reg, nil
}
