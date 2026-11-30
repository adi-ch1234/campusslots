package domain

import "time"

const (
	RegistrationStatusActive    = "ACTIVE"
	RegistrationStatusCancelled = "CANCELLED"
)

// Registration represents a student's seat claim for a workshop.
type Registration struct {
	ID          int64      `json:"registration_id"`
	WorkshopID  int64      `json:"workshop_id"`
	StudentID   int64      `json:"student_id"`
	Status      string     `json:"status"`
	CreatedAt   time.Time  `json:"created_at"`
	CancelledAt *time.Time `json:"cancelled_at,omitempty"`
}

// RegisterInput holds the fields required to attempt a workshop registration.
type RegisterInput struct {
	StudentID      int64
	WorkshopID     int64
	IdempotencyKey string
}
