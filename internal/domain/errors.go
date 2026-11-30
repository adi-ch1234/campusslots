package domain

import "errors"

// Sentinel errors represent known business failures shared across layers.
// Handlers translate these into stable HTTP status codes and JSON error codes.
var (
	ErrWorkshopNotFound     = errors.New("workshop not found")
	ErrWorkshopFull         = errors.New("workshop is full")
	ErrWorkshopClosed       = errors.New("workshop is closed")
	ErrAlreadyRegistered    = errors.New("student is already registered for this workshop")
	ErrStudentNotFound      = errors.New("student not found")
	ErrRegistrationNotFound = errors.New("registration not found")
	ErrIdempotencyConflict  = errors.New("idempotency key reused with different request payload")
	ErrInvalidInput         = errors.New("invalid input")
)

// ValidationError carries a human-readable validation reason while still
// matching ErrInvalidInput via errors.Is().
type ValidationError struct {
	Message string
}

func (e ValidationError) Error() string {
	return e.Message
}

func (e ValidationError) Unwrap() error {
	return ErrInvalidInput
}
