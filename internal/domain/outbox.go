package domain

import "time"

const (
	AggregateTypeRegistration = "registration"

	EventTypeRegistrationCreated   = "registration.created"
	EventTypeRegistrationCancelled = "registration.cancelled"

	OutboxStatusPending   = "PENDING"
	OutboxStatusPublished = "PUBLISHED"
)

// RegistrationEventPayload is the versioned JSON contract stored inside
// outbox_events.payload and published to Apache Kafka.
type RegistrationEventPayload struct {
	EventVersion   int        `json:"event_version"`
	RegistrationID int64      `json:"registration_id"`
	WorkshopID     int64      `json:"workshop_id"`
	StudentID      int64      `json:"student_id"`
	Status         string     `json:"status"`
	OccurredAt     time.Time  `json:"occurred_at"`
	CancelledAt    *time.Time `json:"cancelled_at,omitempty"`
}

// OutboxEvent represents one row in the outbox_events table.
type OutboxEvent struct {
	ID            int64
	EventID       string
	AggregateType string
	AggregateID   int64
	EventType     string
	Payload       []byte
	Status        string
	Attempts      int
	LastError     *string
	CreatedAt     time.Time
	PublishedAt   *time.Time
}
