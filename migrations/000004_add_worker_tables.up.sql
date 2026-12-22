CREATE TABLE processed_events (
    consumer_group TEXT NOT NULL,
    event_id UUID NOT NULL,
    event_type TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (consumer_group, event_id)
);

CREATE TABLE notification_logs (
    id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL,
    registration_id BIGINT NOT NULL,
    workshop_id BIGINT NOT NULL,
    student_id BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    message TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_notification_logs_student_id
        ON notification_logs (student_id, created_at DESC);

CREATE INDEX idx_notification_logs_registration_id
    ON notification_logs (registration_id);