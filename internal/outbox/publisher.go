package outbox

import (
	"context"
	"github.com/adi-ch1234/campusslots/internal/domain"
	"github.com/adi-ch1234/campusslots/internal/telemetry"
	"log/slog"
	"strconv"
	"time"
)

type OutboxStore interface {
	FetchPending(ctx context.Context, limit int) ([]domain.OutboxEvent, error)
	MarkPublished(ctx context.Context, id int64) error
	RecordFailure(ctx context.Context, id int64, errMsg string) error
	CountPending(ctx context.Context) (int64, error)
}

type EventProducer interface {
	Publish(ctx context.Context, topic string, key, value []byte, headers map[string]string) error
}

type Publisher struct {
	store        OutboxStore
	producer     EventProducer
	topic        string
	pollInterval time.Duration
	batchSize    int
	logger       *slog.Logger
	metrics      *telemetry.APIMetrics
}

func NewPublisher(
	store OutboxStore,
	producer EventProducer,
	topic string,
	pollInterval time.Duration,
	batchSize int,
	logger *slog.Logger,
	metrics *telemetry.APIMetrics,
) *Publisher {
	if pollInterval <= 0 {
		pollInterval = time.Second
	}
	if batchSize <= 0 {
		batchSize = 50
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Publisher{
		store:        store,
		producer:     producer,
		topic:        topic,
		pollInterval: pollInterval,
		batchSize:    batchSize,
		logger:       logger,
		metrics:      metrics,
	}
}

func (p *Publisher) Run(ctx context.Context) {
	p.logger.Info("outbox publisher started",
		"topic", p.topic,
		"poll_interval", p.pollInterval.String(),
		"batch_size", p.batchSize,
	)

	// Drain any backlog immediately on startup without waiting for the first tick.
	p.publishBatch(ctx)

	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			p.logger.Info("outbox publisher stopped")
			return
		case <-ticker.C:
			p.publishBatch(ctx)
		}
	}
}

func (p *Publisher) publishBatch(ctx context.Context) {
	events, err := p.store.FetchPending(ctx, p.batchSize)
	if err != nil {
		if ctx.Err() != nil {
			return
		}
		p.logger.Error("failed to fetch pending outbox events", "error", err)
		return
	}
	// Fast path: table has no pending rows — update gauge without running COUNT(*).
	if len(events) == 0 {
		p.setPendingGauge(0)
		return
	}
	defer p.refreshPendingGauge(ctx)
	for _, ev := range events {
		if ctx.Err() != nil {
			return
		}

		key := []byte(strconv.FormatInt(ev.AggregateID, 10))
		headers := map[string]string{
			"event_id":       ev.EventID,
			"event_type":     ev.EventType,
			"aggregate_type": ev.AggregateType,
			"aggregate_id":   strconv.FormatInt(ev.AggregateID, 10),
		}

		if err := p.producer.Publish(ctx, p.topic, key, ev.Payload, headers); err != nil {
			if ctx.Err() != nil {
				return
			}
			p.incFailure(ev.EventType)
			p.logger.Warn("failed to publish outbox event to kafka",
				"outbox_id", ev.ID,
				"event_id", ev.EventID,
				"event_type", ev.EventType,
				"error", err,
			)
			if recErr := p.store.RecordFailure(ctx, ev.ID, err.Error()); recErr != nil {
				p.logger.Error("failed to record outbox publish failure",
					"outbox_id", ev.ID,
					"error", recErr,
				)
			}
			// Stop this batch on broker failure so remaining events wait for the next tick
			// instead of timing out 50 times in a row while Kafka is offline.
			return
		}

		// Use WithoutCancel so a Ctrl+C arriving right after Kafka accepted the message
		// still finishes marking the row PUBLISHED in PostgreSQL.
		markCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		err := p.store.MarkPublished(markCtx, ev.ID)
		cancel()
		if err != nil {
			p.incFailure(ev.EventType)
			p.logger.Error("published to kafka but failed to mark outbox row published",
				"outbox_id", ev.ID,
				"event_id", ev.EventID,
				"error", err,
			)
			continue
		}
		p.incPublished(ev.EventType)
		p.logger.Info("published outbox event",
			"outbox_id", ev.ID,
			"event_id", ev.EventID,
			"event_type", ev.EventType,
			"aggregate_id", ev.AggregateID,
		)
	}
}
func (p *Publisher) incPublished(eventType string) {
	if p.metrics != nil {
		p.metrics.OutboxPublishedTotal.WithLabelValues(eventType).Inc()
	}
}
func (p *Publisher) incFailure(eventType string) {
	if p.metrics != nil {
		p.metrics.OutboxFailuresTotal.WithLabelValues(eventType).Inc()
	}
}
func (p *Publisher) setPendingGauge(count int64) {
	if p.metrics != nil {
		p.metrics.OutboxPendingEvents.Set(float64(count))
	}
}
func (p *Publisher) refreshPendingGauge(ctx context.Context) {
	if p.metrics == nil || ctx.Err() != nil {
		return
	}
	countCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	pending, err := p.store.CountPending(countCtx)
	if err != nil {
		if ctx.Err() == nil {
			p.logger.Warn("failed to refresh outbox pending gauge", "error", err)
		}
		return
	}
	p.metrics.OutboxPendingEvents.Set(float64(pending))
}
